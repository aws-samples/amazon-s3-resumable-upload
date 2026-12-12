package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"
)

func startHttpDownload(from, to BInfo) error {
	var wg sync.WaitGroup
	semFile := semaphore.NewWeighted(int64(cfg.NumWorkers)) // 并发量为NumWorkers的信号量 for file
	var httpList []string

	switch cfg.WorkMode {
	case "HTTP_DOWNLOAD":
		httpList = append(httpList, from.url)
	case "HTTP_DOWNLOAD_LIST":
		// Read localfile of presign url lines as list from from.url
		file, err := os.Open(from.url)
		if err != nil {
			log.Println("Failed to open file of HTTP_DOWNLOAD_LIST", err)
			return err
		}
		defer file.Close()

		scanner := bufio.NewScanner(file)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024) // presign url 可能很长
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line != "" {
				httpList = append(httpList, line)
			}
		}
		if err := scanner.Err(); err != nil {
			log.Println("Failed to read file of HTTP_DOWNLOAD_LIST", err)
			return err
		}
		log.Println("Read local file of HTTP_DOWNLOAD_LIST, total:", len(httpList))
	}

	seen := make(map[string]string) // 本地文件名 -> URL，避免不同 URL 写到同一个本地文件
	for _, thisUrl := range httpList {
		localPath, err := httpLocalPath(thisUrl)
		if err != nil {
			log.Println(err)
			markFailed()
			continue
		}
		if prev, ok := seen[localPath]; ok {
			log.Printf("Skipping %s, local file %s is already used by %s\n", thisUrl, localPath, prev)
			markFailed()
			continue
		}
		seen[localPath] = thisUrl

		semFile.Acquire(context.Background(), 1) //从线程信号池中获取，没有线程可用了就阻塞等待
		atomic.AddInt32(&runningGoroutines, 1)   //线程计数
		wg.Add(1)
		go func(thisUrl, localPath string) {
			defer wg.Done()
			defer semFile.Release(1)
			defer atomic.AddInt32(&runningGoroutines, -1)
			if err := downloadHTTPFile(thisUrl, localPath); err != nil {
				log.Println("Failed to download:", localPath, err)
				markFailed()
			}
		}(thisUrl, localPath)
	}
	wg.Wait()
	return nil
}

// httpLocalPath 根据 URL 的文件名生成本地路径
func httpLocalPath(thisUrl string) (string, error) {
	URL, err := url.Parse(thisUrl)
	if err != nil {
		return "", fmt.Errorf("invalid HTTP URL: %s, %w", thisUrl, err)
	}
	fileName := path.Base(strings.TrimSuffix(URL.Path, "/"))
	if fileName == "" || fileName == "." || fileName == "/" || fileName == ".." {
		return "", fmt.Errorf("cannot get file name from URL: %s", thisUrl)
	}
	return safeLocalPath(to.url, fileName)
}

func downloadHTTPFile(thisUrl, localPath string) error {
	URL, err := url.Parse(thisUrl)
	if err != nil {
		return err
	}
	host := URL.Host
	fullPrefix := strings.TrimSuffix(strings.TrimPrefix(URL.Path, "/"), "/")

	// Get the file size
	fileSize, etag, err := getHTTPFileSize(thisUrl)
	if err != nil {
		log.Println("Failed to get file size:", thisUrl, err)
		return err
	}

	// Check if file already exists and is the same size
	info, err := os.Stat(localPath)
	if !cfg.SkipCompare {
		if err == nil && info.Size() == fileSize {
			log.Println("...File exists and same size, skipping", localPath)
			return nil
		} else if err != nil && !os.IsNotExist(err) {
			log.Println("Failed to stat file", localPath, err)
			return err
		}
	}

	log.Println("   Start to https download:", localPath)

	// Create necessary directories
	thisdir := filepath.Dir(localPath)
	if err := os.MkdirAll(thisdir, 0755); err != nil {
		log.Println("Failed to create directories:", localPath, err)
		return err
	}

	tmpPath := localPath + ".s3tmp"
	// list parts numbers. 断点记录以 host + path 区分，不包含会变化的签名参数
	fileInfo := FileInfo{
		FromKey:    fullPrefix,
		FromBucket: host,
		Size:       fileSize,
		ETag:       etag,
	}
	// 临时文件不存在时，数据库中的断点记录已经无效
	if _, err := os.Stat(tmpPath); os.IsNotExist(err) {
		deleteDownloadParts(fileInfo)
	}
	file, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Println("Failed to create s3tmp file:", localPath, err)
		return err
	}
	if err := file.Truncate(fileSize); err != nil {
		file.Close()
		return err
	}
	fileInfo.File = file

	indexList, chunkSizeAuto := split(fileInfo, cfg.ChunkSize)
	partnumberList, _ := getDownloadedParts(fileInfo, chunkSizeAuto)
	if len(partnumberList) != 0 {
		log.Printf("Exist %d/%d parts on local path: %s, %v\n", len(partnumberList), len(indexList), localPath+".s3tmp", partnumberList)
	}

	// Follow indexList to download parts
	var wg2 sync.WaitGroup
	var failedParts int64
	semPart := semaphore.NewWeighted(int64(cfg.NumWorkers * 4)) // 并发量为NumWorkers*4的信号量 for parts

	for i, offset := range indexList {
		if contains(partnumberList, i+1) {
			continue
		}
		partInfo := PartInfo{
			FromBucket: host,
			FromKey:    fullPrefix,
			URL:        thisUrl,
			PartNumber: int64(i + 1),
			Size:       partSize(indexList, i, chunkSizeAuto, fileInfo.Size),
			Offset:     offset,
			TotalParts: int64(len(indexList)),
		}
		if partInfo.Size == 0 {
			continue // 0 字节文件
		}

		semPart.Acquire(context.Background(), 1) //从线程池中获取，没有线程可用了就阻塞等待
		atomic.AddInt32(&runningGoroutines, 1)   //线程计数
		wg2.Add(1)
		go func(partInfo PartInfo) {
			if err := downloadHttpChunk(partInfo, fileInfo, chunkSizeAuto, file, &wg2, semPart); err != nil {
				atomic.AddInt64(&failedParts, 1)
			}
		}(partInfo)
	}
	wg2.Wait()
	if err := file.Close(); err != nil {
		return err
	}
	if failedParts > 0 {
		// 保留临时文件和断点记录，下次运行时只下载失败的分片
		return fmt.Errorf("%d parts failed, run again to resume", failedParts)
	}
	if err := os.Rename(tmpPath, localPath); err != nil {
		return err
	}
	deleteDownloadParts(fileInfo)
	log.Println("   Finish https download:", localPath)
	atomic.AddInt64(&objectCount, 1)
	atomic.AddInt64(&sizeCount, fileSize)
	return nil
}

func downloadHttpChunk(partInfo PartInfo, fileInfo FileInfo, chunkSize int64, file *os.File, wg *sync.WaitGroup, semPart *semaphore.Weighted) error {
	defer wg.Done()
	defer semPart.Release(1)
	defer atomic.AddInt32(&runningGoroutines, -1)

	// Download part HTTP API Call
	buffer, err := getHTTPFileBody(partInfo)
	if err != nil {
		return err
	}
	// Write the part to file
	if _, err := file.WriteAt(buffer, partInfo.Offset); err != nil {
		log.Printf("Failed to write part s3://%s part:%d/%d, err: %v\n", path.Join(partInfo.FromBucket, partInfo.FromKey), partInfo.PartNumber, partInfo.TotalParts, err)
		return err
	}

	// Record the download part
	recordDownloadPart(fileInfo, chunkSize, partInfo.PartNumber)
	log.Printf("===Downloaded part s3://%s part:%d/%d\n", path.Join(partInfo.FromBucket, partInfo.FromKey), partInfo.PartNumber, partInfo.TotalParts)
	return nil

}

func getHTTPFileBody(partInfo PartInfo) ([]byte, error) {
	log.Printf("-->Downloading part s3://%s %d/%d, runningGoroutines: %d\n", path.Join(partInfo.FromBucket, partInfo.FromKey), partInfo.PartNumber, partInfo.TotalParts, runningGoroutines)

	req, err := http.NewRequest("GET", partInfo.URL, nil)
	if err != nil {
		fmt.Println("Error creating request:", err)
		return nil, err
	}

	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", partInfo.Offset, partInfo.Offset+partInfo.Size-1))

	retryRoundTripper := &RetryRoundTripper{
		Proxied: http.DefaultTransport,
		Retries: 3,               // Set the desired number of retries
		Delay:   time.Second * 5, // Set the desired delay between retries
	}
	client := &http.Client{
		Transport: retryRoundTripper,
	}

	resp, err := client.Do(req)
	if err != nil {
		fmt.Println("Error downloading chunk:", err)
		return nil, err
	}
	defer resp.Body.Close()
	// 服务器不支持 Range 时会返回 200 和完整内容，不能当作分片数据写入
	if resp.StatusCode != http.StatusPartialContent {
		return nil, fmt.Errorf("unexpected status code %d for range request of part %d", resp.StatusCode, partInfo.PartNumber)
	}

	buffer := make([]byte, partInfo.Size)
	_, err = io.ReadFull(resp.Body, buffer)
	if err != nil {
		fmt.Println("Error reading chunk:", err)
		return nil, err
	}

	return buffer, nil
}

// getHTTPFileSize 用 Range: bytes=0-0 请求获取文件大小和 ETag
func getHTTPFileSize(thisUrl string) (int64, string, error) {
	req, err := http.NewRequest("GET", thisUrl, nil)
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Range", "bytes=0-0")

	retryRoundTripper := &RetryRoundTripper{
		Proxied: http.DefaultTransport,
		Retries: 3,               // Set the desired number of retries
		Delay:   time.Second * 5, // Set the desired delay between retries
	}
	client := &http.Client{
		Transport: retryRoundTripper,
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusPartialContent {
		return 0, "", fmt.Errorf("unexpected status code %d while getting file size (range request not supported or URL expired)", resp.StatusCode)
	}
	contentRange := resp.Header.Get("Content-Range")
	parts := strings.Split(contentRange, "/")
	if len(parts) != 2 || parts[1] == "*" {
		return 0, "", fmt.Errorf("invalid Content-Range header %q", contentRange)
	}
	fileSize, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, "", fmt.Errorf("failed to parse file size from %q: %w", contentRange, err)
	}
	return fileSize, resp.Header.Get("ETag"), nil
}
