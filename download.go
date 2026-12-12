package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"golang.org/x/sync/semaphore"
)

func startDownload(from, to BInfo) error {
	var wg sync.WaitGroup
	var err error
	semFile := semaphore.NewWeighted(int64(cfg.NumWorkers))     // 并发量为NumWorkers的信号量 for file
	semPart := semaphore.NewWeighted(int64(cfg.NumWorkers * 4)) // 并发量为NumWorkers*4的信号量 for parts
	ignoreList := getIgnoreList()

	inputList := &s3.ListObjectsV2Input{
		Bucket: aws.String(from.bucket),
		Prefix: aws.String(from.prefix),
	}
	if from.requestPayer {
		inputList.RequestPayer = aws.String("requester")
	}
	err = from.svc.ListObjectsV2Pages(inputList, func(page *s3.ListObjectsV2Output, lastPage bool) bool {
		for _, item := range page.Contents {
			// Skip if the object is a directory
			if strings.HasSuffix(*item.Key, "/") {
				log.Println("...Skiping directory", *item.Key)
				continue
			}
			// Skip if key in ignoreList
			if isIgnored(*item.Key, ignoreList) {
				log.Println("...Skiping ignored key in ignoreList", *item.Key)
				continue
			}

			// 只带上Prefix以内的目录结构；单个文件的时候 key == prefix，取文件名
			rel, ok := relKey(*item.Key, from.prefix)
			if !ok {
				continue // 例如 prefix 为 data 时的 data2/xxx，不属于该目录
			}
			localPath, err := safeLocalPath(to.url, rel)
			if err != nil {
				log.Println("Skipping object:", err)
				markFailed()
				continue
			}

			// Check if file already exists and is the same size
			info, err := os.Stat(localPath)
			if !cfg.SkipCompare {
				if err == nil && info.Size() == *item.Size {
					log.Println("...File exists and same size, skipping", localPath)
					continue
				} else if err != nil && !os.IsNotExist(err) {
					log.Println("Failed to stat file", localPath, err)
					markFailed()
					continue
				}
			}

			// Create necessary directories
			if err := os.MkdirAll(filepath.Dir(localPath), 0755); err != nil {
				log.Println("Failed to create directories:", localPath, err)
				markFailed()
				continue
			}

			fileInfo := FileInfo{
				FromKey:    *item.Key,
				FromBucket: from.bucket,
				Size:       *item.Size,
				ETag:       aws.StringValue(item.ETag),
			}

			semFile.Acquire(context.Background(), 1) //从线程信号池中获取，没有线程可用了就阻塞等待
			atomic.AddInt32(&runningGoroutines, 1)   //线程计数
			wg.Add(1)
			go func(fileInfo FileInfo, localPath string) {
				defer wg.Done()
				defer semFile.Release(1)
				defer atomic.AddInt32(&runningGoroutines, -1)

				var err error
				if fileInfo.Size < cfg.ResumableThreshold {
					log.Println("   Start to download (<ResumableThreshold):", localPath, "runningGoroutines:", atomic.LoadInt32(&runningGoroutines))
					err = downloadSmall(from, fileInfo, localPath)
				} else {
					log.Println("   Start to download (>=ResumableThreshold):", localPath, "runningGoroutines:", atomic.LoadInt32(&runningGoroutines))
					err = downloadMultipart(from, fileInfo, localPath, semPart)
				}
				if err != nil {
					log.Println("Failed to download:", localPath, err)
					markFailed()
					return
				}
				log.Println("***Successfully downloaded:", localPath)
				atomic.AddInt64(&objectCount, 1)
				atomic.AddInt64(&sizeCount, fileInfo.Size)
			}(fileInfo, localPath)
		}
		return true
	})
	wg.Wait()
	if err != nil {
		log.Println("Failed to list objects", err)
		return err
	}
	return nil
}

// downloadSmall 用 s3manager 并发下载小文件，不做断点续传。先写到临时文件，成功后再改名，避免留下不完整的文件
func downloadSmall(from BInfo, fileInfo FileInfo, localPath string) error {
	tmpPath := localPath + ".s3tmp"
	file, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("failed to create file %s: %w", tmpPath, err)
	}
	input := &s3.GetObjectInput{
		Bucket: aws.String(fileInfo.FromBucket),
		Key:    aws.String(fileInfo.FromKey),
	}
	if from.requestPayer {
		input.RequestPayer = aws.String("requester")
	}
	n, err := from.downloader.Download(file, input)
	closeErr := file.Close()
	if err == nil && closeErr != nil {
		err = closeErr
	}
	if err == nil && n != fileInfo.Size {
		err = fmt.Errorf("downloaded size %d does not match object size %d", n, fileInfo.Size)
	}
	if err != nil {
		os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, localPath)
}

// downloadMultipart 分片断点续传下载大文件。所有分片成功后才改名为正式文件并清理断点记录
func downloadMultipart(from BInfo, fileInfo FileInfo, localPath string, semPart *semaphore.Weighted) error {
	tmpPath := localPath + ".s3tmp"
	indexList, chunkSizeAuto := split(fileInfo, cfg.ChunkSize)

	// 临时文件不存在时，数据库中的断点记录已经无效
	if _, err := os.Stat(tmpPath); os.IsNotExist(err) {
		deleteDownloadParts(fileInfo)
	}
	file, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to create s3tmp file %s: %w", tmpPath, err)
	}
	if err := file.Truncate(fileInfo.Size); err != nil {
		file.Close()
		return fmt.Errorf("failed to truncate s3tmp file %s: %w", tmpPath, err)
	}

	partnumberList, _ := getDownloadedParts(fileInfo, chunkSizeAuto)
	if len(partnumberList) != 0 {
		log.Printf("Exist %d/%d parts on local path: %s, %v\n", len(partnumberList), len(indexList), tmpPath, partnumberList)
	}

	var wg2 sync.WaitGroup
	var failedParts int64
	for i, offset := range indexList {
		if contains(partnumberList, i+1) {
			continue
		}
		partInfo := PartInfo{
			FromKey:    fileInfo.FromKey,
			FromBucket: fileInfo.FromBucket,
			PartNumber: int64(i + 1),
			Size:       partSize(indexList, i, chunkSizeAuto, fileInfo.Size),
			Offset:     offset,
			TotalParts: int64(len(indexList)),
		}

		semPart.Acquire(context.Background(), 1) //从线程池中获取，没有线程可用了就阻塞等待
		atomic.AddInt32(&runningGoroutines, 1)   //线程计数
		wg2.Add(1)
		go func(partInfo PartInfo) {
			if err := downloadPart(from.svc, partInfo, fileInfo, chunkSizeAuto, file, &wg2, semPart); err != nil {
				atomic.AddInt64(&failedParts, 1)
			}
		}(partInfo)
	}
	wg2.Wait()

	if err := file.Close(); err != nil {
		return fmt.Errorf("failed to close s3tmp file %s: %w", tmpPath, err)
	}
	if failedParts > 0 {
		// 保留临时文件和断点记录，下次运行时只下载失败的分片
		return fmt.Errorf("%d parts failed, run again to resume", failedParts)
	}
	if err := os.Rename(tmpPath, localPath); err != nil {
		return err
	}
	deleteDownloadParts(fileInfo)
	return nil
}

func downloadPartAction(svc *s3.S3, partInfo PartInfo) ([]byte, error) {
	log.Printf("-->Downloading part s3://%s %d/%d, runningGoroutines: %d\n", path.Join(partInfo.FromBucket, partInfo.FromKey), partInfo.PartNumber, partInfo.TotalParts, atomic.LoadInt32(&runningGoroutines))
	input := &s3.GetObjectInput{
		Bucket: aws.String(partInfo.FromBucket),
		Key:    aws.String(partInfo.FromKey),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", partInfo.Offset, partInfo.Offset+partInfo.Size-1)),
	}
	if from.requestPayer {
		input.RequestPayer = aws.String("requester")
	}
	resp, err := svc.GetObject(input)
	if err != nil {
		log.Println("Failed to download part", partInfo.FromBucket, partInfo.FromKey, partInfo.PartNumber, err)
		return nil, err
	}
	defer resp.Body.Close()
	buffer := make([]byte, partInfo.Size)
	if _, err := io.ReadFull(resp.Body, buffer); err != nil {
		log.Println("Failed to read from response body:", partInfo.FromBucket, partInfo.FromKey, partInfo.PartNumber, err)
		return nil, err
	}
	return buffer, nil
}

func downloadPart(svc *s3.S3, partInfo PartInfo, fileInfo FileInfo, chunkSize int64, file *os.File, wg *sync.WaitGroup, semPart *semaphore.Weighted) error {
	defer wg.Done()
	defer semPart.Release(1)
	defer atomic.AddInt32(&runningGoroutines, -1)

	// Download part S3 API Call
	buffer, err := downloadPartAction(svc, partInfo)
	if err != nil {
		return err
	}
	// Write the part to file
	if _, err := file.WriteAt(buffer, partInfo.Offset); err != nil {
		log.Println("Failed to write to file", partInfo.FromBucket, partInfo.FromKey, partInfo.PartNumber, err)
		return err
	}

	// Record the download part. 记录失败只会导致下次重新下载这个分片，不影响本次结果
	recordDownloadPart(fileInfo, chunkSize, partInfo.PartNumber)
	log.Printf("===Downloaded part s3://%s part:%d/%d\n", path.Join(partInfo.FromBucket, partInfo.FromKey), partInfo.PartNumber, partInfo.TotalParts)
	return nil
}
