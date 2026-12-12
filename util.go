package main

import (
	"bufio"
	"database/sql"
	"fmt"
	"log"
	"math"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

func split(fileInfo FileInfo, chunkSize int64) (indexList []int64, actualChunkSize int64) {
	partNumber := int64(1)
	indexList = []int64{0}

	if int64(math.Ceil(float64(fileInfo.Size)/float64(chunkSize))) > 10000 {
		chunkSize = fileInfo.Size/10000 + 1024 // 对于大于10000分片的大文件，自动调整Chunksize
	}

	for chunkSize*partNumber < fileInfo.Size { // 如果刚好是"="，则无需再分下一part，所以这里不能用"<="
		indexList = append(indexList, chunkSize*partNumber)
		partNumber += 1
	}
	return indexList, chunkSize
}

// partSize 返回第 i 个分片（从0开始）的实际大小
func partSize(indexList []int64, i int, chunkSize, fileSize int64) int64 {
	offset := indexList[i]
	if offset+chunkSize > fileSize {
		return fileSize - offset
	}
	return chunkSize
}

func withRetries(fn RetryFunc) error {
	var err error
	for i := 0; i < cfg.MaxRetries; i++ {
		err = fn()
		if err == nil {
			break
		}
		log.Println("Failed to execute function: ", err, ". Retrying...")
		time.Sleep(time.Duration(int64(math.Pow(2, float64(i)))) * time.Second)
	}
	return err
}

func contains(s []int, e int) bool {
	for _, a := range s {
		if a == e {
			return true
		}
	}
	return false
}

func ByteCountSI(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%dBytes", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f%cBytes", float64(b)/float64(div), "KMGTPE"[exp])
}

// relKey 计算源对象 key 相对于源 prefix 的相对路径。
// prefix 按目录边界匹配：prefix "data" 匹配 "data"（单个对象）和 "data/..."，不匹配 "data2/..."。
// 单个对象（key == prefix）时返回对象的文件名。ok=false 表示 key 不在 prefix 之下。
func relKey(key, prefix string) (rel string, ok bool) {
	if prefix == "" {
		return key, true
	}
	if key == prefix {
		return path.Base(key), true
	}
	if strings.HasPrefix(key, prefix+"/") {
		return strings.TrimPrefix(key, prefix+"/"), true
	}
	return "", false
}

// targetKey 根据目的 prefix 和相对路径生成目的 key
func targetKey(toPrefix, rel string) string {
	return strings.TrimPrefix(path.Join(toPrefix, rel), "/")
}

// safeLocalPath 把相对路径拼接到本地根目录下，并确保结果不会跳出根目录（防止 key 中的 "../" 造成路径穿越）
func safeLocalPath(root, rel string) (string, error) {
	localPath := filepath.Join(root, filepath.FromSlash(rel))
	r, err := filepath.Rel(filepath.Clean(root), localPath)
	if err != nil || r == ".." || strings.HasPrefix(r, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("unsafe local path for %q, it escapes the target directory %q", rel, root)
	}
	return localPath, nil
}

func getIgnoreList() []*string {
	log.Printf("Checking ignore files list in %s\n", cfg.IgnoreListPath)
	ignoreList := []*string{}
	if cfg.IgnoreListPath == "" {
		return ignoreList
	}

	file, err := os.Open(cfg.IgnoreListPath)
	if err != nil {
		if os.IsNotExist(err) {
			log.Printf("No ignore list in path %s\n", cfg.IgnoreListPath)
		} else {
			log.Println(err)
		}
		return ignoreList
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		prefix := strings.TrimPrefix(strings.TrimSpace(scanner.Text()), "/")
		if prefix == "" {
			continue // 空行会匹配所有对象，必须跳过
		}
		ignoreList = append(ignoreList, &prefix)
	}
	if err := scanner.Err(); err != nil {
		log.Println(err)
	}
	log.Printf("Found ignore files list with prefix Length: %d, in %s", len(ignoreList), cfg.IgnoreListPath)
	return ignoreList
}

func isIgnored(key string, ignoreList []*string) bool {
	for _, prefix := range ignoreList {
		if strings.HasPrefix(key, *prefix) {
			return true
		}
	}
	return false
}

// 断点续传下载状态记录库。整个进程共用一个连接，避免并发写 SQLite 出现 database is locked
var (
	dbOnce sync.Once
	dbConn *sql.DB
	dbErr  error
)

func getDatabase() (*sql.DB, error) {
	dbOnce.Do(func() {
		dbConn, dbErr = sql.Open("sqlite3", "file:"+cfg.DBPath+"?_busy_timeout=10000")
		if dbErr != nil {
			return
		}
		dbConn.SetMaxOpenConns(1)
		// download_v2 记录对象的 size、etag 和分片大小，源对象变化或分片大小变化时不会复用旧分片
		_, dbErr = dbConn.Exec("CREATE TABLE IF NOT EXISTS download_v2 (ID TEXT PRIMARY KEY, key TEXT, bucket TEXT, size INT, etag TEXT, chunk INT, part INT)")
	})
	return dbConn, dbErr
}

func recordDownloadPart(fileInfo FileInfo, chunkSize, partNumber int64) error {
	err := withRetries(func() error {
		database, err := getDatabase()
		if err != nil {
			return err
		}
		id, err := uuid.NewRandom()
		if err != nil {
			return err
		}
		_, err = database.Exec("INSERT INTO download_v2 (ID, key, bucket, size, etag, chunk, part) VALUES (?, ?, ?, ?, ?, ?, ?)",
			id.String(), fileInfo.FromKey, fileInfo.FromBucket, fileInfo.Size, fileInfo.ETag, chunkSize, partNumber)
		return err
	})
	if err != nil {
		log.Println("Failed to record download part after retries: ", err)
	}
	return err
}

func getDownloadedParts(fileInfo FileInfo, chunkSize int64) ([]int, error) {
	var partnumberList []int
	err := withRetries(func() error {
		database, err := getDatabase()
		if err != nil {
			return err
		}
		partnumberList = []int{}
		rows, err := database.Query("SELECT part FROM download_v2 WHERE key = ? AND bucket = ? AND size = ? AND etag = ? AND chunk = ? ORDER BY part ASC",
			fileInfo.FromKey, fileInfo.FromBucket, fileInfo.Size, fileInfo.ETag, chunkSize)
		if err != nil {
			return err
		}
		defer rows.Close()
		var part int
		for rows.Next() {
			if err := rows.Scan(&part); err != nil {
				return err
			}
			partnumberList = append(partnumberList, part)
		}
		return rows.Err()
	})
	if err != nil {
		log.Println("Failed to get downloaded parts: ", err)
		return nil, err
	}
	return partnumberList, nil
}

// deleteDownloadParts 删除该对象的所有分片记录（包括旧版本对象的记录）
func deleteDownloadParts(fileInfo FileInfo) error {
	err := withRetries(func() error {
		database, err := getDatabase()
		if err != nil {
			return err
		}
		_, err = database.Exec("DELETE FROM download_v2 WHERE key = ? AND bucket = ?", fileInfo.FromKey, fileInfo.FromBucket)
		return err
	})
	if err != nil {
		log.Println("Failed to delete download part records: ", err)
	}
	return err
}
