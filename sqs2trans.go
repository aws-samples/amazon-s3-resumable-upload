package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/sqs"
)

type S3 struct {
	Bucket struct {
		Name string
	}
	Object struct {
		Key  string
		Size int64
	}
}

type Record struct {
	EventVersion string
	EventSource  string
	AwsRegion    string
	EventTime    string
	EventName    string
	S3           S3
}

type Message struct {
	Records []Record
	Event   string
}

// CompareBucket and send SQS message, not checking Head file (no TransferMetadata)
func compareBucket(from, to BInfo, sqsSvc *sqs.SQS) error {
	var wg sync.WaitGroup
	var ignoreList []*string
	var fromList, toList []*s3.Object
	var fromErr, toErr error
	var jobList []Message

	ignoreList = getIgnoreList()
	wg.Add(2)
	go func() {
		defer wg.Done()
		fromList, fromErr = getS3ObjectList(from)
	}()
	go func() {
		defer wg.Done()
		toList, toErr = getS3ObjectList(to)
	}()
	wg.Wait()
	// List 不完整会导致任务列表遗漏对象，必须整体失败
	if fromErr != nil {
		return fmt.Errorf("failed to list source: %w", fromErr)
	}
	if toErr != nil {
		return fmt.Errorf("failed to list target: %w", toErr)
	}
	// Compare each objects's name and size, pick up the delta
	jobList, sizeCount = compareS3Objects(fromList, toList, ignoreList, from, to)
	objectCount = int64(len(jobList))

	// sqsSvc 如果nil就是不发SQS，只统计和写log
	var sendErr, writeErr error
	if sqsSvc != nil {
		log.Printf("Found %d jobs to send SQS\n", objectCount)
		wg.Add(1)
		go func() {
			// Send SQS Message in batch
			defer wg.Done()
			log.Printf("Uploading jobs to SQS queue: %s\n", cfg.SQSUrl)
			sendErr = sendSQS(jobList, sqsSvc)
			if sendErr != nil {
				log.Println("Failed to send SQS messages", sendErr)
			}
		}()
	}

	// Write jobList to file
	if cfg.JobListPath != "" {
		wg.Add(1)
		go func() {
			// Write Messages to file
			defer wg.Done()
			log.Println("Writing SQS messages to file", cfg.JobListPath)
			writeErr = writeJobListFile(jobList, cfg.JobListPath)
			if writeErr != nil {
				log.Println("Failed to write SQS messages to file", writeErr)
			}
		}()
	}
	wg.Wait()
	if sendErr != nil {
		return sendErr
	}
	return writeErr
}

// Compare S3 Objects, return delta list
func compareS3Objects(fromList, toList []*s3.Object, ignoreList []*string, from, to BInfo) ([]Message, int64) {
	var listSizeCount = int64(0)
	delta := make([]Message, 0)
	fromMap := make(map[string]*s3.Object)
	toMap := make(map[string]*s3.Object)

	for _, obj := range fromList {
		if strings.HasSuffix(*obj.Key, "/") {
			continue // 目录占位对象
		}
		if _, ok := relKey(*obj.Key, from.prefix); !ok {
			continue // 例如 prefix 为 data 时的 data2/xxx，不属于该目录
		}
		if !isIgnored(*obj.Key, ignoreList) {
			fromMap[*obj.Key] = obj
		}
	}
	for _, obj := range toList {
		toMap[*obj.Key] = obj
	}

	// 只生成在From有而To没有的或Size不同的
	for key, fromObj := range fromMap {
		// 根据源和目标的 prefix 创建目标 key
		rel, _ := relKey(key, from.prefix)
		toKey := targetKey(to.prefix, rel)

		toObj, ok := toMap[toKey]
		if !ok || *toObj.Size != *fromObj.Size {
			records := []Record{
				{
					EventVersion: "2.1",
					EventSource:  "aws:s3",
					AwsRegion:    from.region,                     // You may need to update this
					EventTime:    time.Now().Format(time.RFC3339), // Use current time
					EventName:    "ObjectCreated:Put",             // Assume object creation
					S3: S3{
						Bucket: struct {
							Name string
						}{
							Name: from.bucket,
						},
						Object: struct {
							Key  string
							Size int64
						}{
							Key:  encodeEventKey(key), // 与 S3 事件通知一致，Key 采用 URL 编码，消费端统一解码
							Size: *fromObj.Size,
						},
					},
				},
			}
			msg := Message{Records: records}
			delta = append(delta, msg)
			listSizeCount += *fromObj.Size
		}
	}
	return delta, listSizeCount
}

// encodeEventKey 按 S3 事件通知的格式对 key 做 URL 编码（空格为 +），保留 "/" 便于阅读
func encodeEventKey(key string) string {
	return strings.ReplaceAll(url.QueryEscape(key), "%2F", "/")
}

// Send SQS Message in batch with concurrency goroutines
func sendSQS(jobList []Message, sqsSvc *sqs.SQS) error {
	var sqsBatch int
	var sqsMessage []*sqs.SendMessageBatchRequestEntry
	var wg sync.WaitGroup
	BatchSize := 10

	// Create a buffered channel to hold the jobs 要并发写SQS，所以用channel做buffer
	jobs := make(chan []*sqs.SendMessageBatchRequestEntry, cfg.NumWorkers)

	// Start the workers concurrency cfg.NumWorkers
	for i := 0; i < cfg.NumWorkers; i++ {
		wg.Add(1)
		go sendSQSWorker(i, jobs, &wg, sqsSvc)
	}

	// Send SQS Message in batch
	for i, job := range jobList {
		jobJSON, err := json.Marshal(job)
		if err != nil {
			return fmt.Errorf("failed to marshal job: %v", err)
		}
		sqsMessage = append(sqsMessage, &sqs.SendMessageBatchRequestEntry{
			Id:          aws.String(fmt.Sprint(i)),
			MessageBody: aws.String(string(jobJSON)),
		})
		sqsBatch++

		if sqsBatch == BatchSize || i == len(jobList)-1 {
			// Copy sqsMessage to prevent data race
			sqsMessageCopy := make([]*sqs.SendMessageBatchRequestEntry, len(sqsMessage))
			copy(sqsMessageCopy, sqsMessage)

			// Send a job to the workers
			jobs <- sqsMessageCopy

			sqsBatch = 0
			sqsMessage = sqsMessage[:0]
		}
	}

	close(jobs) // close the jobs channel
	wg.Wait()
	if n := atomic.LoadInt64(&sqsSendFailed); n > 0 {
		return fmt.Errorf("%d messages failed to send to SQS queue %s, see log or joblist file", n, cfg.SQSUrl)
	}
	log.Printf("Complete upload job to queue: %s\n", cfg.SQSUrl)
	return nil
}

var sqsSendFailed int64

// sendSQSBatchWithRetries 发送一批消息，对整体失败和部分失败的条目进行重试，返回最终发送成功的条目
func sendSQSBatchWithRetries(id int, job []*sqs.SendMessageBatchRequestEntry, sqsSvc *sqs.SQS) []*sqs.SendMessageBatchRequestEntry {
	pending := job
	var sent []*sqs.SendMessageBatchRequestEntry
	for attempt := 0; attempt <= cfg.MaxRetries && len(pending) > 0; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(cfg.RetryDelay) * time.Second)
		}
		resp, err := sqsSvc.SendMessageBatch(&sqs.SendMessageBatchInput{
			QueueUrl: aws.String(cfg.SQSUrl),
			Entries:  pending,
		})
		if err != nil {
			log.Printf("Worker %d: Failed to send sqs message batch, attempt %d: %v\n", id, attempt+1, err)
			continue
		}
		failedIds := make(map[string]bool)
		for _, f := range resp.Failed {
			failedIds[aws.StringValue(f.Id)] = true
			log.Printf("Worker %d: SQS entry %s failed: %s %s\n", id, aws.StringValue(f.Id), aws.StringValue(f.Code), aws.StringValue(f.Message))
		}
		var retry []*sqs.SendMessageBatchRequestEntry
		for _, e := range pending {
			if failedIds[aws.StringValue(e.Id)] {
				retry = append(retry, e)
			} else {
				sent = append(sent, e)
			}
		}
		pending = retry
	}
	if len(pending) > 0 {
		atomic.AddInt64(&sqsSendFailed, int64(len(pending)))
		for _, e := range pending {
			log.Printf("Worker %d: Give up sending SQS message: %s\n", id, aws.StringValue(e.MessageBody))
		}
	}
	return sent
}

func sendSQSWorker(id int, jobs <-chan []*sqs.SendMessageBatchRequestEntry, wg *sync.WaitGroup, sqsSvc *sqs.SQS) {
	defer wg.Done()
	var file *os.File
	var err error
	var logPath string

	// Prepare SQS sent log for writing a file, it is for backup
	if cfg.SQSSentLogName != "" {
		// Create SQS sent log file
		dateTimePrefix := time.Now().Format("20060102150405")
		logPath = fmt.Sprintf("%s-%s-sqs-sent-%d.log", cfg.SQSSentLogName, dateTimePrefix, id)
		file, err = os.Create(logPath)
		if err != nil {
			// 日志文件只是备份，创建失败也要继续发送，否则 jobs channel 无人消费会卡住
			log.Printf("Failed to create SQS sent log file: %v\n", err)
			file = nil
		} else {
			defer file.Close()
		}
	}

	for job := range jobs {

		// Send Message to SQS
		sent := sendSQSBatchWithRetries(id, job, sqsSvc)

		// Write SQS sent log to file for backup
		if file != nil {
			for _, entry := range sent {
				var messageBody map[string]interface{}
				err := json.Unmarshal([]byte(*entry.MessageBody), &messageBody)
				if err != nil {
					log.Printf("Worker %d: Failed to unmarshal MessageBody: %v\n", id, err)
					continue
				}
				messageBodyJson, err := json.Marshal(messageBody)
				if err != nil {
					log.Printf("Worker %d: Failed to marshal MessageBody to JSON: %v\n", id, err)
					continue
				}
				_, err = file.WriteString(string(messageBodyJson) + "\n")
				if err != nil {
					log.Printf("Worker %d: Failed to write SQS sent log: %v\n", id, err)
					continue
				}
			}
		}
	}
	log.Printf("Worker %d: Complete upload job to queue\n", id)
	if file != nil {
		log.Printf("Worker %d: Complete write SQS sent log to file: %s\n", id, logPath)
	}
}

func writeJobListFile(jobList []Message, path string) error {

	// Check if the file exists
	if _, err := os.Stat(path); os.IsNotExist(err) {
		// If not, create the file
		file, err := os.Create(path)
		if err != nil {
			fmt.Println("Error creating file: ", err)
			return err
		}
		file.Close()
	}
	// Open the file in append mode
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Println("Error opening file: ", err)
		return err
	}
	defer file.Close()

	for _, job := range jobList {
		jobJSON, err := json.Marshal(job)
		if err != nil {
			return fmt.Errorf("failed to marshal job: %v", err)
		}
		_, err = file.WriteString(string(jobJSON) + "\n")
		if err != nil {
			return err
		}
	}
	log.Println("Complete writing job list to file", path)

	return nil
}

func consumeSQS(sqsSvc *sqs.SQS) error {
	var wgsqs sync.WaitGroup // 用于等待所有worker完成
	ignoreList := getIgnoreList()
	for i := 0; i < cfg.NumWorkers; i++ {
		wgsqs.Add(1)
		go getSQSWorker(i, &wgsqs, sqsSvc, ignoreList)
	}
	wgsqs.Wait()
	return nil
}

const (
	sqsVisibilityTimeout   = 300 // 处理消息期间的可见性超时（秒）
	sqsVisibilityHeartbeat = 120 // 每隔多少秒延长一次可见性超时
)

// visibilityKeeper 在消息处理期间定期延长可见性超时，避免大文件传输时间过长导致消息被其他节点重复消费
type visibilityKeeper struct {
	mu      sync.Mutex
	pending map[string]*sqs.Message // key: MessageId
	stop    chan struct{}
	done    chan struct{}
}

func startVisibilityKeeper(workerId int, sqsSvc *sqs.SQS, messages []*sqs.Message) *visibilityKeeper {
	k := &visibilityKeeper{
		pending: make(map[string]*sqs.Message),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	for _, m := range messages {
		k.pending[aws.StringValue(m.MessageId)] = m
	}
	go func() {
		defer close(k.done)
		ticker := time.NewTicker(sqsVisibilityHeartbeat * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-k.stop:
				return
			case <-ticker.C:
				k.mu.Lock()
				var entries []*sqs.ChangeMessageVisibilityBatchRequestEntry
				for id, m := range k.pending {
					entries = append(entries, &sqs.ChangeMessageVisibilityBatchRequestEntry{
						Id:                aws.String(id),
						ReceiptHandle:     m.ReceiptHandle,
						VisibilityTimeout: aws.Int64(sqsVisibilityTimeout),
					})
				}
				k.mu.Unlock()
				if len(entries) == 0 {
					continue
				}
				resp, err := sqsSvc.ChangeMessageVisibilityBatch(&sqs.ChangeMessageVisibilityBatchInput{
					QueueUrl: aws.String(cfg.SQSUrl),
					Entries:  entries,
				})
				if err != nil {
					log.Printf("Worker %d: Failed to extend SQS message visibility: %v\n", workerId, err)
				} else if len(resp.Failed) > 0 {
					log.Printf("Worker %d: Failed to extend visibility of %d SQS messages\n", workerId, len(resp.Failed))
				}
			}
		}
	}()
	return k
}

func (k *visibilityKeeper) finish(m *sqs.Message) {
	k.mu.Lock()
	delete(k.pending, aws.StringValue(m.MessageId))
	k.mu.Unlock()
}

func (k *visibilityKeeper) close() {
	close(k.stop)
	<-k.done
}

func getSQSWorker(i int, wgsqs *sync.WaitGroup, sqsSvc *sqs.SQS, ignoreList []*string) {
	defer wgsqs.Done()
	sqsBatch := aws.Int64(10)

	for {
		resp, err := sqsSvc.ReceiveMessage(&sqs.ReceiveMessageInput{
			QueueUrl:            &cfg.SQSUrl,
			MaxNumberOfMessages: sqsBatch,
			VisibilityTimeout:   aws.Int64(sqsVisibilityTimeout),
			WaitTimeSeconds:     aws.Int64(20), // 长轮询，减少空请求
		})
		if err != nil {
			log.Printf("Worker %d: Failed to get SQS. Wait for %d seconds. ERR: %v\n", i, cfg.RetryDelay, err)
			time.Sleep(time.Duration(cfg.RetryDelay) * time.Second)
			continue
		}

		if len(resp.Messages) == 0 {
			log.Printf("Worker %d: No message in queue available, wait...", i)
			continue
		}
		log.Printf("Worker %d: Received %d messages\n", i, len(resp.Messages))
		keeper := startVisibilityKeeper(i, sqsSvc, resp.Messages)
		// 对Batch Message中的每个Record进行处理
		for _, message := range resp.Messages {
			msgErr := processSQSMessage(i, message, ignoreList)
			// 消息中所有 Record 都成功才删除消息；失败的消息在可见性超时后会被重新消费
			if msgErr == nil {
				if err := delSQS(message, sqsSvc); err != nil {
					log.Printf("Worker %d: Failed to delete SQS message: %v\n", i, err)
				}
			} else {
				markFailed()
				log.Printf("Worker %d: Message %s will be retried later, ERR: %v\n", i, aws.StringValue(message.MessageId), msgErr)
			}
			keeper.finish(message)
		}
		keeper.close()
	}
}

// processSQSMessage 处理一条 SQS 消息中的所有 Record，任何一个 Record 失败都返回错误
func processSQSMessage(i int, message *sqs.Message, ignoreList []*string) error {
	var msg Message
	if err := json.Unmarshal([]byte(*message.Body), &msg); err != nil {
		log.Printf("Worker %d: Failed to parse SQS message. ERR: %v\n", i, err)
		return err
	}
	// Skip processing for "s3:TestEvent"
	if msg.Event == "s3:TestEvent" {
		log.Printf("Worker %d: Skipping Test Event\n", i)
		return nil
	}

	var firstErr error
	for _, record := range msg.Records {
		// Decode the key from URL format 避免中间出现 + 号的情况
		decodedKey, err := url.QueryUnescape(record.S3.Object.Key)
		if err != nil {
			log.Printf("Worker %d: Failed to decode key: %v. ERR: %v\n", i, record.S3.Object.Key, err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}

		// ignore list
		if isIgnored(decodedKey, ignoreList) {
			log.Printf("Skipping ignored key in ignoreList %s\n", decodedKey)
			continue
		}

		// 根据源和目标的 prefix 创建目标 key；不在源 prefix 下的 key 保留完整路径
		rel, ok := relKey(decodedKey, from.prefix)
		if !ok {
			rel = decodedKey
		}
		fileInfo := FileInfo{
			FromKey:    decodedKey,
			FromBucket: record.S3.Bucket.Name,
			Size:       record.S3.Object.Size,
			ToBucket:   to.bucket,
			ToKey:      targetKey(to.prefix, rel),
		}

		switch {
		case strings.HasPrefix(record.EventName, "ObjectCreated:"):
			targetObjectList := make([]*s3.Object, 0) // 按照SQS消息来传输，将忽略targetObjectList
			multipartUploadsList := make([]*s3.MultipartUpload, 0)
			if fileInfo.Size >= cfg.ResumableThreshold {
				multipartUploadsList, _ = getMultipartUploadList(to.svc, fileInfo.ToBucket, fileInfo.ToKey) // 查当前key是否有未完成的Multipart Upload
			}
			err = s3tos3Object(from, to, fileInfo, multipartUploadsList, targetObjectList)
		case strings.HasPrefix(record.EventName, "ObjectRemoved:"):
			err = delObjcet(to.svc, fileInfo.ToBucket, fileInfo.ToKey)
		}
		if err != nil {
			log.Printf("Worker %d: Failed to process s3://%s, ERR: %v\n", i, path.Join(fileInfo.FromBucket, fileInfo.FromKey), err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func delSQS(message *sqs.Message, sqsSvc *sqs.SQS) error {
	_, err := sqsSvc.DeleteMessage(&sqs.DeleteMessageInput{
		QueueUrl:      &cfg.SQSUrl,
		ReceiptHandle: message.ReceiptHandle,
	})
	if err != nil {
		return err
	}
	return nil
}

func delObjcet(svc *s3.S3, bucket, key string) error {
	_, err := svc.DeleteObject(&s3.DeleteObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return err
	}
	return nil
}
