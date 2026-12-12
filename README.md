# Amazon S3 Resumable Transfer V2（Amazon S3 断点续传传输 V2）

English README: [README.en.md](README.en.md)

`s3trans` 是一个多线程、支持断点续传的对象存储传输工具，适合批量大文件的上传、下载和跨对象存储迁移。支持 Amazon S3、阿里云 OSS、腾讯云 COS、Google GCS、华为云 OBS 等兼容 S3 API 的对象存储。

V2 用 Golang 重写，同一个程序通过参数切换不同场景：

- 单机上传、单机下载、S3 到 S3 传输
- 集群模式下的扫描节点（对比源和目的，把任务发到 SQS）
- 集群模式下的传输节点（从 SQS 取任务并传输）

![架构图 1](./img/arch-cn1.png)
![架构图 2](./img/arch-cn2.png)

## 目录

- [功能特性](#功能特性)
- [快速开始](#快速开始)
- [单机使用](#单机使用)
- [集群模式](#集群模式)
- [从 Presign URL 或 URL 列表下载](#从-presign-url-或-url-列表下载)
- [参数说明](#参数说明)
- [配置文件](#配置文件)
- [附录：SQS 访问策略示例](#附录sqs-访问策略示例)

## 功能特性

### 传输性能

- 多线程并发传输，多个文件并行，单个文件分片并行，充分利用带宽；内置流控。
- 断点续传、失败自动重试。只有在源文件未变化、分片大小未变化时才复用已传输的分片，否则重新传输该文件。
- 任何对象传输失败都会计数，结束时输出 `FailedObjects`，并以退出码 1 退出，方便脚本判断。再次运行同一命令即可只补传失败或缺失的部分。
- 数据只以单个分片的形式经过中转节点的内存，不落盘，速度更快也更安全。支持 0 字节到 TB 级的单个文件。
- 实测数据：
  - 集群模式 10 台 m5.large，从 us-east-1 迁移 1.2 TB 到 cn-northwest-1，用时约 1 小时。
  - 单机 m6i.8xlarge（`-n 16`），同 Region 两个 S3 桶之间持续传输约 12 Gbps。
- 多线程并行 List：按 `/` 分隔的目录层级递归并发 List。3000 万对象的桶，普通 List（如 `aws s3 ls`）需要 90 分钟以上；16 vCPU、64 并发 List 只需 1 到 2 分钟。并行 List 用于 `-l` 时 List 目的桶，以及集群扫描节点 List 源和目的桶。

### 源和目的

- 源和目的可以是：本地目录或文件、Amazon S3、阿里云 OSS、腾讯云 COS、Google GCS 等 S3 兼容存储。
- 无需指定工作模式，程序根据源和目的的 URL 或本地路径自动识别。可以是单个文件/对象、整个目录或桶/前缀。
- S3 前缀按目录边界匹配：`s3://bucket/data` 表示对象 `data` 本身或 `data/` 目录下的对象，不包含 `data2/`、`data_bak/` 等。
- 源可以是 Presign URL 或 URL 列表文件（生成 Presign URL 时请指定 Bucket 所在的正确 Region）。
- 源存储支持 `no-sign-request`（匿名访问）和 `request-payer`（请求者付费）。
- 目的 S3 支持设置存储级别（`--storage-class`）和 ACL（`--acl`）。
- 可选把源对象的 Metadata 一并复制到目的（`--transfer-metadata`）。注意这需要对每个对象做一次 Head 请求，会降低速度并增加源端请求费用。

### 对比与任务控制

- 自动对比源和目的的对象名与大小，只传输不一致的部分。两种对比方式：
  - 默认：边 List 源边逐个 Head 目的对象对比，输入命令后立即开始传输（类似 AWS CLI）。
  - `-l`：先 List 目的桶再对比。List 比逐个 Head 效率更高，也更省请求费用，只是开始传输前要等 List 完成。**推荐使用。**
- `-s`：不做对比，直接覆盖所有对象。
- `--work-mode DRYRUN`：只对比源和目的，统计需要传输的对象数量和大小，不传输数据。
- 排除列表：源 Key 或本地路径匹配排除列表前缀的不传输。
- 可把扫描出的任务列表写入文件，可把已发送到 SQS 的消息日志写入文件。
- 可设置断点续传阈值、分片大小、并发数、请求超时、最大重试次数、跳过确认直接执行等。

## 快速开始

### 1. 安装 Go 和 Git

以 Amazon Linux 为例：

```shell
sudo yum install go git -y
```

在中国区可以设置 Go 代理加速下载依赖：

```shell
go env -w GOPROXY=https://goproxy.cn,direct
```

### 2. 下载并编译

```shell
git clone https://github.com/aws-samples/amazon-s3-resumable-upload
cd amazon-s3-resumable-upload
go build .   # 下载依赖并编译，生成可执行文件 s3trans
```

### 3. 查看帮助

```shell
./s3trans -h
```

基本用法：

```shell
./s3trans FROM_URL TO_URL [OPTIONS]
```

- `FROM_URL`：数据源，例如 `/home/user/data` 或 `s3://bucket/prefix`
- `TO_URL`：传输目标，例如 `/home/user/data` 或 `s3://bucket/prefix`

## 单机使用

### 凭证与 Region

- 不指定 profile 时使用 `~/.aws/credentials` 中的 default profile。
- 在 EC2 上使用 IAM Role（没有配置 profile）时，需要用 `--from-region` / `--to-region` 指定 Region。
- 指定了 profile 但没有指定 Region 时，程序会自动查询 Bucket 所在的 Region。

### 从 S3 下载到本地

```shell
# 使用 default profile
./s3trans s3://bucket-name/prefix /local/path

# 使用 EC2 IAM Role，需指定 Region
./s3trans s3://bucket-name/prefix /local/path --from-region=my_region

# 指定 profile
./s3trans s3://bucket-name/prefix /local/path --from-profile=source_profile
```

### 从本地上传到 S3

```shell
# 使用 default profile
./s3trans /local/path s3://bucket-name/prefix

# 使用 EC2 IAM Role，需指定 Region
./s3trans /local/path s3://bucket-name/prefix --to-region=my_region

# 指定 profile
./s3trans /local/path s3://bucket-name/prefix --to-profile=dest_profile
```

### S3 到 S3

```shell
./s3trans s3://bucket-name/prefix s3://bucket-name/prefix \
    --from-profile=source_profile --to-profile=dest_profile

# 源端使用 default profile 或 EC2 IAM Role，需指定源 Region
./s3trans s3://bucket-name/prefix s3://bucket-name/prefix \
    --from-region=my_region --to-profile=dest_profile
```

### 非 AWS 的 S3 兼容存储

需要通过 `--from-endpoint` / `--to-endpoint` 指定 Endpoint：

```shell
./s3trans s3://bucket-gcs-test s3://bucket-virginia \
    --from-profile=gcs_profile --to-profile=aws_profile \
    --from-endpoint=https://storage.googleapis.com
```

Endpoint 也可以使用以下简称（区分大小写）：

| 简称 | 实际 Endpoint | 说明 |
| --- | --- | --- |
| `Google_GCS` | `https://storage.googleapis.com` | |
| `Aliyun_OSS` | `https://oss-<region>.aliyuncs.com` | 必须同时指定 Region |
| `Tencent_COS` | `https://cos.<region>.myqcloud.com` | 必须同时指定 Region |

其他存储（如华为云 OBS）直接填写完整的 Endpoint URL。

### 常用参数组合

- `-l`：先 List 目的桶再对比传输，节省请求费用。
- `-n`：并发数（NumWorkers），见 [参数说明](#参数说明)。
- `-y`：跳过确认，直接执行。在终端里运行且没有 `-y` 时，程序会先显示配置并等待输入 `y` 确认；非交互方式运行（如 systemd、nohup、管道）不会等待。

Windows 示例：

```shell
./s3trans C:\Users\Administrator\Downloads\test\ s3://my-bucket/win2/ --to-profile sin -l -n 8 -y
```

### 先统计再传输（DRYRUN）

```shell
./s3trans s3://from_bucket/prefix s3://to_bucket/prefix \
    --from-profile us --to-profile bjs \
    --work-mode DRYRUN -l -n 8
```

### 排除列表

用 `--ignore-list-path` 指定排除列表文件，**以列表中某一行开头**的不会传输。匹配对象：

- 源是 S3 时：完整的 S3 Key（包含源前缀）。
- 源是本地目录时：相对于源目录的路径（例如上传 `/home/user/data/` 时为 `test1/abc.zip`），也兼容完整本地路径（开头的 `/` 会被忽略）。

空行会被忽略。例如 `--ignore-list-path=./ignore-list.txt`，文件内容为：

```text
test2/
test1
```

- 会被跳过：`test2/abc.zip`、`test1/abc.zip`、`test1`、`test1.zip`、`test2/cde/efg`
- 会正常传输（前缀不匹配）：`test3/test1`、`test3/test2/`

## 集群模式

集群模式由一个扫描节点和多个传输节点组成，通过 SQS 队列分发任务。

两种节点都需要：

- 源和目的 URL
- `--sqs-url`：SQS 队列 URL，Region 会从 URL 中自动提取
- `--sqs-profile`：访问 SQS 使用的 profile；不指定则使用 EC2 IAM Role

### 扫描节点（SQS_SEND）

对比源 Bucket/Prefix 和目的 Bucket/Prefix，把不一致的对象作为任务写入 SQS。

可选参数：

- `--joblist-write-to-filepath`：把扫描出的任务列表写入文件
- `--sqs-log-to-filename`：把发送到 SQS 的消息日志写入文件

```shell
./s3trans s3://from_bucket/ s3://to_bucket/prefix \
    --from-profile us --to-profile bjs \
    --work-mode SQS_SEND \
    --sqs-profile us \
    --sqs-url "https://sqs.<region>.amazonaws.com/<account_id>/<queue_name>" \
    --joblist-write-to-filepath "./my_joblist.log" \
    --sqs-log-to-filename "./sqssent.log" \
    -y -l -n 8
```

### 传输节点（SQS_CONSUME）

从 SQS 获取任务并传输数据。可以在多台机器上同时运行。

- 一条消息里的所有对象都传输成功后才删除该消息；失败的消息会在可见性超时后被重新消费。建议给队列配置死信队列（Redrive policy），避免一直失败的消息被无限重试。
- 处理消息期间，程序会每 120 秒把消息的可见性超时延长到 300 秒，大文件传输时间较长也不会被其他节点重复消费。
- 消息中的 Key 按 S3 事件通知的格式做 URL 编码。由旧版本 SQS_SEND 生成、尚未消费的消息里 Key 没有编码，含 `+`、`%` 的 Key 会解析错误，升级后建议重新运行 SQS_SEND。

```shell
./s3trans s3://from_bucket/prefix s3://to_bucket/ \
    --from-profile us --to-profile bjs \
    --work-mode SQS_CONSUME \
    --sqs-profile us \
    --sqs-url "https://sqs.<region>.amazonaws.com/<account_id>/<queue_name>" \
    -y -l -n 8
```

## 从 Presign URL 或 URL 列表下载

多线程下载单个 URL（如 Presign URL），URL 需要用引号包起来：

```shell
./s3trans "https://your_bucket.s3.region.amazonaws.com/prefix/filename?X-Amz-Algorithm=xxxx&X-Amz-Credential=xxxx&X-Amz-Date=xxxx&X-Amz-Expires=xxxx&X-Amz-SignedHeaders=host&X-Amz-Signature=xxxx" /localpath_download_to/
```

按 URL 列表文件下载，文件中每行一个 URL：

```shell
./s3trans /mypath/list_file.txt /localpath_download_to/ \
    --work-mode HTTP_DOWNLOAD_LIST
```

## 参数说明

### 源和目的

| 参数 | 说明 |
| --- | --- |
| `--from-profile` | 源在 `~/.aws/credentials` 中的 profile。不指定则用 default profile；没有 default profile 时需指定 Region |
| `--from-region` | 源 Region，例如 `cn-north-1`。未指定但设置了 profile 时自动查询 Bucket 的 Region |
| `--from-endpoint` | 源 Endpoint，例如 `https://storage.googleapis.com`、`https://oss-shenzhen.aliyuncs.com`、`https://cos.<region>.myqcloud.com`。AWS S3 或本地路径无需指定 |
| `--to-profile` | 目的在 `~/.aws/credentials` 中的 profile，规则同上 |
| `--to-region` | 目的 Region，规则同上 |
| `--to-endpoint` | 目的 Endpoint，规则同上 |
| `--force-path-style` | 强制使用路径样式寻址（path-style）而不是虚拟主机样式。参考 [Virtual hosting of buckets](http://docs.aws.amazon.com/AmazonS3/latest/dev/VirtualHosting.html) |
| `--no-sign-request` | 源桶允许匿名访问，请求不签名 |
| `--request-payer` | 源桶要求请求者付费 |

### 目的对象属性

| 参数 | 说明 |
| --- | --- |
| `--storage-class` | 目的存储级别，例如 `STANDARD`、`REDUCED_REDUNDANCY`、`STANDARD_IA`、`ONEZONE_IA`、`INTELLIGENT_TIERING`、`GLACIER`、`DEEP_ARCHIVE`、`OUTPOSTS`、`GLACIER_IR`、`SNOW`，或其他 S3 兼容存储支持的值 |
| `--acl` | 目的对象 ACL，例如 `private`、`public-read`、`public-read-write`、`authenticated-read`、`aws-exec-read`、`bucket-owner-read`、`bucket-owner-full-control`。不设置则使用桶的默认设置（通常是 `private`） |
| `--transfer-metadata` | 获取源对象的 Metadata 并写到目的对象。每个对象多一次 API 调用 |

### 对比与执行

| 参数 | 说明 |
| --- | --- |
| `-l`, `--list-target` | **推荐。** 先 List 目的桶，与源对比后再传输。比逐个 Head 更高效、更省费用，但要等 List 完成才开始传输（已用并行 List 缓解）。不设置时，传输每个对象前先 Head 目的对象检查，启动更快但 API 调用更多 |
| `-s`, `--skip-compare` | 不对比源和目的，直接覆盖所有对象。不 List 也不 Head 目的 |
| `--ignore-list-path` | 排除列表文件路径，见 [排除列表](#排除列表) |
| `-y`, `--y` | 跳过确认，直接执行。没有 `-y` 时仅在交互式终端中等待确认 |
| `--work-mode` | 工作模式，见下表。不设置时根据源和目的自动识别 |

`--work-mode` 取值：

| 取值 | 说明 |
| --- | --- |
| `SQS_SEND` | 扫描节点：List 源和目的进行对比，把传输任务发送到 SQS |
| `SQS_CONSUME` | 传输节点：从 SQS 获取任务，把对象从源传输到目的 |
| `DRYRUN` | 只对比源和目的，统计需要传输的对象数量和大小，不传输 |
| `HTTP_DOWNLOAD_LIST` | 从文件中读取 URL 列表（每行一个 Presign URL）并下载 |

### 性能与重试

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `-n`, `--num-workers` | 4 | 并发数 n，详见下方 [并发数 -n 的含义](#并发数--n-的含义)。推荐 n 不超过 vCPU 数量 |
| `--chunk-size` | 5 | 分片大小（MB） |
| `--resumable-threshold` | 50 | 文件大于该值（MB）时使用断点续传 |
| `--http-timeout` | 30 | API 请求超时（秒） |
| `--max-retries` | 5 | API 请求最大重试次数 |
| `--retry-delay` | 5 | 重试间隔（秒） |
| `--db-location` | `./download-status.db` | 记录下载断点续传状态的本地数据库文件 |

#### 并发数 -n 的含义

| 环节 | 并发上限 | 说明 |
| --- | --- | --- |
| 文件 | n | 同时处理的文件数，所有模式相同 |
| 单个文件的分片 | 4n | 每个文件最多 4n 个分片同时传输 |
| List 目的桶 / 源桶 | 4n | 按目录前缀递归并发 List |
| SQS_SEND 发送消息 | n | n 个线程批量发送，每批 10 条 |
| SQS_CONSUME 消费消息 | n | n 个线程拉取消息，共享"文件"并发上限 n |

因此上传和 S3 到 S3 传输时，同时进行的分片请求最多约 n × 4n = 4n²（例如 `-n 8` 时最多 256 个）。例外：从 S3 下载到本地时，超过断点续传阈值的大文件共享同一个 4n 的分片并发池，所以分片总并发最多 4n。

### 集群模式（SQS）

| 参数 | 说明 |
| --- | --- |
| `--sqs-url` | 发送或消费任务的 SQS 队列 URL，例如 `https://sqs.us-east-1.amazonaws.com/my_account/my_queue_name` |
| `--sqs-profile` | 访问 SQS 使用的 profile。不指定则使用 EC2 IAM Role，Region 从 `--sqs-url` 自动提取 |
| `--joblist-write-to-filepath` | 把对比得到的任务列表写入该文件，例如 `./joblist.txt` |
| `--sqs-log-to-filename` | 把发送到 SQS 的消息日志写入该文件，例如 `./sqs-log.txt` |

## 配置文件

除了命令行参数，也可以在程序运行目录下创建 `config.yaml`，之后只需运行 `./s3trans FROM_URL TO_URL`。命令行参数优先于配置文件。

```yaml
from-profile: "your_from_profile"
to-profile: "your_to_profile"
from-endpoint: "your_from_endpoint"
to-endpoint: "your_to_endpoint"
from-region: "your_from_region"
to-region: "your_to_region"
force-path-style: false
storage-class: "your_storage_class"
acl: "your_acl"
no-sign-request: false
request-payer: false
db-location: "./download-status.db"
list-target: false
skip-compare: false
transfer-metadata: false
http-timeout: 30
max-retries: 5
retry-delay: 5
chunk-size: 5
resumable-threshold: 50
num-workers: 4
y: false
work-mode: "your_work_mode"
sqs-url: "your_sqs_url"
sqs-profile: "your_sqs_profile"
joblist-write-to-filepath: "your_joblist_write_to_filepath"
sqs-log-to-filename: "your_sqs_log_to_filename"
ignore-list-path: "your_ignore_list_path"
```

## 附录：SQS 访问策略示例

适用于由 S3 事件通知触发写入 SQS 的场景：

- 写入 SQS：`"Service": "s3.amazonaws.com"`
- 读取 SQS：EC2 Role 或 AWS 账号

```json
{
  "Version": "2008-10-17",
  "Id": "__default_policy_ID",
  "Statement": [
    {
      "Sid": "__owner_statement",
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::my_account_number:root"
      },
      "Action": "SQS:*",
      "Resource": "arn:aws:sqs:us-west-2:my_account_number:s3_migration_queue"
    },
    {
      "Sid": "__sender_statement",
      "Effect": "Allow",
      "Principal": {
        "Service": "s3.amazonaws.com"
      },
      "Action": "SQS:SendMessage",
      "Resource": "arn:aws:sqs:us-west-2:my_account_number:s3_migration_queue"
    },
    {
      "Sid": "__receiver_statement",
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::my_account_number:root"
      },
      "Action": [
        "SQS:ChangeMessageVisibility",
        "SQS:DeleteMessage",
        "SQS:ReceiveMessage"
      ],
      "Resource": "arn:aws:sqs:us-west-2:my_account_number:s3_migration_queue"
    }
  ]
}
```

## License

This library is licensed under the MIT-0 License. See the [LICENSE](LICENSE) file.

Author: Huang, Zhuobin (James)
