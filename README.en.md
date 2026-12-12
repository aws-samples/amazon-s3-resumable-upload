# Amazon S3 Resumable Transfer V2

中文 README: [README.md](README.md)

`s3trans` is a multi-threaded, resumable transfer tool for object storage. It is built for bulk upload, download and migration of large files between local disks and object storage, or between object storage services. It supports Amazon S3, Alibaba Cloud OSS, Tencent Cloud COS, Google Cloud Storage, Huawei Cloud OBS and other S3-API-compatible storage.

V2 is rewritten in Go. The same binary covers several scenarios, selected by parameters:

- Single-machine upload, download, and S3-to-S3 transfer
- Cluster mode scanner node (compares source and destination, sends jobs to SQS)
- Cluster mode worker node (receives jobs from SQS and transfers them)

![Architecture 1](./img/arch-en1.png)
![Architecture 2](./img/arch-en2.png)

## Contents

- [Features](#features)
- [Quick start](#quick-start)
- [Single-machine usage](#single-machine-usage)
- [Cluster mode](#cluster-mode)
- [Download from a presigned URL or URL list](#download-from-a-presigned-url-or-url-list)
- [Parameters](#parameters)
- [Config file](#config-file)
- [Appendix: SQS access policy example](#appendix-sqs-access-policy-example)

## Features

### Performance

- Multi-threaded transfer: multiple files in parallel, and multiple parts of each file in parallel, with built-in flow control.
- Resumable transfer and automatic retries. Transferred parts are reused only if the source file and the part size have not changed; otherwise the file is transferred again.
- Every failed object is counted. At the end the tool prints `FailedObjects` and exits with code 1, so scripts can detect failures. Run the same command again to transfer only what failed or is missing.
- Data passes through the transfer node's memory one part at a time and is never written to disk, which is faster and safer. Supports single files from 0 bytes up to TB size.
- Test results:
  - Cluster mode, 10 × m5.large: 1.2 TB migrated from us-east-1 to cn-northwest-1 in about 1 hour.
  - Single m6i.8xlarge (`-n 16`), two S3 buckets in the same Region: sustained about 12 Gbps.
- Parallel listing: listing recurses through `/`-delimited prefixes concurrently. A bucket with 30 million objects takes over 90 minutes with a normal list (e.g. `aws s3 ls`), and 1 to 2 minutes with 64 concurrent list threads on 16 vCPUs. Parallel listing is used for the destination bucket with `-l`, and for both source and destination on the cluster scanner node.

### Sources and destinations

- Source and destination can be: a local directory or file, Amazon S3, Alibaba Cloud OSS, Tencent Cloud COS, Google GCS, or other S3-compatible storage.
- No need to choose a mode. The tool detects it from the source and destination URLs or local paths. Either side can be a single file/object, a whole directory, or a bucket/prefix.
- S3 prefixes match on directory boundaries: `s3://bucket/data` means the object `data` itself or objects under `data/`, not `data2/` or `data_bak/`.
- The source can be a presigned URL or a file listing URLs. When generating presigned URLs, make sure to use the bucket's correct Region.
- Source storage supports `no-sign-request` (anonymous access) and `request-payer` (requester pays).
- Destination S3 supports setting the storage class (`--storage-class`) and ACL (`--acl`).
- Optionally copy source object metadata to the destination (`--transfer-metadata`). This requires one Head request per object, which slows the transfer and adds request costs on the source.

### Comparison and job control

- Compares object names and sizes between source and destination, and transfers only what differs. Two comparison methods:
  - Default: list the source and Head each destination object while transferring. Transfer starts right after you run the command (similar to AWS CLI).
  - `-l`: list the destination bucket first, then compare. Listing is more efficient and cheaper than Head per object, but transfer waits until listing finishes. **Recommended.**
- `-s`: skip comparison and overwrite all objects.
- `--work-mode DRYRUN`: only compare source and destination and count the objects and total size to transfer. No data is transferred.
- Ignore list: source keys or local paths matching a prefix in the ignore list are not transferred.
- Optionally write the scanned job list to a file, and write the log of messages sent to SQS to a file.
- Configurable resumable threshold, part size, concurrency, request timeout, max retries, and skipping the confirmation prompt.

## Quick start

### 1. Install Go and Git

Example for Amazon Linux:

```shell
sudo yum install go git -y
```

In China Regions, you can set a Go proxy to speed up dependency downloads:

```shell
go env -w GOPROXY=https://goproxy.cn,direct
```

### 2. Download and build

```shell
git clone https://github.com/aws-samples/amazon-s3-resumable-upload
cd amazon-s3-resumable-upload
go build .   # downloads dependencies and builds the s3trans binary
```

### 3. Show help

```shell
./s3trans -h
```

Basic usage:

```shell
./s3trans FROM_URL TO_URL [OPTIONS]
```

- `FROM_URL`: data source, e.g. `/home/user/data` or `s3://bucket/prefix`
- `TO_URL`: transfer target, e.g. `/home/user/data` or `s3://bucket/prefix`

## Single-machine usage

### Credentials and Region

- Without a profile, the default profile in `~/.aws/credentials` is used.
- On EC2 with an IAM Role (no profile configured), specify the Region with `--from-region` / `--to-region`.
- With a profile but no Region, the tool looks up the bucket's Region automatically.

### Download from S3 to local

```shell
# Use the default profile
./s3trans s3://bucket-name/prefix /local/path

# Use the EC2 IAM Role, Region required
./s3trans s3://bucket-name/prefix /local/path --from-region=my_region

# Use a named profile
./s3trans s3://bucket-name/prefix /local/path --from-profile=source_profile
```

### Upload from local to S3

```shell
# Use the default profile
./s3trans /local/path s3://bucket-name/prefix

# Use the EC2 IAM Role, Region required
./s3trans /local/path s3://bucket-name/prefix --to-region=my_region

# Use a named profile
./s3trans /local/path s3://bucket-name/prefix --to-profile=dest_profile
```

### S3 to S3

```shell
./s3trans s3://bucket-name/prefix s3://bucket-name/prefix \
    --from-profile=source_profile --to-profile=dest_profile

# Source uses the default profile or the EC2 IAM Role, source Region required
./s3trans s3://bucket-name/prefix s3://bucket-name/prefix \
    --from-region=my_region --to-profile=dest_profile
```

### Non-AWS S3-compatible storage

Specify the endpoint with `--from-endpoint` / `--to-endpoint`:

```shell
./s3trans s3://bucket-gcs-test s3://bucket-virginia \
    --from-profile=gcs_profile --to-profile=aws_profile \
    --from-endpoint=https://storage.googleapis.com
```

You can also use these short names for the endpoint (case-sensitive):

| Short name | Actual endpoint | Note |
| --- | --- | --- |
| `Google_GCS` | `https://storage.googleapis.com` | |
| `Aliyun_OSS` | `https://oss-<region>.aliyuncs.com` | Region is required |
| `Tencent_COS` | `https://cos.<region>.myqcloud.com` | Region is required |

For other storage (e.g. Huawei Cloud OBS), use the full endpoint URL.

### Common options

- `-l`: list the destination bucket before comparing and transferring, to reduce request costs.
- `-n`: concurrency (NumWorkers), see [Parameters](#parameters).
- `-y`: skip the confirmation prompt. When run in a terminal without `-y`, the tool shows the settings and waits for you to type `y`. Non-interactive runs (systemd, nohup, pipes) do not wait.

Windows example:

```shell
./s3trans C:\Users\Administrator\Downloads\test\ s3://my-bucket/win2/ --to-profile sin -l -n 8 -y
```

### Count before transferring (DRYRUN)

```shell
./s3trans s3://from_bucket/prefix s3://to_bucket/prefix \
    --from-profile us --to-profile bjs \
    --work-mode DRYRUN -l -n 8
```

### Ignore list

Use `--ignore-list-path` to point to an ignore list file. Anything that **starts with** a line in the file is not transferred. What is matched:

- S3 source: the full S3 key (including the source prefix).
- Local source: the path relative to the source directory (e.g. `test1/abc.zip` when uploading `/home/user/data/`). The full local path also works (a leading `/` is ignored).

Blank lines are ignored. For example, with `--ignore-list-path=./ignore-list.txt` and this file content:

```text
test2/
test1
```

- Skipped: `test2/abc.zip`, `test1/abc.zip`, `test1`, `test1.zip`, `test2/cde/efg`
- Transferred (prefix does not match): `test3/test1`, `test3/test2/`

## Cluster mode

Cluster mode has one scanner node and multiple worker nodes, which share jobs through an SQS queue.

Both node types need:

- Source and destination URLs
- `--sqs-url`: the SQS queue URL. The Region is taken from the URL.
- `--sqs-profile`: the profile used to access SQS. Without it, the EC2 IAM Role is used.

### Scanner node (SQS_SEND)

Compares the source bucket/prefix with the destination bucket/prefix, and sends the differing objects to SQS as jobs.

Optional parameters:

- `--joblist-write-to-filepath`: write the scanned job list to a file
- `--sqs-log-to-filename`: write the log of messages sent to SQS to a file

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

### Worker node (SQS_CONSUME)

Receives jobs from SQS and transfers the data. You can run it on many machines at the same time.

- A message is deleted only after every object in it has been transferred. Failed messages are received again after the visibility timeout. Configure a dead-letter queue (redrive policy) so that a message that keeps failing is not retried forever.
- While a message is being processed, the tool extends its visibility timeout to 300 seconds every 120 seconds, so long transfers of large files are not picked up by another node.
- Keys in messages are URL-encoded, the same as S3 event notifications. Unconsumed messages generated by an older SQS_SEND have unencoded keys, and keys containing `+` or `%` will be decoded wrongly; run SQS_SEND again after upgrading.

```shell
./s3trans s3://from_bucket/prefix s3://to_bucket/ \
    --from-profile us --to-profile bjs \
    --work-mode SQS_CONSUME \
    --sqs-profile us \
    --sqs-url "https://sqs.<region>.amazonaws.com/<account_id>/<queue_name>" \
    -y -l -n 8
```

## Download from a presigned URL or URL list

Download a single URL (e.g. a presigned URL) with multiple threads. Quote the URL:

```shell
./s3trans "https://your_bucket.s3.region.amazonaws.com/prefix/filename?X-Amz-Algorithm=xxxx&X-Amz-Credential=xxxx&X-Amz-Date=xxxx&X-Amz-Expires=xxxx&X-Amz-SignedHeaders=host&X-Amz-Signature=xxxx" /localpath_download_to/
```

Download from a URL list file, one URL per line:

```shell
./s3trans /mypath/list_file.txt /localpath_download_to/ \
    --work-mode HTTP_DOWNLOAD_LIST
```

## Parameters

### Source and destination

| Parameter | Description |
| --- | --- |
| `--from-profile` | Source profile in `~/.aws/credentials`. Without it, the default profile is used; if there is no default profile, specify the Region |
| `--from-region` | Source Region, e.g. `cn-north-1`. If not set but a profile is set, the bucket's Region is detected automatically |
| `--from-endpoint` | Source endpoint, e.g. `https://storage.googleapis.com`, `https://oss-shenzhen.aliyuncs.com`, `https://cos.<region>.myqcloud.com`. Not needed for AWS S3 or local paths |
| `--to-profile` | Destination profile in `~/.aws/credentials`, same rules as above |
| `--to-region` | Destination Region, same rules as above |
| `--to-endpoint` | Destination endpoint, same rules as above |
| `--force-path-style` | Force path-style addressing instead of virtual-hosted style. See [Virtual hosting of buckets](http://docs.aws.amazon.com/AmazonS3/latest/dev/VirtualHosting.html) |
| `--no-sign-request` | The source bucket allows anonymous access; requests are not signed |
| `--request-payer` | The source bucket requires the requester to pay |

### Destination object properties

| Parameter | Description |
| --- | --- |
| `--storage-class` | Destination storage class, e.g. `STANDARD`, `REDUCED_REDUNDANCY`, `STANDARD_IA`, `ONEZONE_IA`, `INTELLIGENT_TIERING`, `GLACIER`, `DEEP_ARCHIVE`, `OUTPOSTS`, `GLACIER_IR`, `SNOW`, or other values supported by S3-compatible storage |
| `--acl` | Destination object ACL, e.g. `private`, `public-read`, `public-read-write`, `authenticated-read`, `aws-exec-read`, `bucket-owner-read`, `bucket-owner-full-control`. If not set, the bucket default applies (usually `private`) |
| `--transfer-metadata` | Get source object metadata and write it to the destination object. One extra API call per object |

### Comparison and execution

| Parameter | Description |
| --- | --- |
| `-l`, `--list-target` | **Recommended.** List the destination bucket and compare with the source before transferring. More efficient and cheaper than Head per object, but transfer waits until listing finishes (mitigated by parallel listing). Without it, each destination object is checked with Head before transfer, which starts faster but uses more API calls |
| `-s`, `--skip-compare` | Do not compare source and destination; overwrite all objects. No list or Head on the destination |
| `--ignore-list-path` | Path of the ignore list file, see [Ignore list](#ignore-list) |
| `-y`, `--y` | Skip the confirmation prompt. Without `-y`, the tool waits for confirmation only in an interactive terminal |
| `--work-mode` | Work mode, see the table below. If not set, the mode is detected from the source and destination |

`--work-mode` values:

| Value | Description |
| --- | --- |
| `SQS_SEND` | Scanner node: list source and destination, compare, and send transfer jobs to SQS |
| `SQS_CONSUME` | Worker node: receive jobs from SQS and transfer objects from source to destination |
| `DRYRUN` | Only compare source and destination and count the objects and size to transfer. No transfer |
| `HTTP_DOWNLOAD_LIST` | Read a URL list from a file (one presigned URL per line) and download them |

### Performance and retries

| Parameter | Default | Description |
| --- | --- | --- |
| `-n`, `--num-workers` | 4 | Concurrency n, see [What -n controls](#what--n-controls). Recommended n ≤ number of vCPUs |
| `--chunk-size` | 5 | Part size (MB) |
| `--resumable-threshold` | 50 | Files larger than this (MB) use resumable transfer |
| `--http-timeout` | 30 | API request timeout (seconds) |
| `--max-retries` | 5 | Max API request retries |
| `--retry-delay` | 5 | Delay between retries (seconds) |
| `--db-location` | `./download-status.db` | Local database file that records resumable download status |

#### What -n controls

| Stage | Max concurrency | Description |
| --- | --- | --- |
| Files | n | Number of files processed at the same time, in all modes |
| Parts of one file | 4n | Up to 4n parts of each file transfer at the same time |
| Listing destination / source bucket | 4n | Recursive concurrent listing by prefix |
| SQS_SEND message sending | n | n threads send messages in batches of 10 |
| SQS_CONSUME message receiving | n | n threads receive messages and share the file limit of n |

So for upload and S3-to-S3 transfer, up to about n × 4n = 4n² part requests can run at once (e.g. up to 256 with `-n 8`). Exception: when downloading from S3 to local, large files above the resumable threshold share one pool of 4n part slots, so total part concurrency is at most 4n.

### Cluster mode (SQS)

| Parameter | Description |
| --- | --- |
| `--sqs-url` | SQS queue URL to send or receive jobs, e.g. `https://sqs.us-east-1.amazonaws.com/my_account/my_queue_name` |
| `--sqs-profile` | Profile used to access SQS. Without it, the EC2 IAM Role is used; the Region is taken from `--sqs-url` |
| `--joblist-write-to-filepath` | Write the compared job list to this file, e.g. `./joblist.txt` |
| `--sqs-log-to-filename` | Write the log of messages sent to SQS to this file, e.g. `./sqs-log.txt` |

## Config file

Instead of command-line parameters, you can create `config.yaml` in the directory where you run the tool, then just run `./s3trans FROM_URL TO_URL`. Command-line parameters take precedence over the config file.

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

## Appendix: SQS access policy example

For the case where S3 event notifications write to SQS:

- Write to SQS: `"Service": "s3.amazonaws.com"`
- Read from SQS: the EC2 Role or the AWS account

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
