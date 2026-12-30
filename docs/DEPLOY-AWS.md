# Deploying jitmaint on AWS

jitmaint runs as a container on one GPU instance next to your existing lakehouse. Your writers (Spark, Flink, Trino)
and catalog (Glue, REST, Hadoop) stay as they are, and jitmaint commits through Iceberg like any other writer.

## 1. Pick an instance

| Instance | GPU | vCPUs | On-demand (eu-north-1, Dec 2026) | For |
|---|---|---|---|---|
| `g6e.4xlarge` | L40S 48 GB | 16 | $3.19/h | the measured configuration; large tables |
| `g5.4xlarge` | A10G 24 GB | 16 | $1.72/h | medium tables |
| `g6.4xlarge` | L4 24 GB | 16 | $1.40/h | smaller tables, lowest cost |

- Use an AMI with the NVIDIA driver 580 or newer (CUDA 13); the AWS Deep Learning Base GPU AMI on Ubuntu 24.04
  works.
- Give it a gp3 or instance-store volume for the S3 read cache (`JITMAINT_JAVA_OPTS=-Diceberg.tornadovm.cacheDir=...`).

## 2. IAM

The instance role needs:
- read and write on the table bucket prefix;
- Glue table read and update, if you use Glue.

Minimal policy, with names to replace:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
     "Resource": "arn:aws:s3:::YOUR_BUCKET/YOUR_WAREHOUSE/*"},
    {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": "arn:aws:s3:::YOUR_BUCKET"},
    {"Effect": "Allow", "Action": ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:UpdateTable"],
     "Resource": ["arn:aws:glue:REGION:ACCOUNT:catalog", "arn:aws:glue:REGION:ACCOUNT:database/YOUR_DB",
                  "arn:aws:glue:REGION:ACCOUNT:table/YOUR_DB/*"]}
  ]
}
```

`DeleteObject` is needed by `erase` (it removes the files that held erased rows, and fails if they are still there). In a
bucket with versioning, also expire noncurrent versions, which keep the deleted files. For `compact` and
`convert` alone you can leave it out and expire snapshots with your usual job.

## 3. Run

```bash
docker run --rm --gpus all --ipc host ghcr.io/beestream-ai/jiticeberg-maint qualify   # GPU and driver check
docker run --rm --gpus all --ipc host ghcr.io/beestream-ai/jiticeberg-maint \
  estimate --catalog glue --warehouse s3://YOUR_BUCKET/YOUR_WAREHOUSE --table YOUR_DB.events
docker run --rm --gpus all --ipc host ghcr.io/beestream-ai/jiticeberg-maint \
  compact --catalog glue --warehouse s3://YOUR_BUCKET/YOUR_WAREHOUSE --table YOUR_DB.events --json /work/out.json
```

The container picks up the instance role through the EC2 metadata service; no keys go into the container.

## 4. Schedule

- **cron or a systemd timer** on a long-lived GPU instance: `compact` nightly, `convert` every few minutes
  for CDC tables.
- **An EventBridge schedule** that starts the instance, runs the container through SSM Run Command or user data,
  and stops it. You pay only while maintenance runs.
- **EMR or Spark:** the engine's `spark-submit-gpu` bundle runs `CALL system.rewrite_data_files` on the GPU (see
  ARCHITECTURE.md).

## 5. What it costs

`jitmaint estimate` prints the expected GPU time and cost for a table against Spark on a similarly priced CPU
instance. The measured reference is a sorted compaction of TPC-DS SF100 `store_sales` (14.6 GB): 27 s on a
`g6e.4xlarge`, 2.4 US cents, against 80 s and 5.1 US cents with Spark on an `m8id.8xlarge`.

## 6. Tear down

Stop or terminate the instance. jitmaint keeps no state outside your tables; the local read cache can be deleted at
any time.
