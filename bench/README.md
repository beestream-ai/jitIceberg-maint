# Reproducing the AWS results

Everything in the README's results table comes from one workload, TPC-DS SF100 `store_sales`, measured with the
scripts in this directory. This page runs it again, on the same AWS instances or on your own hardware.

## The instances

| Role | Instance | Hardware | Memory | Disk | Price (eu-north-1, on-demand, Dec 2026) |
|---|---|---|---|---|---|
| GPU: jitmaint, and Spark on the same host | `g6e.4xlarge` | 1x NVIDIA L40S 48 GB, AMD EPYC 7R13, 16 vCPUs | 128 GB | 600 GB NVMe | $3.187/h |
| CPU at similar price: Spark | `m8id.8xlarge` | Intel Xeon 6, 32 vCPUs | 128 GB | 1.9 TB NVMe | $2.218/h |
| CDC tables (CH-benCHmark) | `g5.8xlarge`, container held to 16 vCPUs | 1x NVIDIA A10G 24 GB | 128 GB | 900 GB NVMe | priced as a `g5.4xlarge`, $1.722/h |

- AMI: an Ubuntu 24.04 Deep Learning Base AMI with NVIDIA driver 580 or newer, Docker and the NVIDIA Container
  Toolkit. Put the data on the instance-store NVMe (mounted at `/data` below), not on EBS.
- When AWS has no `g6e.4xlarge` capacity, a `g6e.8xlarge` gives the same numbers when limited to 16 vCPUs
  (`docker run --cpuset-cpus 0-15 ...`); price it as a `g6e.4xlarge`.
- Any NVIDIA GPU with 24 GB or more and CUDA 13 runs the workload. Times scale with the GPU and the host disk.

## Steps

On the GPU instance, from a clone of this repository (`git clone --recurse-submodules`):

```bash
docker build -f docker/Dockerfile       -t jitmaint .
docker build -f docker/Dockerfile.bench -t jitmaint-bench .
docker run --rm --gpus all --ipc host -u $(id -u):$(id -g) -v /data:/data jitmaint-bench /data 100
```

This runs four steps, each also runnable alone as the third argument (`data`, `gpu`, `spark`, `summary`):

| Step | What | Time on `g6e.4xlarge` |
|---|---|---|
| `data` | DuckDB `dsdgen` SF100, then three partitioned Iceberg tables with the same 2% of tickets deleted: `ss_pos` (v2 position deletes), `ss_dv` (v3 deletion vectors), `ss_eq` (v3, one equality-delete file a partition, as a CDC writer leaves) | a few hours, most of it DuckDB's generator |
| `gpu` | jitmaint's engine: sorted compaction of the three tables, equality deletes to deletion vectors on `ss_eq` | 5 min |
| `spark` | Spark 3.5.9 with Iceberg 1.12.0's own procedures on the same tables: `rewrite_data_files` sorted, and bin-pack with deletes applied | 35 min |
| `summary` | the table below, from the CSVs in `/data/results-sf100/` | |

Every run is checked against the table's answer (row count and a checksum of the numeric columns) and rolled back,
so each run rewrites the same files. Three warm runs follow one discarded run (`RUNS=3`). A smaller scale factor
(`... jitmaint-bench /data 10`) runs the whole thing in under an hour.

For the comparison at similar price, run the same image on the `m8id.8xlarge` (no GPU needed), then summarise both:

```bash
# on the m8id.8xlarge
docker run --rm -u $(id -u):$(id -g) -v /data:/data jitmaint-bench /data 100 data
docker run --rm -u $(id -u):$(id -g) -v /data:/data jitmaint-bench /data 100 spark
# copy its /data/results-sf100 to the GPU instance as /data/results-xeon, then on the GPU instance
docker run --rm -v /data:/data --entrypoint python3 jitmaint-bench /opt/bench/summarize.py \
    /data/results-sf100 --spark-dir /data/results-xeon --cpu-price 2.218
```

## What you should see

Our runs. Their CSVs are in [data/dsops-runs/](data/dsops-runs/), and
`python3 bench/summarize.py bench/data/dsops-runs/l40s --spark-dir bench/data/dsops-runs/xeon6 --cpu-price 2.218`
prints the same table from them:

| Table | Operation | jitmaint, L40S (s) | Spark, same instance (s) | Spark, Xeon 6 (s) | Cost per run vs Xeon 6 |
|---|---|---|---|---|---|
| `ss_pos` | sorted compaction | 25.9-26.0 | 169.8 | 77.4-79.4 | 2.30 vs 4.77 cents |
| `ss_dv` | sorted compaction | 26.9-27.6 | 180.3-181.2 | 81.5-81.7 | 2.44 vs 5.02 cents |
| `ss_eq` | sorted compaction | 26.9-27.0 | 179.7-180.9 | 82.6-83.7 | 2.39 vs 5.09 cents |
| `ss_eq` | equality deletes removed | 0.4-0.5 (to deletion vectors) | 155.9-156.4 (rewrite) | 76.5-77.0 (rewrite) | 0.04 vs 4.72 cents |

Speedups divide Spark's fastest run by jitmaint's slowest. Host-to-host variation between two instances of the same
type was up to about 10% in our runs. Method, threats to validity and the other workloads (LST-Bench, CH-benCHmark
CDC, GDPR erasure, reads): [REPORT.md](REPORT.md).

## Without Docker

`bench/reproduce.sh` runs directly when `jitmaint` (from `./gradlew :cli:installDist`) is on the `PATH` and
`TORNADOVM_HOME`, `JAVA_HOME` (JDK 21), libcudf on `LD_LIBRARY_PATH`, `SPARK_HOME` (Spark 3.5.9),
`ICEBERG_SPARK_JAR` (iceberg-spark-runtime-3.5_2.12 1.12.0) and Python 3 with `duckdb==1.5.6` are set.
