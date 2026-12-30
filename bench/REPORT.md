# jitIceberg Maintenance on AWS: GPU table maintenance for Apache Iceberg

**Status:** measured December 2026, AWS eu-north-1.
**Audience:** lakehouse operators, managed table services, engine vendors.
**Data:** [`data/`](data); every number below is a row there.

## 1. Summary

| Workload (all answers equal to Spark's) | jitmaint, 1x L40S | Spark, same instance | Spark, Xeon 6 at similar price |
|---|---|---|---|
| Sorted compaction, TPC-DS SF100 `store_sales` (282M rows), three delete layouts | 26-28 s | 170-181 s | 77-83 s |
| Grouped aggregate over `store_sales` with deletes | 0.36-0.48 s | 3.5-4.8 s | 1.35-1.85 s |
| Equality deletes to deletion vectors, `store_sales` | 0.41-0.48 s (CPU twin 1.04-1.06 s) | 156 s (a full rewrite) | 77 s (a full rewrite) |
| Bin-pack compaction, the seven TPC-DS SF10 fact tables | 5.3 s | 66.5 s | 51.1 s |
| LST-Bench WP3: each background compaction | 10-13 s | 81-82 s | - |

**Findings:**
1. **Maintenance is 6-10x faster than Spark on the same instance.** Against Spark on a CPU instance of similar
   price (`m8id.8xlarge`, Xeon 6, 32 vCPUs, $2.22/h), it is **3.0-3.8x faster and 2.1-2.7x cheaper**. One sorted
   compaction of `store_sales` costs 2.4 US cents on the GPU and 5.1 on the CPU instance.
2. **Converting CDC equality deletes takes under a second** on a 282M-row table and rewrites no data. Under a
   writer committing every few hundred milliseconds, all 600 conversions committed, and the answers were equal to
   a never-converted copy.
3. **GDPR erasure is complete and checked, but not faster at this scale.**
   - After erase, purge and expire, no erased row is read or stored in the live files of any of seven TPC-DS tables. The
     check reads every live data file directly.
   - At SF10 with 1 in 1000 customers erased, the GPU's share is small: conversion took 3.7-4.0 s against 2.9-3.0 s
     on the CPU twin, and the purge about as long as Spark's.
4. **Plain reads do not pay for a GPU.**
   - On TPC-DS SF100 the RAPIDS Accelerator for Spark is the faster GPU engine: 3.42x over Spark against jitmaint's
     engine at 1.26x, and 1.85x faster than jitmaint's engine reading from S3.
   - A similarly priced CPU instance runs plain TPC-DS cheaper than the GPU.
   - jitmaint is a maintenance product.

## 2. System under test

- **jitmaint CLI** (this repo) on jitIceberg's engine: Apache Iceberg with a GPU module.
  - TornadoVM, built from source at a pinned commit with beehive-lab/TornadoVM#1374 and #1391.
  - NVIDIA libcudf 26.08 (CUDA 13).
  - JDK 21.
- **Baseline:** Spark 3.5.9 with Iceberg's own runners (`rewrite_data_files`), local mode on all host cores.
  Spark RAPIDS 26.08.1 for the read comparison.
- **Iceberg semantics are unchanged.** Every operation is one Iceberg commit validated against the snapshot it
  planned.

## 3. Method

**Instances** (on-demand, eu-north-1):

| Role | Instance | Hardware | Price |
|---|---|---|---|
| GPU | `g6e.4xlarge` | NVIDIA L40S 48 GB, 16 vCPUs | $3.187/h |
| CPU at similar price | `m8id.8xlarge` | Intel Xeon 6, 32 vCPUs | $2.218/h |

- **Same-instance pinning.** When AWS had no `g6e.4xlarge` capacity, the run used a `g6e.8xlarge` pinned to 16
  vCPUs, so it matched the `g6e.4xlarge` and was priced as one.
- **Data:**
  - TPC-DS SF10 and SF100, generated with DuckDB's `tpcds` extension, written as Iceberg v2 and v3 tables.
  - `store_sales` SF100 is partitioned by month, with the same 2% of tickets deleted by position deletes, by
    deletion vectors, and by per-partition equality deletes.
  - 100M-row micro tables.
  - LST-Bench WP2/WP3 on TPC-DS SF10.
- **Measurement:**
  - Warm runs after one discarded run.
  - Speedups divide Spark's fastest by the GPU's slowest.
  - Maintenance is rolled back between runs, so every run rewrites the same files.
- **Checks:**
  - Every compaction compares row count and a checksum of every numeric column before and after.
  - Every query result is checksummed against Spark's.
  - Every erasure reads all live files back.

## 4. Results

- **Compaction:**
  - [`data/dsops-l40s.csv`](data/dsops-l40s.csv): `store_sales` SF100, aggregate, sorted compaction and
    conversion; GPU, CPU twin and Spark on the same instance.
  - [`data/compaction-l40s.csv`](data/compaction-l40s.csv) and [`data/compaction-xeon6.csv`](data/compaction-xeon6.csv):
    bin-pack per table, the GPU and Spark on the L40S instance, and Spark on Xeon 6.
- **LST-Bench:** [`data/lstbench-l40s.csv`](data/lstbench-l40s.csv).
  - WP2: compaction 34 s against Spark's 209 s, with queries and data maintenance unchanged.
  - WP3: background compaction 10-13 s against 81-82 s; foreground query batches 31-38 s against 31-47 s.
- **Conversion under a CDC writer:** [`data/concurrent-l40s.csv`](data/concurrent-l40s.csv). 600 attempts while a
  second thread commits 1,000 random equality-delete keys every 100 ms; all committed on the GPU and the CPU twin,
  with answers equal to an unconverted copy.
- **GDPR erasure:** [`data/gdpr-l40s.csv`](data/gdpr-l40s.csv). TPC-DS SF10, erasing the customers with key mod
  1000 = 0 from the seven tables that hold them.
  - Before the purge, the rows read as gone but are still stored.
  - After purge and expiry: 0 read, 0 stored in live files, 0 delete files left.
- **Reads, for scope:**
  - [`data/tpcds-sf100-l40s.csv`](data/tpcds-sf100-l40s.csv): TPC-DS SF100 on the L40S instance; 103 of 103
    queries equal to Spark on every engine.
  - [`data/s3-reads-l40s.csv`](data/s3-reads-l40s.csv): the same, reading from S3.

## 5. Where the time goes

- **Compaction:** decode, apply the deletes and encode all run on the GPU. With 16 vCPUs, Spark spends most of
  its time decoding and encoding Parquet.
- **Conversion:** reads only the key columns and writes one small vector per data file, which is why it beats a
  rewrite by two orders of magnitude on any hardware. The GPU adds 2.2-2.6x over the same algorithm on the CPU.

## 6. Threats to validity

- **Narrow setup:**
  - One region, on-demand prices on one date, one GPU model for the headline numbers.
  - Synthetic deletes (TPC-DS and micro tables), not a production delete distribution.
  - Single-node only. The engine's Spark path runs compaction on executors' GPUs, checked on a local two-executor
    cluster, but multi-node runs are not yet measured.
- **Stack:** results used a TornadoVM build with two fixes that the 8.2.0 release lacks (see
  [docs/FAQ.md](../docs/FAQ.md)).
- **CDC tables:** CH-benCHmark (four tables from a Flink CDC pipeline, AWS A10G `g5.8xlarge`, two runs each,
  2026-12-07): the GPU rewrite reads back equal (rows and checksum) with no delete file left, 3.4-12x faster than
  Spark's rewriter on the same instance (order_line 8.4-13.8 s vs 100-102 s, stock 6.3-7.8 s vs 47-64 s,
  customer 6.6-8.1 s vs 27 s, new_order 1.5-3.2 s vs 15 s). Two earlier failures are resolved: a string column
  larger than its Parquet statistics suggested (fixed in the engine) and a stale read-back in the benchmark
  harness. **Limitation:** the GPU writes 218-245 output files where Spark writes 1-3, because it batches only files
  that share an equality-delete set and almost every CDC data file has its own.

## 7. Reproducibility

[README.md](README.md) in this directory reproduces the headline workload (TPC-DS SF100 `store_sales`, sorted
compaction and equality-delete removal, jitmaint against Spark) with one command per instance: `docker/Dockerfile.bench`
pins the versions above (Spark 3.5.9, Iceberg 1.12.0, DuckDB 1.5.6), and `bench/reproduce.sh` runs the same
measurement code as these results (the engine's `TpcdsBench` and `tpcds_partitioned_bench.py`). `bench/summarize.py`
prints the results table from its CSVs, and from the CSVs in [data/](data/). The other workloads (LST-Bench,
CH-benCHmark, GDPR erasure, reads) ran in the beestream evaluation runner, from the engine's scripts under
`engine/tornadovm/`.
