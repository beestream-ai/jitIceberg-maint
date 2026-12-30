# What jitIceberg Maintenance gives you

All numbers are from AWS runs in December 2026, with each answer checked against Spark or Iceberg's own reader.
The method is in [bench/REPORT.md](../bench/REPORT.md). Run `jitmaint estimate` on your own table for its numbers,
and `jitmaint compact --dry-run` before you commit to anything.

## Lakehouse operators and platform teams

- **Maintenance that keeps up.**
  - Compaction runs 6-10x faster than Spark on the same instance.
  - Against Spark on a CPU instance of similar price, it runs 3.0-3.8x faster (TPC-DS SF100 `store_sales`, 282M
    rows).
  - A table that needed an hour-long Spark job overnight can be compacted many times a day.
- **Lower cost per maintenance run.** It is 2.1-2.7x cheaper than Spark on a similarly priced CPU instance; a
  sorted compaction of `store_sales` costs 2.4 instead of 5.1 US cents.
- **Fresher merge-on-read tables under change-data-capture.**
  - Flink and other CDC writers produce equality deletes, which every read must join.
  - jitmaint converts them into deletion vectors in under a second on a 282M-row table, without rewriting data.
  - It commits under a concurrent writer: 600 of 600 attempts committed, and no delete was lost.
- **GDPR and CCPA erasure with proof.**
  - `jitmaint erase` deletes, purges, expires and removes the replaced files in one command.
  - It then reads every live data file to show that no erased row is read or stored, and checks that the replaced
    files are gone from storage.
- **No change to queries or writers.**
  - The tables stay standard Iceberg, readable by Spark, Trino, Flink and DuckDB.
  - jitmaint commits through Iceberg's API, validated like any other writer.

## Managed table services (S3 Tables, Glue optimizers, BigLake, Snowflake, Databricks)

- **Less provider compute per compacted TB:**
  - Maintenance is billed per GB or per compute-hour.
  - The GPU does the same compaction for 2.1-2.7x less compute spend than a similarly priced CPU instance.
- **A larger compaction budget.** Operators ration compaction; LinkedIn's AutoComp works to a TB-hour budget. A
  faster compactor fits more tables into the same budget.

## Engine vendors (Dremio, Starburst, Onehouse, Apache Amoro)

- **A compaction and conversion worker** that runs beside a CPU engine on the same tables. It needs no change to the
  query engine.

## NVIDIA and GPU clouds

- **A new GPU workload class.** Table maintenance runs continuously, whether or not anyone is querying.
- **It complements the RAPIDS Accelerator.** RAPIDS reads Iceberg v1/v2 deletes, but has no v3 deletion vectors
  and no compaction procedures.

## The Apache Iceberg community

- **Two small engine-neutral hooks** ([apache/iceberg#18897](https://github.com/apache/iceberg/pull/18897)) that
  let any accelerator plug into Spark's reads and rewrites.
- **A scoped commit validation for conversion.** It validates only the files the conversion rewrites, which lets
  equality-delete conversion make progress under a busy CDC writer. Iceberg's stock whole-table validation
  rejected every attempt of a slower converter.

## When jitmaint does not pay

- **Plain analytical reads.** For tables without many deletes, the RAPIDS Accelerator is the faster GPU engine.
  For plain TPC-DS, a CPU instance of similar price is cheaper than a GPU.
- **Very small tables.** The GPU's start-up dominates, so the CPU is as good.
- **Tables with column types the device writer does not support.** `jitmaint qualify` says which tables these are.
