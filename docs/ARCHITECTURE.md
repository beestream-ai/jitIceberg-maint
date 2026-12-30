# How jitmaint works

```
jitmaint CLI (this repo)  ──►  engine: jitIceberg's iceberg-tornadovm  ──►  TornadoVM (Java -> CUDA)  +  libcudf (Parquet)
        │                         │
        │                         └── Iceberg core: planning, validation, commit
        └── Iceberg catalogs (Hadoop, Glue, REST incl. watsonx.data), verification on the CPU (Iceberg's generic reader)
```

## What Iceberg does

- **Plans:** which data files a group holds, and which delete files apply to each, by sequence number.
- **Validates:** each commit against the snapshot it planned.
- **Commits:** one `RewriteFiles` or `RowDelta` per operation.

None of this changes, so jitmaint's tables stay standard Iceberg, and its commits are ordinary Iceberg commits.

## What runs on the GPU

- **Compaction:**
  - libcudf decodes each group's columns.
  - TornadoVM kernels apply the deletes: position deletes and deletion vectors as bitmaps; equality deletes
    as a hash probe of the key columns, by sequence number.
  - Rows are sorted when the table has a sort order.
  - libcudf encodes new Parquet files, sized to the table's target file size.
- **Conversion:** only the equality-delete key columns are read. Each matching row becomes a position in a
  per-file deletion vector (format v3) or a file-scoped position delete (v2), and the equality-delete files are
  removed in the same commit.
- **Erasure:** keys become deletion vectors, a compaction purges the rows, and older snapshots are expired.
  - Snapshot expiry alone keeps the files the current snapshot's compaction replaced, so the CLI deletes every data
    and delete file that the table's snapshots recorded and none reads any more.
  - The CLI then reads back every live file on the CPU and checks that the replaced files are gone.
  - A file that a branch, a tag or a retained snapshot still reads is never deleted: `erase` then reports
    `verified: NO` and fails. Drop the reference and run it again.
  - Not covered: files no snapshot recorded (failed writes, or files left by an expiry whose snapshots are gone;
    use Spark's `remove_orphan_files`), older object versions in a versioned bucket, and the column minimum and
    maximum values that the compaction's manifest keeps for the replaced files.

## Table metadata plans the device work

Before any data moves, the manifests and file statistics decide:
- which files share a device batch (the same deletes and partition);
- how large each column's buffer must be (from footer statistics);
- which delete keys can match a file at all (bounds);
- when a group cannot be rewritten exactly on the device (types, lineage columns), so that it goes to the CPU
  path instead.

## Correctness

- **Bounded by the start snapshot:** a commit is validated against the snapshot the operation planned. A
  concurrent delete fails jitmaint's commit; it is never lost.
- **Scoped validation for conversion:** conversion validates only what it changes. The files it rewrites must
  still exist, and no vector may have been added to them concurrently. A newer equality delete stays for the next
  conversion.
- **Checked results:** every result in `bench/REPORT.md` was checked against Spark or Iceberg's reader, and
  `--verify` runs the same check on your table.

## Inside Spark

The engine also ships a Spark 4.2 bundle (`tornadovm/spark` in jitIceberg). Two hooks, proposed upstream as
[apache/iceberg#18897](https://github.com/apache/iceberg/pull/18897), let Spark's Iceberg integration take:
- a partition reader factory, which `spark.sql.iceberg.partition-reader-factory-provider=tornadovm` selects;
- a rewrite runner, which `spark.sql.iceberg.rewrite-runner-provider=tornadovm` selects.

`CALL system.rewrite_data_files` then runs on the GPU. A file group the device declines goes to Spark's own
bin-pack runner.
