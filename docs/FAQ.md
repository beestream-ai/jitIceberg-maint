# FAQ

**Does jitmaint change my tables or how other engines read them?**
No. jitmaint writes standard Parquet data files, deletion vectors and position deletes through Iceberg's API.
Spark, Trino, Flink and DuckDB read the result as they read any Iceberg table.

**What if a commit conflicts with another writer?**
jitmaint's commit is validated against the snapshot it planned. On a conflict, jitmaint's commit fails and the table is
left as it was; just run the command again. A delete committed by someone else is never lost.

**What happens without a GPU?**
- `qualify` and `estimate` run anywhere.
- `convert` runs on the CPU twin (the same algorithm on all cores).
- `compact`, `delete-keys`, `erase` and `stats` need a GPU. Without one, use Spark's `rewrite_data_files`.

**Which TornadoVM does the image use?**
TornadoVM 8.2.0, unless you build the image with `docker/tornadovm-sdk.tar.gz`. `docker/build-tornadovm.sh`
builds that SDK from a pinned TornadoVM commit with two fixes 8.2.0 lacks:
- [#1374](https://github.com/beehive-lab/TornadoVM/pull/1374) (merged): a crash when a plan is freed while it
  runs on another thread;
- [#1391](https://github.com/beehive-lab/TornadoVM/pull/1391) (open): a plan stays usable after the GPU runs out
  of memory.

With 8.2.0, a compaction that exhausts GPU memory can end the process instead of retrying in smaller batches. The
measured results used the source build.

**Is it faster for queries too?**
- For tables with many deletes, sometimes.
- For plain analytical reads, NVIDIA's RAPIDS Accelerator for Spark is faster, and a similarly priced CPU instance
  is cheaper.

jitmaint's case is maintenance. See [BENEFITS.md](BENEFITS.md#when-jitmaint-does-not-pay).

**Multi-GPU or a cluster?**
- One jitmaint process uses one GPU. Run one process per table or per partition range.
- The engine's Spark path runs compaction on executors' GPUs, checked on a two-executor local cluster; multi-node
  runs are not yet measured.
