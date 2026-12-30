# jitIceberg Maintenance: GPU table maintenance for Apache Iceberg

**Compact, convert and erase Iceberg tables on one NVIDIA GPU, 3-10x faster and 2-3x cheaper than Spark on a
CPU instance of similar price, with every answer checked against Iceberg's own reader.**

> **Status (December 2026): prototype.**
> - The results below come from the engine's AWS evaluation ([bench/REPORT.md](bench/REPORT.md)).
> - The `jitmaint` CLI's CPU paths are tested in CI. Its GPU paths are validated end to end on an AWS L40S
>   with TornadoVM 8.2.0: every command runs and verifies ([bench/VALIDATION.md](bench/VALIDATION.md)).
> - The image `ghcr.io/beestream-ai/jiticeberg-maint` is not published yet: build it with `docker build`
>   (see [Build from source](#build-from-source)).
> - Known limitation: on change-data-capture tables (Flink CDC, many equality-delete files) the GPU rewrite is
>   correct but writes about one output file per input file; Spark's rewriter packs them into a few. Run a
>   bin-pack pass afterwards if the file count matters. `--verify` checks every compaction either way.

Merge-on-read keeps Iceberg writes cheap by writing small delete files instead of rewriting data, and moves the
cost to maintenance: compaction to fold the deletes back in, conversion of change-data-capture equality deletes
into deletion vectors, and physical purges for GDPR erasure. jitmaint runs that maintenance on a GPU. Iceberg still
plans, validates and commits every operation; the GPU only does the per-row work (decode, apply deletes, sort,
encode), through [TornadoVM](https://github.com/beehive-lab/TornadoVM) and NVIDIA's libcudf.

```
$ docker run --rm --gpus all --ipc host -v /data:/data ghcr.io/beestream-ai/jiticeberg-maint \
    compact --table-path /data/wh/db/events --verify
  seconds               4.81
  data_files_removed    64
  delete_files_removed  64
  data_files_added      13
  rows                  95000729
  device                gpu
  verified              yes (rows and checksum unchanged)
```

## Results (AWS, December 2026)

One `g6e.4xlarge` (NVIDIA L40S, 16 vCPUs, $3.19/h) against Spark 3.5 on the same instance and on an
`m8id.8xlarge` (Intel Xeon 6, 32 vCPUs, $2.22/h), eu-north-1 on-demand prices. TPC-DS SF100 `store_sales`
(282M live rows), deleted three ways; every result equal to Spark's. Method and every run: [bench/REPORT.md](bench/REPORT.md).

**AWS instances used** (eu-north-1, on-demand prices of December 2026):

| Role | Instance | Hardware | $/h |
|---|---|---|---|
| GPU: jitmaint, and Spark on the same host | `g6e.4xlarge` | 1x NVIDIA L40S 48 GB, 16 vCPUs, 128 GB, NVMe | 3.187 |
| CPU at similar price: Spark | `m8id.8xlarge` | Intel Xeon 6, 32 vCPUs, 128 GB, NVMe | 2.218 |
| CDC tables (CH-benCHmark) | `g5.8xlarge`, held to 16 vCPUs | 1x NVIDIA A10G 24 GB | priced as `g5.4xlarge`, 1.722 |

**Reproduce it** with one command per instance (TPC-DS SF100 generated, loaded, deleted three ways, maintained by
jitmaint and by Spark, every run checked): [bench/README.md](bench/README.md).

| Maintenance on TPC-DS SF100 `store_sales` | jitmaint (L40S) | Spark, same instance | Spark, Xeon 6 at similar price |
|---|---|---|---|
| Sorted compaction (position deletes / DVs / equality deletes) | 26-28 s | 170-181 s | 77-83 s |
| Equality deletes to deletion vectors | 0.41-0.48 s | 156 s (Spark rewrites the data) | 77 s (rewrite) |
| Cost of one sorted compaction | 2.4 US cents | - | 5.1 US cents |

- Against Spark on the similarly priced CPU instance, maintenance is **3.0-3.8x faster and 2.1-2.7x cheaper**.
- LST-Bench (WP3): background compaction takes 10-13 s instead of 81-82 s, without slowing the queries it runs
  beside.
- A GDPR erasure (delete, purge, expire) leaves no erased row in the table's live files, checked by reading every one.
- Conversion commits under a concurrent CDC writer (600 of 600 attempts) and loses no delete.
- CDC tables (CH-benCHmark from a Flink CDC pipeline, all four tables): GPU compaction is 3.4-12x faster than Spark on
  the same A10G instance, with rows and checksums unchanged (see the limitation above on output file counts).

**Where jitmaint does not help:** plain analytical reads. For queries over tables without many deletes, NVIDIA's
RAPIDS Accelerator for Spark is the faster GPU engine, and a CPU instance of similar price is cheaper than a GPU
for plain TPC-DS. jitmaint is for maintenance and delete-heavy tables.

## Quickstart (5 minutes, any CUDA 13 GPU: L4, A10G, L40S, RTX)

```bash
docker run --rm --gpus all --ipc host ghcr.io/beestream-ai/jiticeberg-maint quickstart
```

It writes a 16M-row demo warehouse (synthetic rows; tables with position deletes, deletion vectors and equality
deletes) under `/tmp/jitmaint-quickstart`, then converts, compacts and erases, verifying each step. Expected end:

```
quickstart done: ... has 15,990,000 rows
```

Your own tables:

```bash
jitmaint qualify  --table-path /data/wh/db/events                         # GPU usable? table supported?
jitmaint estimate --catalog glue --warehouse s3://bucket/wh --table db.events   # time and $ vs Spark on CPU
jitmaint compact  --catalog glue --warehouse s3://bucket/wh --table db.events --verify
jitmaint convert  --catalog rest --uri https://catalog.example.com --table db.cdc_orders
jitmaint erase    --table-path /data/wh/db/customers --column customer_id --keys to-erase.txt
```

Run `jitmaint help` for every command and option. Deploying on AWS (IAM, Glue, scheduling, cost):
[docs/DEPLOY-AWS.md](docs/DEPLOY-AWS.md). Maintaining IBM watsonx.data tables through its Iceberg REST catalog:
[docs/DEPLOY-WATSONX.md](docs/DEPLOY-WATSONX.md).

## Commands

| Command | What it does | Commits |
|---|---|---|
| `qualify` | checks the GPU, driver and libcudf, and whether the table is supported | none |
| `estimate` | from the table's metadata only: GPU time and $ vs Spark on a CPU instance (measured rates) | none |
| `compact [--sorted]` | rewrites the data files with every delete applied; bin-pack, or in the table's sort order | one |
| `convert` | equality deletes to deletion vectors (v3) or position deletes (v2); no data file rewritten | one |
| `delete-keys` | deletes the rows whose column holds a key from a file, as deletion vectors | one |
| `erase` | GDPR erasure: delete-keys, compact, expire older snapshots and delete the replaced files, then verify no erased row is read or stored and those files are gone | three |
| `stats` | distinct-value sketches (Theta) of columns, written as Puffin statistics | one |

Every commit is validated against the snapshot it planned: a concurrent commit that conflicts fails jitmaint's commit,
never the other way round. `--verify` reads the table back on the CPU with Iceberg's own reader.

## Supported, and what falls back

| | GPU | Otherwise |
|---|---|---|
| Format versions 2 and 3; position deletes, deletion vectors, equality deletes | yes | |
| Column types int, bigint, float, double, date, timestamp, string, decimal up to 18 digits | yes | other types: `compact` refuses the table; use Spark's `rewrite_data_files` |
| Partitioned tables, one partition spec | yes | an evolved spec: Spark's `rewrite_data_files` |
| Sorted tables | `compact --sorted` | |
| Tables larger than GPU memory | yes, streamed batch by batch | |
| Conversion without a GPU | the CPU twin (same algorithm, all cores) | |
| Files written before parquet-java 1.14 (no size statistics) | yes, sized from chunk sizes | a group still too large falls back to Spark's runner in the Spark path |

## Inside Spark

jitmaint's engine also plugs into Spark 4.2 through two small Iceberg hooks (proposed upstream as
[apache/iceberg#18897](https://github.com/apache/iceberg/pull/18897)): with the engine's `spark-submit-gpu`
bundle, `CALL system.rewrite_data_files(...)` runs on the GPU with no SQL change. See
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) and [docs/ALIGNMENT.md](docs/ALIGNMENT.md).

## Build from source

```bash
git clone --recurse-submodules https://github.com/beestream-ai/jitIceberg-maint && cd jitIceberg-maint
docker build -f docker/Dockerfile -t jitmaint .            # CLI + engine + TornadoVM + libcudf
# or, without Docker: TornadoVM SDK in $TORNADOVM_HOME, JDK 21, libcudf on LD_LIBRARY_PATH
./gradlew :cli:installDist && cli/build/install/cli/bin/jitmaint qualify
```

Without `TORNADOVM_HOME` the build skips the GPU module: `qualify`, `estimate` and the tests still run (that is
what CI does). The image uses TornadoVM 8.2.0 unless `docker/tornadovm-sdk.tar.gz` exists;
`docker/build-tornadovm.sh` builds one with two upstream fixes 8.2.0 lacks (see [docs/FAQ.md](docs/FAQ.md)).

## License

Apache License 2.0. jitmaint is built on Apache Iceberg (through [beestream-ai/jitIceberg](https://github.com/beestream-ai/jitIceberg)),
TornadoVM and NVIDIA libcudf; see [NOTICE](NOTICE).
