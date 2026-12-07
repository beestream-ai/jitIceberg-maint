# GPU validation of the jitmaint CLI

**Run:** 2026-12-07 on AWS `g6e.4xlarge` (NVIDIA L40S, 16 vCPUs), eu-north-1.
**Build:** the image built from this repository by `docker/Dockerfile`: the engine at jitIceberg
`maint/engine-fixes` (159965b58), TornadoVM 8.2.0 (release), libcudf 26.08.
**Procedure:** each step runs the image as a user would, `docker run --gpus all ... jitmaint <command>`, on the
quickstart's generated warehouse (8 files of 2M synthetic rows each).

| Step | Exit | Time | What it checked |
|---|---|---|---|
| image build | 0 | 399 s | engine compiled with its GPU module; CLI linked against it |
| `qualify` | 0 | 1 s | `engine  GPU (TornadoVM + cuDF)` |
| `quickstart` | 0 | 66 s | generate 16M rows; convert, compact x3 and erase, each with `--verify`; ends `quickstart done: /qs/wh/none has 15,990,000 rows` |
| `erase` (in quickstart, 10,000 keys) | 0 | 1.1 s | `erased_rows_read 0`, `erased_rows_stored 0`, `delete_files_left 0`, `verified yes` |
| `compact pos01 --verify` | 0 | 2.0 s | 8 data + 8 delete files -> 2 files, 15,839,847 rows, rows and checksum unchanged |
| `convert eq10m --verify` | 0 | 2.8 s | 1 equality-delete file (10M keys) -> 8 deletion vectors, 7,436,654 rows deleted, answers unchanged |
| `compact eq10m --verify` | 0 | 1.8 s | 8 files -> 2, 8,563,346 rows, answers unchanged |
| `stats none --columns id,k` | 0 | 1.7 s | NDV id 15,840,019 (a Theta sketch, 15,990,000 actual), k 1,000 |
| `estimate` | 0 | 1 s | a table profile and an estimate from metadata alone |

The run showed that `estimate` omitted the GPU's fixed start-up cost: it predicted about 0.0 s for the conversion
and about 1 s for the compaction, against 2.8 s and 2.0 s measured. The estimate now adds a measured 1.5 s per GPU
command (`Estimate.GPU_START_SECONDS`).

The CLI's CPU paths run in CI on every change (`cli` tests). The GPU path is validated with this procedure on AWS
before each release.
