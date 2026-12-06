# Upstream status

What jitmaint depends on and what each dependency's upstream state is (December 2026).

| Piece | Where | Upstream |
|---|---|---|
| Engine (GPU module, CPU twin) | [beestream-ai/jitIceberg](https://github.com/beestream-ai/jitIceberg) `tornadovm/` | proposed to Apache Iceberg as [#18898](https://github.com/apache/iceberg/pull/18898) |
| Spark hooks (reader factory, rewrite runner) | jitIceberg `spark/v4.2` | [apache/iceberg#18897](https://github.com/apache/iceberg/pull/18897), under review |
| TornadoVM (Java to CUDA, cuDF shim) | [beehive-lab/TornadoVM](https://github.com/beehive-lab/TornadoVM) | 8.2.0 released; [#1374](https://github.com/beehive-lab/TornadoVM/pull/1374) merged after it; [#1391](https://github.com/beehive-lab/TornadoVM/pull/1391) open |
| libcudf | NVIDIA RAPIDS, 26.08 (CUDA 13) | released |

The `jitmaint` CLI needs neither Iceberg hook: it calls the engine directly. Only the Spark path needs the jitIceberg
build of Iceberg's Spark module, until #18897 is merged.
