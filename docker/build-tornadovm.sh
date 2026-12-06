#!/usr/bin/env bash
# Builds docker/tornadovm-sdk.tar.gz: TornadoVM from source at a pinned commit of beehive-lab/TornadoVM develop
# (which has #1374, the fix for a JVM crash when a plan is freed while it runs on another thread) with
# docker/tornadovm-1389.patch applied (beehive-lab/TornadoVM#1391, a plan stays runnable after a device
# out-of-memory: open upstream). The 8.2.0 release has neither; the image uses this SDK when the file exists.
# Needs Docker and an NVIDIA GPU host only for running; the build itself runs in the CUDA devel image.
#   docker/build-tornadovm.sh [commit]
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REF="${1:-c3057d00d547caae8140246189aee87d3a8b92fd}"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
git clone -q https://github.com/beehive-lab/TornadoVM.git "$WORK/tornadovm-src"
git -C "$WORK/tornadovm-src" checkout -q "$REF"
git -C "$WORK/tornadovm-src" apply "$HERE/tornadovm-1389.patch"
docker run --rm -v "$WORK:/work" -w /work nvidia/cuda:13.0.3-devel-ubuntu24.04 bash -euc '
  apt-get update -qq && apt-get install -y -qq --no-install-recommends openjdk-21-jdk git make maven python3 python3-pip \
      libcudnn9-dev-cuda-13 >/dev/null
  python3 -m pip install --break-system-packages --quiet cmake requests tqdm urllib3 wget packaging
  python3 -m pip download --quiet --only-binary=:all: --extra-index-url https://pypi.nvidia.com -d /tmp/w libcudf-cu13==26.8.1
  mkdir -p /opt/cudf && for w in /tmp/w/*.whl; do python3 -m zipfile -e "$w" /opt/cudf; done
  export CUDF_HOME=/opt/cudf/libcudf RMM_HOME=/opt/cudf/librmm JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
  cd /work/tornadovm-src && git config --global --add safe.directory /work/tornadovm-src
  make BACKEND=cuda > /work/build.log 2>&1 || { tail -40 /work/build.log; exit 1; }
  sdk=$(ls -d dist/*/tornadovm-* | head -1)
  test -f "$sdk/lib/libtornado-cudf.so"
  tar -czf /work/tornadovm-sdk.tar.gz -C "$(dirname "$sdk")" "$(basename "$sdk")"'
cp "$WORK/tornadovm-sdk.tar.gz" "$HERE/tornadovm-sdk.tar.gz"
echo "docker/tornadovm-sdk.tar.gz: TornadoVM $REF + #1391"
