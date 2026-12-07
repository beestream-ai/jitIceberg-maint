# jitIceberg Maintenance: GPU table maintenance for Apache Iceberg, in one image.
#   docker build -f docker/Dockerfile -t jitmaint .          (from the repo root, with the engine submodule checked out)
#   docker run --rm --gpus all --ipc host jitmaint quickstart
# The GPU and its driver come from the host (NVIDIA driver 580 or newer, for CUDA 13).

ARG CUDA_IMAGE=nvidia/cuda:13.0.3-devel-ubuntu24.04

# ---- TornadoVM SDK (JDK 21, CUDA backend, cuDF shim) ---------------------------------------------------------
# docker/tornadovm-sdk.tar.gz when present (docker/build-tornadovm.sh builds one from source with the fixes the
# release lacks, see docs/FAQ.md), else the released SDK.
FROM ${CUDA_IMAGE} AS tornadovm
ARG TORNADOVM_VERSION=8.2.0
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates openjdk-21-jdk-headless python3 \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 TORNADOVM_HOME=/opt/tornadovm
COPY docker/tornadovm-sdk* /tmp/tornadovm/
RUN cd /opt && if [ -f /tmp/tornadovm/tornadovm-sdk.tar.gz ]; then tar -xzf /tmp/tornadovm/tornadovm-sdk.tar.gz; \
      else curl -fsSL https://github.com/beehive-lab/TornadoVM/releases/download/v${TORNADOVM_VERSION}/tornadovm-${TORNADOVM_VERSION}-jdk21-cuda-linux-amd64.tar.gz | tar -xz; fi \
    && mv /opt/$(ls /opt | grep '^tornadovm-' | head -1) /opt/tornadovm \
    && /opt/tornadovm/bin/tornado --generate-argfile \
    && mkdir -p /opt/tornadovm/var && chmod 1777 /opt/tornadovm/var

# ---- build: the CLI against the pinned engine, GPU module included ------------------------------------------
FROM tornadovm AS build
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*
ENV TORNADOVM_HOME=/opt/tornadovm
WORKDIR /src
COPY . /src
# The engine's build reads its git metadata (version, git.properties): a source archive without .git gets one
RUN cd engine && { git rev-parse --git-dir >/dev/null 2>&1 || { git init -q && git add -A >/dev/null \
      && git -c user.name=build -c user.email=build@localhost commit -qm "engine sources"; }; }
RUN ./gradlew --no-daemon -q :cli:installDist -x test \
    && ls cli/build/install/cli/lib/ | grep -q "^iceberg-tornadovm"

# ---- runtime -------------------------------------------------------------------------------------------------
FROM ${CUDA_IMAGE}
ARG CUDF_VERSION=26.8.1
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-21-jdk-headless python3 python3-pip \
        ca-certificates && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
# libcudf (CUDA 13, which TornadoVM's cuDF shim links) from NVIDIA's wheels, unpacked: no Python environment
RUN python3 -m pip download --quiet --only-binary=:all: --extra-index-url https://pypi.nvidia.com \
        -d /tmp/wheels "libcudf-cu13==${CUDF_VERSION}" \
    && mkdir -p /opt/cudf && for w in /tmp/wheels/*.whl; do python3 -m zipfile -e "$w" /opt/cudf; done \
    && rm -rf /tmp/wheels \
    && find /opt/cudf -name '*.so*' -printf '%h\n' | sort -u | paste -sd: > /opt/cudf/ld_library_path
COPY --from=tornadovm /opt/tornadovm /opt/tornadovm
COPY --from=build /src/cli/build/install/cli /opt/jitmaint
ENV TORNADOVM_HOME=/opt/tornadovm CUDA_PATH=/usr/local/cuda PATH=/opt/jitmaint/bin:$PATH
COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 666 /etc/passwd /etc/group
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["help"]
