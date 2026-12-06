#!/usr/bin/env bash
# The container's environment for floe: libcudf and TornadoVM's native libraries on the library path, a passwd
# entry for the host user (Hadoop needs a name for the uid), then floe with the given command.
set -e
if ! getent passwd "$(id -u)" >/dev/null; then
  echo "floe:x:$(id -u):$(id -g):floe:${HOME:-/work}:/bin/bash" >> /etc/passwd
  getent group "$(id -g)" >/dev/null || echo "floe:x:$(id -g):" >> /etc/group
fi
export LD_LIBRARY_PATH="$(cat /opt/cudf/ld_library_path):$TORNADOVM_HOME/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
case "${1:-}" in
  bash|sh) exec "$@" ;;
  *) exec floe "$@" ;;
esac
