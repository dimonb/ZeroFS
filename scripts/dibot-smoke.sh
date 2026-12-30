#!/usr/bin/env bash
# Runs the given image the way the cluster does: a server, and a FUSE client that must see
# its files again after the server restarts. Storage is a local directory instead of B2.
set -euo pipefail
image=$1
work=$(mktemp -d)
mkdir "$work/data" "$work/cache"
chmod 777 "$work/data" "$work/cache"
cat > "$work/zerofs.toml" <<'EOF'
[cache]
dir = "/cache"
disk_size_gb = 1.0
memory_size_gb = 0.25

[storage]
url = "file:///data"
encryption_password = "smoke-test"

[servers.ninep]
addresses = ["0.0.0.0:5564"]

[prometheus]
addresses = ["0.0.0.0:9091"]

[telemetry]
enabled = false
EOF

cleanup() {
  code=$?
  if [ "$code" -ne 0 ]; then
    docker logs zfs-server 2>&1 | tail -50
    docker logs zfs-client 2>&1 | tail -50
  fi
  docker rm -f zfs-client zfs-server >/dev/null 2>&1 || true
  docker network rm zfs-smoke >/dev/null 2>&1 || true
  exit "$code"
}
trap cleanup EXIT

wait_for() {
  for _ in $(seq 60); do
    if "${@:2}" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "timed out waiting for: $1" >&2
  return 1
}
metrics() { curl -fsS -m 5 http://127.0.0.1:9091/metrics; }
mounted() { docker exec zfs-client grep -q ' /mnt fuse' /proc/mounts; }
has_labels() { local out; out=$(metrics) && [[ $out == *'lsm_object_store_request_count{'*'op="put"'* ]]; }

docker network create zfs-smoke >/dev/null
docker run -d --name zfs-server --network zfs-smoke -p 127.0.0.1:9091:9091 \
  -v "$work/zerofs.toml:/etc/zerofs.toml:ro" -v "$work/data:/data" -v "$work/cache:/cache" \
  "$image" run --config /etc/zerofs.toml >/dev/null
wait_for "metrics" metrics
docker run -d --name zfs-client --network zfs-smoke --privileged --user 0 \
  "$image" mount zfs-server:5564 /mnt --access all >/dev/null
wait_for "the mount" mounted

docker exec zfs-client sh -ec '
  head -c 20000000 /dev/urandom > /tmp/file
  cp /tmp/file /mnt/file && sync /mnt/file'
wait_for "labelled engine metrics" has_labels

docker restart -t 60 zfs-server >/dev/null
wait_for "metrics after the restart" metrics
timeout 120 docker exec zfs-client cmp /tmp/file /mnt/file
echo "smoke test passed"
