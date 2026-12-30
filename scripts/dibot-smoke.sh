#!/usr/bin/env bash
# Runs the given image the way the cluster does: a server, and a FUSE client that must see
# its files again after the server restarts. Storage is SeaweedFS instead of B2, with Redis for
# the conditional writes as in the cluster.
set -euo pipefail
image=$1
redis=ecr-public.aws.com/docker/library/redis:8.6.4-alpine
seaweedfs=chrislusf/seaweedfs:4.47
work=$(mktemp -d)
mkdir "$work/cache"
chmod 777 "$work/cache"
cat > "$work/zerofs.toml" <<'EOF'
[cache]
dir = "/cache"
disk_size_gb = 1.0
memory_size_gb = 0.25

[storage]
url = "s3://smoke/pilot"
encryption_password = "smoke-test"

[aws]
access_key_id = "smoke"
secret_access_key = "smoke"
region = "us-east-1"
endpoint = "http://zfs-s3:9000"
allow_http = "true"
conditional_put = "redis://zfs-redis:6379"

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
  docker rm -f zfs-client zfs-server zfs-redis zfs-s3 >/dev/null 2>&1 || true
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
bucket_ready() {
  docker exec zfs-s3 curl -fsSI -m 2 --aws-sigv4 aws:amz:us-east-1:s3 --user smoke:smoke     http://127.0.0.1:9000/smoke
}
metrics() { curl -fsS -m 5 http://127.0.0.1:9091/metrics; }
mounted() { docker exec zfs-client grep -q ' /mnt fuse' /proc/mounts; }
has_labels() { local out; out=$(metrics) && [[ $out == *'lsm_object_store_request_count{'*'op="put"'* ]]; }

docker network create zfs-smoke >/dev/null
docker run -d --name zfs-redis --network zfs-smoke "$redis" >/dev/null
docker run -d --name zfs-s3 --network zfs-smoke   -e AWS_ACCESS_KEY_ID=smoke -e AWS_SECRET_ACCESS_KEY=smoke   "$seaweedfs" mini -dir=/data -ip=127.0.0.1 -ip.bind=0.0.0.0 -s3.port=9000   -admin.ui=false -webdav=false -s3.port.iceberg=0 -s3.port.lance=0   -master.volumeSizeLimitMB=128 -bucket=smoke >/dev/null
wait_for "the bucket" bucket_ready
docker run -d --name zfs-server --network zfs-smoke -p 127.0.0.1:9091:9091 \
  -v "$work/zerofs.toml:/etc/zerofs.toml:ro" -v "$work/cache:/cache" \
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
