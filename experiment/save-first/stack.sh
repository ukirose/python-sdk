#!/bin/bash
# stack.sh start FOLDER redis|postgres : an empty store, placement and scheduler. stack.sh stop FOLDER ends the three.
# The ports are below the range from which Linux takes ports for outgoing connections, so nobody else can hold them.
set -eu
folder=$2 bin=${BIN:?the folder with daprd, placement and scheduler}
if [ "$1" = stop ]; then
  while read -r pid; do kill "$pid" 2>/dev/null || true; done < "$folder/stack.pids"
  docker rm -f dapr_store >/dev/null
  exit
fi
mkdir -p "$folder"
docker rm -f dapr_store >/dev/null 2>&1 || true
case $3 in
redis) docker run -d --name dapr_store -p 127.0.0.1:6379:6379 redis:6 >/dev/null
       ready=(docker exec dapr_store redis-cli ping) ;;
# The commit stays as PostgreSQL ships it (fsync and synchronous_commit on). The one setting only makes it measure its syncs.
postgres) docker run -d --name dapr_store -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD=example -e POSTGRES_DB=dapr postgres:16 \
            -c track_wal_io_timing=on >/dev/null
          ready=(docker exec dapr_store psql -h 127.0.0.1 -U postgres -d dapr -c 'select 1') ;;
esac
"$bin/placement" --port=15005 --healthz-port=15015 --metrics-port=15025 --listen-address=127.0.0.1 \
  --id=bench --initial-cluster=bench=127.0.0.1:15035 >"$folder/placement.log" 2>&1 &
echo $! > "$folder/stack.pids"
"$bin/scheduler" --port=15006 --healthz-port=15016 --metrics-port=15026 --listen-address=127.0.0.1 \
  --etcd-client-port=15036 --id=bench --etcd-initial-cluster=bench=http://127.0.0.1:15046 \
  --etcd-data-dir="$folder/etcd" --identity-directory-write="$folder/tls" >"$folder/scheduler.log" 2>&1 &
echo $! >> "$folder/stack.pids"
for _ in $(seq 120); do
  if "${ready[@]}" >/dev/null 2>&1 &&
    curl -fs -o /dev/null http://127.0.0.1:15015/healthz && curl -fs -o /dev/null http://127.0.0.1:15016/healthz; then exit; fi
  sleep 0.5
done
echo "the stack did not become ready" >&2
tail -5 "$folder"/*.log >&2
exit 1
