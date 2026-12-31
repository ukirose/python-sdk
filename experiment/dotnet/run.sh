#!/bin/bash
# run.sh SECONDS refuse|hang: from 3 seconds after the start of the workflow Redis refuses every write, or does not answer writes, for SECONDS.
seconds=$1 how=$2
cli() { docker exec dapr_redis redis-cli "$@" >/dev/null; }
export TRIAL_WAIT=$((seconds + 103))
use() { rm -f "$HOME/.dapr/bin/daprd"; cp "$1" "$HOME/.dapr/bin/daprd"; chmod 755 "$HOME/.dapr/bin/daprd"; }
cli config set min-replicas-to-write 0
use "$OTHER_DAPRD"
dapr run --app-id other --resources-path state --dapr-http-port 13600 --dapr-grpc-port 13601 -- ./out/trial other >other.log 2>&1 & other=$!
sleep 8
use "$FLOW_DAPRD"
dapr run --app-id flow --resources-path state --dapr-http-port 13500 --dapr-grpc-port 13501 -- ./out/trial flow other >flow.log 2>&1 & flow=$!
timeout 60 bash -c "until grep -q SCHEDULED flow.log; do sleep 0.2; done" || echo "never scheduled"
sleep 3; date +%T.%N > outage.txt
if [ "$how" = hang ]; then cli client pause $((seconds * 1000)) write; else cli config set min-replicas-to-write 1; fi
sleep "$seconds"; cli config set min-replicas-to-write 0; date +%T.%N >> outage.txt
timeout 130 bash -c "until grep -q RESULT flow.log; do sleep 1; done"
kill -INT $flow $other; wait
echo "$how $seconds s: $(grep -o 'RESULT.*' flow.log | head -1) | starts $(grep -c 'START ' other.log), IDs $(grep -o 'START .*' other.log | sort -u | wc -l), dropped $(grep -c 'its scheduling did not become durable' flow.log)" | tee result.txt
