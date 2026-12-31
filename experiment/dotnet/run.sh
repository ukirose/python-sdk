#!/bin/bash
# run.sh NUMBER: one trial. Redis refuses every write for 45 seconds, from 3 seconds after the start of the workflow.
n=$1 redis="docker exec dapr_redis redis-cli config set min-replicas-to-write"
$redis 0 >/dev/null
dapr run --app-id "other-$n" --resources-path state --dapr-http-port 13600 --dapr-grpc-port 13601 -- ./out/trial other >"other-$n.log" 2>&1 & other=$!
sleep 8
dapr run --app-id "flow-$n" --resources-path state --dapr-http-port 13500 --dapr-grpc-port 13501 -- ./out/trial flow "other-$n" >"flow-$n.log" 2>&1 & flow=$!
timeout 60 bash -c "until grep -q SCHEDULED flow-$n.log; do sleep 0.2; done" || echo "never scheduled"
sleep 3; $redis 1 >/dev/null; sleep 45; $redis 0 >/dev/null
timeout 150 bash -c "until grep -q 'RESULT' flow-$n.log; do sleep 1; done"
kill -INT $flow $other; wait
echo "trial $n: $(grep -o 'RESULT.*' "flow-$n.log" | head -1) | starts $(grep -c 'START ' "other-$n.log"), IDs $(grep -o 'START .*' "other-$n.log" | sort -u | wc -l), dropped $(grep -c 'its scheduling did not become durable' "flow-$n.log")" | tee -a result.txt
