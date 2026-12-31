#!/bin/bash
# restart.sh SIGNAL ACTIVITIES: the first activity stops the daprd of the workflow with SIGNAL. It is started again 35 seconds later. Redis works all the time.
signal=$1 activities=$2
export TRIAL_WAIT=340 STOP_SIGNAL=$signal
daprd() { "$HOME/.dapr/bin/daprd" --app-id flow --resources-path state --dapr-http-port 13500 --dapr-grpc-port 13501 --placement-host-address localhost:50005 --scheduler-host-address localhost:50006 >>flow.log 2>&1 & pid=$!; }
daprd; echo -n $pid > flow.pid
dapr run --app-id other --resources-path state --dapr-http-port 13600 --dapr-grpc-port 13601 -- ./out/trial other >other.log 2>&1 & other=$!
sleep 8
DAPR_HTTP_PORT=13500 DAPR_GRPC_PORT=13501 ./out/trial flow "other|$activities" >app.log 2>&1 & app=$!
timeout 60 bash -c "until grep -q STOPPED other.log; do sleep 0.05; done" || echo "never stopped"
wait $pid; echo "daprd ended with $?"
rows=$(docker exec dapr_redis redis-cli --scan --pattern '*history*' | wc -l)
sleep 35; daprd
timeout 330 bash -c "until grep -q RESULT app.log; do sleep 1; done"
kill -0 $app 2>/dev/null || grep -q RESULT app.log || echo "the client ended without a result"
kill -INT $app $other $pid; wait
echo "signal $signal, $activities activities: $(grep -o 'RESULT.*' app.log | head -1) | history rows at the stop $rows | starts $(grep -c 'START ' other.log), activities $(grep -o 'START .*' other.log | sort -u | wc -l), dropped $(grep -c 'its scheduling did not become durable' flow.log)" | tee result.txt
