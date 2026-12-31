"""One workflow with one slow activity against a real daprd. Prints one JSON line."""

import json
import os
import signal
import subprocess
import sys
import threading
import time

from dapr.clients import DaprClient
from dapr.conf import settings
from dapr.ext.workflow import DaprWorkflowClient, WorkflowRuntime

side, failed_saves, number, resources = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
mode = sys.argv[5] if len(sys.argv) > 5 else 'plain'
HTTP, GRPC = 13500, 13501
lock, starts = threading.Lock(), []


def slow(ctx, _):
    with lock:
        starts.append([round(time.time() - began, 1), ctx.get_inner_context().task_execution_id])
    time.sleep(0.1 if mode == 'fast' else 8)
    return 'done'


def one_step(ctx, _):
    return (yield ctx.call_activity(slow, input=None))


orders = set()


def create_order(ctx, order_id):
    slow(ctx, None)
    orders.add(order_id)
    return 'ok'


def charge(ctx, order_id):
    return 'paid' if order_id in orders else 'NO SUCH ORDER'


def order(ctx, _):
    order_id = str(ctx.new_guid())
    yield ctx.call_activity(create_order, input=order_id)
    return (yield ctx.call_activity(charge, input=order_id))


chosen = order if mode == 'order' else one_step


env = {**os.environ, 'DAPR_WORKFLOW_TEST_FAIL_TURN_SAVES': failed_saves}
log = open(f'daprd-{mode}-{side}-{failed_saves}-{number}.log', 'w')
sidecar = subprocess.Popen(
    ['dapr', 'run', '--app-id', f'lost-{mode}-{side}-{failed_saves}-{number}',
     '--resources-path', resources, '--dapr-http-port', str(HTTP), '--dapr-grpc-port', str(GRPC)],
    env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
settings.DAPR_HTTP_PORT = HTTP
began = time.time()
status = 'no answer'
try:
    DaprClient(address=f'127.0.0.1:{GRPC}').close()
    runtime = WorkflowRuntime(host='127.0.0.1', port=str(GRPC))
    runtime.register_workflow(chosen)
    for activity in (slow, create_order, charge):
        runtime.register_activity(activity)
    runtime.start()
    client = DaprWorkflowClient(host='127.0.0.1', port=str(GRPC))
    began = time.time()
    instance = client.schedule_new_workflow(chosen)
    state = client.wait_for_workflow_completion(instance, timeout_in_seconds=90)
    status = f'{state.runtime_status.name} {state.serialized_output}' if state else status
    time.sleep(12)  # a second delivery may still start after the workflow has ended
    client.close()
    runtime.shutdown()
except TimeoutError:
    status = 'NOT FINISHED after 90 s'
finally:
    os.killpg(sidecar.pid, signal.SIGTERM)
    try:
        sidecar.wait(20)
    except subprocess.TimeoutExpired:
        os.killpg(sidecar.pid, signal.SIGKILL)
    log.close()
injected = open(log.name).read().count('TEST INJECTION: failing the turn save')
print(json.dumps({'mode': mode, 'side': side, 'failed_saves': int(failed_saves), 'injected': injected, 'run': int(number),
                  'status': status, 'starts': len(starts), 'ids': len({i for _, i in starts}), 'detail': starts}), flush=True)
