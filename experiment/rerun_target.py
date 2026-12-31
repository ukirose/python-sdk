"""Two reruns into one target ID, the first purged in between, against a real daprd. Prints one JSON line."""

import json
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import timedelta

from dapr.clients import DaprClient
from dapr.conf import settings
from dapr.ext.workflow import DaprWorkflowClient, WorkflowRuntime

side, number, resources = sys.argv[1], sys.argv[2], sys.argv[3]
mode = sys.argv[4] if len(sys.argv) > 4 else 'plain'
HTTP, GRPC = 13500, 13501
lock, starts = threading.Lock(), []


def act(ctx, _):
    with lock:
        starts.append(ctx.get_inner_context().task_execution_id)
    return 'done'


def timer_then_act(ctx, _):
    yield ctx.create_timer(timedelta(seconds=1))
    return (yield ctx.call_activity(act, input=None))


answers = ['ready', 'waiting', 'ready', 'waiting', 'ready']


def check(ctx, _):
    act(ctx, None)
    return answers.pop(0)


def wait_until_ready(ctx, n):
    yield ctx.create_timer(timedelta(seconds=1))
    if (yield ctx.call_activity(check, input=None)) != 'ready':
        ctx.continue_as_new((n or 0) + 1)
        return
    return 'ready'


chosen = timer_then_act if mode == 'plain' else wait_until_ready
log = open(f'daprd-rerun-{mode}-{side}-{number}.log', 'w')
sidecar = subprocess.Popen(
    ['dapr', 'run', '--app-id', f'rerun-{mode}-{side}-{number}',
     '--resources-path', resources, '--dapr-http-port', str(HTTP), '--dapr-grpc-port', str(GRPC)],
    stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
settings.DAPR_HTTP_PORT = HTTP
status = 'no answer'
try:
    DaprClient(address=f'127.0.0.1:{GRPC}').close()
    runtime = WorkflowRuntime(host='127.0.0.1', port=str(GRPC))
    runtime.register_workflow(chosen)
    runtime.register_activity(act)
    runtime.register_activity(check)
    runtime.start()
    client = DaprWorkflowClient(host='127.0.0.1', port=str(GRPC))
    source = client.schedule_new_workflow(chosen)
    client.wait_for_workflow_completion(source, timeout_in_seconds=60)
    timer = next(e for e in client.get_workflow_history(source) if e.is_rerunnable)
    status = []
    for _ in range(2):
        client.rerun_workflow_from_event(source, timer.event_id, new_instance_id=f'target-{mode}-{side}-{number}')
        try:
            state = client.wait_for_workflow_completion(f'target-{mode}-{side}-{number}', timeout_in_seconds=40)
            status.append(state.runtime_status.name)
        except TimeoutError:
            status.append('NOT FINISHED after 40 s')
            break
        client.purge_workflow(f'target-{mode}-{side}-{number}')
    client.close()
    runtime.shutdown()
finally:
    os.killpg(sidecar.pid, signal.SIGTERM)
    try:
        sidecar.wait(20)
    except subprocess.TimeoutExpired:
        os.killpg(sidecar.pid, signal.SIGKILL)
    log.close()
print(json.dumps({'mode': mode, 'side': side, 'run': int(number), 'reruns': status, 'starts': len(starts), 'ids': len(set(starts))}), flush=True)
