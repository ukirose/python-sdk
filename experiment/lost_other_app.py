"""A workflow whose activity runs in another app, while the first saves of the workflow keep failing. Prints one JSON line."""

import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime

from dapr.clients import DaprClient
from dapr.conf import settings
from dapr.ext.workflow import DaprWorkflowClient, WorkflowRuntime

side, fail_seconds, number, resources = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
lock, starts = threading.Lock(), []
OTHER = f'other-{side}-{number}'


def quick(ctx, _):
    with lock:
        starts.append([round(time.time() - began, 1), ctx.get_inner_context().task_execution_id])
    time.sleep(0.1)
    return 'done'


def two_apps(ctx, _):
    return (yield ctx.call_activity(quick, input=None, app_id=OTHER))


class Sidecar:
    def __init__(self, app_id, http, grpc, saves):
        self.name, self.grpc = f'daprd-{app_id}.log', grpc
        self.log = open(self.name, 'w')
        self.process = subprocess.Popen(
            ['dapr', 'run', '--app-id', app_id, '--resources-path', resources,
             '--dapr-http-port', str(http), '--dapr-grpc-port', str(grpc)],
            env={**os.environ, 'DAPR_EXPERIMENT_FAIL_SECONDS': str(saves)},
            stdout=self.log, stderr=subprocess.STDOUT, start_new_session=True)
        settings.DAPR_HTTP_PORT = http
        DaprClient(address=f'127.0.0.1:{grpc}').close()
        self.runtime = WorkflowRuntime(host='127.0.0.1', port=str(grpc))

    def stop(self):
        self.runtime.shutdown()
        os.killpg(self.process.pid, signal.SIGTERM)
        try:
            self.process.wait(20)
        except subprocess.TimeoutExpired:
            os.killpg(self.process.pid, signal.SIGKILL)
        self.log.close()


status, began = 'no answer', time.time()
activity_side = Sidecar(OTHER, 13600, 13601, 0)
workflow_side = Sidecar(f'flow-{side}-{number}', 13500, 13501, fail_seconds)
try:
    activity_side.runtime.register_activity(quick)
    activity_side.runtime.start()
    workflow_side.runtime.register_workflow(two_apps)
    workflow_side.runtime.start()
    client = DaprWorkflowClient(host='127.0.0.1', port='13501')
    began = time.time()
    instance = client.schedule_new_workflow(two_apps)
    state = client.wait_for_workflow_completion(instance, timeout_in_seconds=150)
    status = f'{state.runtime_status.name} {state.serialized_output} after {time.time() - began:.0f} s'
except TimeoutError:
    status = 'NOT FINISHED after 150 s'
finally:
    client.close()
    workflow_side.stop()
    activity_side.stop()
lines = [x for x in open(workflow_side.name) if 'TEST INJECTION: failing the turn save' in x]
times = [datetime.fromisoformat(re.search(r'time="([^".]*)', x)[1]) for x in lines]
dropped = open(workflow_side.name).read().count('its scheduling did not become durable')
print(json.dumps({'mode': 'other-app', 'side': side, 'run': int(number), 'injected': len(lines),
                  'failing_for_s': (times[-1] - times[0]).total_seconds() if times else 0, 'results_dropped': dropped, 'status': status,
                  'starts': len(starts), 'ids': len({i for _, i in starts}), 'first_starts': starts[:4]}), flush=True)
