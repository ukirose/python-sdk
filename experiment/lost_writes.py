"""The state store refuses every write for a while. The activity runs in the same or in another app. Prints one JSON line."""

import json
import os
import signal
import subprocess
import sys
import threading
import time
import types
from datetime import timedelta

from dapr.clients import DaprClient
from dapr.conf import settings
from dapr.ext.workflow import DaprWorkflowClient, WorkflowRuntime

side, mode, refuse_seconds, number, resources = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5]
lock, starts = threading.Lock(), []
OTHER = f'other-{side}-{mode}-{number}'


def redis(*command):
    return subprocess.run(['docker', 'exec', 'dapr_redis', 'redis-cli', *command], capture_output=True, text=True).stdout.strip()


def quick(ctx, _):
    with lock:
        starts.append([round(time.time() - began, 1), ctx.get_inner_context().task_execution_id])
    time.sleep(0.1)
    return 'done'


def flow(ctx, _):
    yield ctx.create_timer(timedelta(seconds=6))
    return (yield ctx.call_activity(quick, input=None, app_id=OTHER if mode == 'other' else None))


class Sidecar:
    def __init__(self, app_id, http, grpc):
        self.name = f'daprd-{app_id}.log'
        self.log = open(self.name, 'w')
        self.process = subprocess.Popen(
            ['dapr', 'run', '--app-id', app_id, '--resources-path', resources, '--dapr-http-port', str(http), '--dapr-grpc-port', str(grpc)],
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


redis('config', 'set', 'min-replicas-to-write', '0')
status, began, refused = 'no answer', time.time(), ''
other = Sidecar(OTHER, 13600, 13601)
own = Sidecar(f'flow-{side}-{mode}-{number}', 13500, 13501)
client = DaprWorkflowClient(host='127.0.0.1', port='13501')
try:
    other.runtime.register_activity(quick)
    other.runtime.start()
    own.runtime.register_workflow(flow)
    if mode == 'same':
        # A function can be registered only once in a process.
        own.runtime.register_activity(types.FunctionType(quick.__code__, globals(), 'quick'))
    own.runtime.start()
    began = time.time()
    instance = client.schedule_new_workflow(flow)
    time.sleep(3)
    redis('config', 'set', 'min-replicas-to-write', '1')
    refused = redis('set', 'probe', '1')
    time.sleep(refuse_seconds)
    redis('config', 'set', 'min-replicas-to-write', '0')
    state = client.wait_for_workflow_completion(instance, timeout_in_seconds=int(os.environ.get('WAIT', '100')))
    status = f'{state.runtime_status.name} {state.serialized_output} after {time.time() - began:.0f} s'
except TimeoutError:
    status = f'NOT FINISHED after {time.time() - began:.0f} s'
finally:
    redis('config', 'set', 'min-replicas-to-write', '0')
    client.close()
    own.stop()
    other.stop()
log = open(own.name).read()
print(json.dumps({'mode': mode, 'side': side, 'run': int(number), 'redis_said': refused[:40], 'refused_writes': log.count('NOREPLICAS'),
                  'results_dropped': log.count('its scheduling did not become durable'), 'status': status,
                  'starts': len(starts), 'ids': len({i for _, i in starts}), 'first_starts': starts[:3]}), flush=True)
