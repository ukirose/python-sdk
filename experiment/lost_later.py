"""A lost save in a later turn: daprd restarts with the failure switch while the workflow waits for a timer. Prints one JSON line."""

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

side, number, resources = sys.argv[1], sys.argv[2], sys.argv[3]
mode = sys.argv[4]  # later or fastlater
HTTP, GRPC = 13500, 13501
lock, starts, quicks = threading.Lock(), [], []
settings.DAPR_HTTP_PORT = HTTP


def quick(ctx, _):
    quicks.append(time.time())
    return 'quick'


def slow(ctx, _):
    with lock:
        starts.append([time.time(), ctx.get_inner_context().task_execution_id])
    time.sleep(0.1 if mode == 'fastlater' else 8)
    return 'done'


def later(ctx, _):
    yield ctx.call_activity(quick, input=None)
    yield ctx.create_timer(timedelta(seconds=25))
    return (yield ctx.call_activity(slow, input=None))


def fresh(f):
    """A function can be registered only once in a process."""
    return types.FunctionType(f.__code__, globals(), f.__name__)


class Sidecar:
    def __init__(self, failed_saves):
        self.log = open(f'daprd-later-{side}-{number}-{failed_saves}.log', 'w')
        self.process = subprocess.Popen(
            ['dapr', 'run', '--app-id', f'later-{side}-{number}', '--resources-path', resources,
             '--dapr-http-port', str(HTTP), '--dapr-grpc-port', str(GRPC)],
            env={**os.environ, 'DAPR_WORKFLOW_TEST_FAIL_TURN_SAVES': str(failed_saves)},
            stdout=self.log, stderr=subprocess.STDOUT, start_new_session=True)
        DaprClient(address=f'127.0.0.1:{GRPC}').close()
        self.runtime = WorkflowRuntime(host='127.0.0.1', port=str(GRPC))
        self.runtime.register_workflow(fresh(later))
        self.runtime.register_activity(fresh(quick))
        self.runtime.register_activity(fresh(slow))
        self.runtime.start()
        self.client = DaprWorkflowClient(host='127.0.0.1', port=str(GRPC))

    def stop(self):
        self.client.close()
        self.runtime.shutdown()
        os.killpg(self.process.pid, signal.SIGTERM)
        try:
            self.process.wait(20)
        except subprocess.TimeoutExpired:
            os.killpg(self.process.pid, signal.SIGKILL)
            self.process.wait(20)
        self.log.close()
        return open(self.log.name).read().count('TEST INJECTION: failing the turn save')


status, injected = 'no answer', []
sidecar = Sidecar(0)
try:
    instance = sidecar.client.schedule_new_workflow(later)
    deadline = time.time() + 30
    while not quicks and time.time() < deadline:
        time.sleep(0.2)
    time.sleep(4)  # the turn after the quick activity is saved, the timer is waiting
finally:
    injected.append(sidecar.stop())
restarted = time.time()
sidecar = Sidecar(1)
try:
    state = sidecar.client.wait_for_workflow_completion(instance, timeout_in_seconds=110)
    status = f'{state.runtime_status.name} {state.serialized_output}' if state else status
    time.sleep(12)  # a second delivery may still start after the workflow has ended
except TimeoutError:
    status = 'NOT FINISHED after 110 s'
finally:
    injected.append(sidecar.stop())
print(json.dumps({'mode': mode, 'side': side, 'run': int(number), 'injected': injected, 'status': status,
                  'quick': len(quicks), 'starts': len(starts), 'ids': len({i for _, i in starts}),
                  'later_turn': all(t > restarted for t, _ in starts), 'detail': [[round(t - restarted, 1), i] for t, i in starts]}), flush=True)
