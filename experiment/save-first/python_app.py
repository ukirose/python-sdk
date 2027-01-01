"""The Python SDK in the same trial as dotnet/Program.cs, with the same lines. Usage: python_app.py flow OTHER_APP 1 | python_app.py other"""

import os
import signal
import sys
import time
from datetime import timedelta

from dapr.ext.workflow import DaprWorkflowClient, WorkflowRuntime

address = {'host': '127.0.0.1', 'port': os.environ['DAPR_GRPC_PORT']}


def quick(ctx, _):
    print(f'START {ctx.get_inner_context().task_execution_id}', flush=True)
    time.sleep(0.1)
    return 'done'


def flow(ctx, other):
    yield ctx.create_timer(timedelta(seconds=6))
    return (yield ctx.call_activity(quick, input=None, app_id=other))


runtime = WorkflowRuntime(**address)
if sys.argv[1] == 'other':
    runtime.register_activity(quick)
    runtime.start()
    signal.sigwait({signal.SIGTERM, signal.SIGINT})
else:
    runtime.register_workflow(flow)
    runtime.start()
    client = DaprWorkflowClient(**address)
    time.sleep(3)
    began = time.time()
    instance = client.schedule_new_workflow(flow, input=sys.argv[2], instance_id='trial')
    print('SCHEDULED', flush=True)
    try:
        state = client.wait_for_workflow_completion(instance, timeout_in_seconds=int(os.environ['TRIAL_WAIT']))
        print(f'RESULT {state.runtime_status.name} after {time.time() - began:.1f} s', flush=True)
    except TimeoutError:
        print(f'RESULT UNFINISHED after {time.time() - began:.1f} s', flush=True)
runtime.shutdown()
