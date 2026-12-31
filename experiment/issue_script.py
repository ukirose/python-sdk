import time

import dapr.ext.workflow as wf

wfr = wf.WorkflowRuntime()


@wfr.activity
def slow(ctx, _):
    print('started with', ctx.get_inner_context().task_execution_id, flush=True)
    time.sleep(8)


@wfr.workflow
def one_step(ctx, _):
    yield ctx.call_activity(slow)


wfr.start()
client = wf.DaprWorkflowClient()
instance_id = client.schedule_new_workflow(one_step)
client.wait_for_workflow_completion(instance_id, timeout_in_seconds=60)
wfr.shutdown()
