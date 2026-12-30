import sys
d,variant=sys.argv[1:]
p=f'{d}/dapr/ext/workflow/_durabletask/worker.py'
s=open(p).read()
def r(a,b):
    global s
    assert s.count(a)==1,(s.count(a),a); s=s.replace(a,b)
r("        self._app_id = None\n        self._completion_status","        self._app_id = None\n        self._execution_id = ''\n        self._is_rerun = False\n        self._completion_status")
r("        task_execution_id = str(self.new_guid())\n\n        self.call_activity_function_helper(\n            id,\n            activity,",
"""        name = activity if isinstance(activity, str) else task.get_name(activity)
        task_execution_id = self._new_task_execution_id(id, name)

        self.call_activity_function_helper(
            id,
            name,""")
r("    def call_sub_orchestrator(\n","""    def _new_task_execution_id(self, id: int, name: str) -> str:
        guid = self.new_guid()
        if %s:
            return str(guid)
        if not self._execution_id:
            return str(uuid.uuid4())
        i, e = self._instance_id, self._execution_id
        return str(uuid.uuid5(uuid.uuid5(uuid.NAMESPACE_OID, 'dapr.durabletask.task-execution-id'),
            f'{len(i.encode())}:{i}/{len(e.encode())}:{e}/{id}/{name}'))

    def call_sub_orchestrator(
""" % ('self._is_rerun' if variant=='B2' else 'False'))
r("            elif event.HasField('executionStarted'):\n","            elif event.HasField('executionStarted'):\n                ctx._execution_id = event.executionStarted.workflowInstance.executionId.value\n")
if variant=='B2':
    r("        # CONSIDER: change to a switch","""        kind = event.WhichOneof('eventType')
        if kind in ('taskScheduled', 'timerCreated', 'childWorkflowInstanceCreated') and getattr(
            event, kind
        ).HasField('rerunParentInstanceInfo'):
            ctx._is_rerun = True

        # CONSIDER: change to a switch""")
open(p,'w').write(s)
