"""Variant for the comparison: the ID comes from the last saved event and the input, reruns are no special case.
Usage: last_saved.py CHECKOUT_OF_d6cecc1"""
import sys
p = f'{sys.argv[1]}/dapr/ext/workflow/_durabletask/worker.py'
s = open(p).read()
def r(a, b):
    global s
    assert s.count(a) == 1, (s.count(a), a)
    s = s.replace(a, b)
r("                self._instance_id, self._execution_id, id, name\n",
  "                self._instance_id, self._execution_id, id, f'{name}/{\"\" if input is None else shared.to_json(input)}'\n")
r("        ctx._execution_id = _get_execution_id([*old_events, *new_events])\n",
  "        ctx._execution_id = _get_execution_id([*old_events, *new_events])\n"
  "        if ctx._execution_id and old_events:\n"
  "            ctx._execution_id += f'/{old_events[-1].timestamp.ToNanoseconds()}'\n")
r("""        elif event_type in ('taskScheduled', 'timerCreated', 'childWorkflowInstanceCreated'):
            if getattr(event, event_type).HasField('rerunParentInstanceInfo'):
                return ''
""", "")
open(p, 'w').write(s)
