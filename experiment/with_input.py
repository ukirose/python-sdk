"""Variant for the comparison: the encoded input is a part of the ID. Usage: with_input.py CHECKOUT"""
import sys
p = f'{sys.argv[1]}/dapr/ext/workflow/_durabletask/worker.py'
s = open(p).read()
old = "                self._instance_id, self._execution_id, id, name\n"
assert s.count(old) == 1
s = s.replace(old, "                self._instance_id, self._execution_id, id, f'{name}/{\"\" if input is None else shared.to_json(input)}'\n")
open(p, 'w').write(s)
