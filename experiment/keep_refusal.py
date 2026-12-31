"""Keeps a refused result until the cached success of its activity has expired, also when its scheduling is not durable yet.
Usage: keep_refusal.py CHECKOUT_OF_DAPR"""
import sys
path = f'{sys.argv[1]}/pkg/actors/targets/workflow/orchestrator/invoke.go'
s = open(path).read()
old = '\t\t\tif common.IsResultForOtherExecution(err) {\n\t\t\t\t// The activity actor kept its success'
assert s.count(old) == 1, s.count(old)
open(path, 'w').write(s.replace(old, '\t\t\t{\n\t\t\t\t// The activity actor kept its success'))
