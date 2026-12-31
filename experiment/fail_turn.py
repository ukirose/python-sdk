"""Makes the first DAPR_WORKFLOW_TEST_FAIL_TURN_SAVES saves of a turn fail in a released daprd, like the switch on master.
Usage: fail_turn.py CHECKOUT_OF_DAPR"""
import sys
folder = f'{sys.argv[1]}/pkg/actors/targets/workflow/orchestrator'
s = open(f'{folder}/run.go').read()
old = '\n\terr = o.signAndSaveState(ctx, state)\n'
assert s.count(old) == 1, s.count(old)
s = s.replace(old, '''
	if failTurnSaveForExperiment() {
		log.Warn("TEST INJECTION: failing the turn save")
		o.invalidateCachedState()
		err = wferrors.NewRecoverable(errors.New("test injection: turn save failed"))
	} else {
		err = o.signAndSaveState(ctx, state)
	}
''')
open(f'{folder}/run.go', 'w').write(s)
open(f'{folder}/failturn_experiment.go', 'w').write('''package orchestrator

import (
	"os"
	"strconv"
	"sync/atomic"
)

var failTurnSavesLeft = func() *atomic.Int64 {
	n, _ := strconv.ParseInt(os.Getenv("DAPR_WORKFLOW_TEST_FAIL_TURN_SAVES"), 10, 64)
	left := new(atomic.Int64)
	left.Store(n)
	return left
}()

func failTurnSaveForExperiment() bool { return failTurnSavesLeft.Add(-1) >= 0 }
''')
