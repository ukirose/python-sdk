"""The jobs of each part. The workflows and judge.py both read this list, so a job that did not run is seen as missing.

Usage: cases.py cost|cost-smoke|outages|restarts|aside-outages|aside-restarts   prints the matrix for GitHub Actions
"""

import json
import sys

PAIRS, BLOCK_SECONDS = 6, 20


def cost_jobs():
    jobs = [
        {'job': f'cost-{store}-{fast}-{width}-r{runner}', 'store': store, 'fast': fast, 'width': width,
         # The second runner swaps which daprd is started first and which side goes first.
         'together': '1,30' if width < 300 else '1', 'sides': 'F,S' if runner == 1 else 'S,F', 'pairs': PAIRS, 'seconds': BLOCK_SECONDS}
        for width in (1, 10, 300) for store in ('redis', 'postgres') for fast in ('off', 'on') for runner in (1, 2)
    ]
    controls = [
        {'job': f'control-{kind}-{store}', 'store': store, 'fast': 'off', 'width': 1, 'together': '1', 'sides': sides,
         'pairs': PAIRS, 'seconds': BLOCK_SECONDS}
        for kind, sides in (('same', 'F,F2'), ('hold', 'S,H')) for store in ('redis', 'postgres')
    ]
    return jobs + controls


def cost_smoke_jobs():
    return [
        {'job': f'smoke-{store}-{fast}', 'store': store, 'fast': fast, 'width': 10, 'together': '1,30', 'sides': 'F,S',
         'pairs': 2, 'seconds': 4}
        for store in ('redis', 'postgres') for fast in ('off', 'on')
    ]


# kind outage: Redis refuses every write for `seconds`, from 3 s after the start of the workflow.
# kind restart: an activity stops the daprd of the workflow with `signal`, which is back after `seconds`.
# kind gap: the daprd of the workflow is stopped with SIGKILL after the first save and before the first send.
# watch: the client watches the workflow for this many seconds after its start.
CASES = {
    'A45': {'kind': 'outage', 'app': 'python', 'seconds': 45, 'activities': 1, 'watch': 245},
    'A75': {'kind': 'outage', 'app': 'dotnet', 'seconds': 75, 'activities': 1, 'watch': 275},
    'B75': {'kind': 'restart', 'app': 'dotnet', 'signal': 9, 'seconds': 75, 'activities': 300, 'watch': 300},
    'B35': {'kind': 'restart', 'app': 'dotnet', 'signal': 9, 'seconds': 35, 'activities': 300, 'watch': 260},
    'TERM75': {'kind': 'restart', 'app': 'dotnet', 'signal': 15, 'seconds': 75, 'activities': 300, 'watch': 360},
    'B75fast': {'kind': 'restart', 'app': 'dotnet', 'signal': 9, 'seconds': 75, 'activities': 300, 'watch': 300, 'fast': True},
    'gap': {'kind': 'gap', 'app': 'dotnet', 'signal': 9, 'seconds': 35, 'activities': 300, 'watch': 260},
    'masterB35': {'kind': 'restart', 'app': 'dotnet', 'signal': 9, 'seconds': 35, 'activities': 300, 'watch': 260},
    # Kept aside. Run once, at the end.
    'A105': {'kind': 'outage', 'app': 'dotnet', 'seconds': 105, 'activities': 1, 'watch': 305},
    'B75again': {'kind': 'restart', 'app': 'dotnet', 'signal': 9, 'seconds': 75, 'activities': 300, 'watch': 300},
    'B75of2000': {'kind': 'restart', 'app': 'dotnet', 'signal': 9, 'seconds': 75, 'activities': 2000, 'watch': 420},
}


def failure_jobs(names, sides='F,S', runs=5):
    """One job is one pair. The side that goes first changes from job to job."""
    both = sides.split(',')
    return [
        {'job': f'{name}-{n}', 'case': name, 'n': n, 'app': CASES[name]['app'],
         'sides': ','.join(both if n % 2 else both[::-1])}
        for name in names for n in range(1, runs + 1)
    ]


PARTS = {
    'cost': cost_jobs(),
    'cost-smoke': cost_smoke_jobs(),
    'outages': failure_jobs(['A45', 'A75']),
    'restarts': failure_jobs(['B75', 'B35', 'TERM75', 'B75fast']) + failure_jobs(['gap'], 'S') + failure_jobs(['masterB35'], 'M', 3),
    'aside-outages': failure_jobs(['A105']),
    'aside-restarts': failure_jobs(['B75again', 'B75of2000']),
}

if __name__ == '__main__':
    print(json.dumps({'include': PARTS[sys.argv[1]]}))
