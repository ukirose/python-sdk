"""One job of failures.yaml: both sides of one pair, one after the other, each with an empty store and a new control plane.

Usage: failure.py trial JOB     writes results/JOB.jsonl, one line for each side
       failure.py pilot         at which start of an activity the daprd has to be stopped. Writes results/pilot.jsonl
BIN holds daprd, daprd-master, placement, scheduler and the .NET app in trial/. KILL_AT comes from the pilot.
"""

import json
import os
import re
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import cases

HERE = Path(__file__).resolve().parent
BIN = Path(os.environ['BIN']).resolve()
SAVE_FIRST = {'DAPR_WORKFLOW_TEST_SAVE_FIRST': 'true'}
# The prototype logs the counters of its turns at this interval, on both sides, when they changed.
COUNTERS = {'DAPR_WORKFLOW_TEST_TURN_STATS': '100ms'}
REFUSED, DROPPED = "the task's scheduling is not yet durable", 'its scheduling did not become durable'
APPS = {'dotnet': [str(BIN / 'trial/trial')], 'python': [sys.executable, str(HERE / 'python_app.py')]}


class Broken(Exception):
    """The trial did not do what it has to show. Its line says why and counts for no side."""


def wait_for(what, seconds, ready, every=0.05):
    end = time.monotonic() + seconds
    while not (found := ready()):
        if time.monotonic() > end:
            raise Broken(f'{what} did not come within {seconds} s')
        time.sleep(every)
    return found


def redis(*command):
    return subprocess.run(['docker', 'exec', 'dapr_store', 'redis-cli', *command], capture_output=True, text=True, check=True).stdout.strip()


def history_rows():
    return len(redis('--scan', '--pattern', '*||history-*').split())


def clean_env():
    return {k: v for k, v in os.environ.items() if not k.startswith('DAPR_')}


class Trial:
    def __init__(self, case, side, folder, kill_at):
        self.case, self.side, self.folder, self.kill_at = case, side, folder, kill_at
        self.processes = []
        folder.mkdir(parents=True)
        metadata = {'redisHost': '127.0.0.1:6379', 'redisPassword': '', 'actorStateStore': 'true'}
        (folder / 'resources').mkdir()
        (folder / 'resources/statestore.yaml').write_text(
            'apiVersion: dapr.io/v1alpha1\nkind: Component\nmetadata:\n  name: statestore\nspec:\n  type: state.redis\n  version: v1\n  metadata:\n'
            + ''.join(f'  - name: {k}\n    value: "{v}"\n' for k, v in metadata.items()))
        (folder / 'fast.yaml').write_text('apiVersion: dapr.io/v1alpha1\nkind: Configuration\nmetadata:\n  name: fast\nspec:\n'
                                          '  features:\n  - name: WorkflowsFastPath\n    enabled: true\n')

    def start(self, log, command, env):
        with open(self.folder / log, 'a') as out:
            process = subprocess.Popen(command, cwd=self.folder, env=env, stdout=out, stderr=subprocess.STDOUT)
        self.processes.append(process)
        return process

    def daprd(self, app_id, port, **extra):
        env = clean_env() | COUNTERS | (SAVE_FIRST if self.side == 'S' else {}) | extra
        command = [str(BIN / ('daprd-master' if self.side == 'M' else 'daprd')), '--app-id', app_id, '--resources-path', 'resources',
                   '--dapr-http-port', str(port), '--dapr-grpc-port', str(port + 1), '--dapr-internal-grpc-port', str(port + 2),
                   '--metrics-port', str(port + 3), '--placement-host-address', '127.0.0.1:15005', '--scheduler-host-address', '127.0.0.1:15006']
        if self.case.get('fast'):
            command += ['--config', 'fast.yaml']
        process = self.start(f'daprd-{app_id}.log', command, env)

        def healthy():
            try:
                return urllib.request.urlopen(f'http://127.0.0.1:{port}/v1.0/healthz/outbound', timeout=2).status == 204
            except OSError:
                if process.poll() is not None:
                    raise Broken(f'daprd of {app_id} ended with {process.returncode} while it started')
                return False
        wait_for(f'daprd of {app_id}', 60, healthy)
        return process

    def app(self, role, port, *arguments):
        env = clean_env() | {'DAPR_HTTP_PORT': str(port), 'DAPR_GRPC_PORT': str(port + 1), 'TRIAL_WAIT': str(self.case['watch']),
                             'STOP_SIGNAL': str(self.case.get('signal', '')), 'KILL_AT': str(self.kill_at or '')}
        return self.start(f'{role}.log', [*APPS[self.case['app']], role, *arguments], env)

    def read(self, log):
        file = self.folder / log
        return file.read_text(errors='replace') if file.exists() else ''

    def starts(self):
        return re.findall(r'^START (.*)$', self.read('other.log'), re.M)

    def up(self):
        """Both daprds and both apps run and the workflow is scheduled."""
        subprocess.run([HERE / 'stack.sh', 'start', self.folder / 'stack', 'redis'], check=True)
        hold = {'DAPR_WORKFLOW_TEST_TURN_DISPATCH_HOLD': '8s'} if self.case['kind'] == 'gap' else {}
        self.flow = self.daprd('flow', 13500, **hold)
        self.env_save_first = env_has(self.flow.pid, 'DAPR_WORKFLOW_TEST_SAVE_FIRST=true')
        (self.folder / 'flow.pid').write_text(str(self.flow.pid))
        self.daprd('other', 13600)
        self.app('other', 13600)
        time.sleep(8)
        self.client = self.app('flow', 13500, 'other', str(self.case['activities']))

    def scheduled(self):
        wait_for('SCHEDULED', 60, lambda: 'SCHEDULED' in self.read('flow.log'))

    def stopped(self):
        """Waits until the daprd of the workflow has ended and says what was there at that moment."""
        if self.case['kind'] == 'gap':
            rows = wait_for('the first saved turn', 60, history_rows, every=0.02)
            self.flow.send_signal(signal.SIGKILL)
        else:
            wait_for(f'start {self.kill_at}', 90, lambda: 'STOPPED' in self.read('other.log'))
        began = time.monotonic()
        code = self.flow.wait(120)
        if self.case['kind'] != 'gap':
            rows = history_rows()
        return {'history_rows_at_stop': rows, 'starts_at_stop': len(self.starts()), 'stop_took_s': round(time.monotonic() - began, 1), 'stop_code': code}

    def run(self):
        found = {}
        self.up()
        if self.case['kind'] == 'outage':
            self.scheduled()
            time.sleep(3)
            redis('config', 'set', 'min-replicas-to-write', '1')
            found['redis_said'] = redis('set', 'probe', '1')[:40]
            time.sleep(self.case['seconds'])
            redis('config', 'set', 'min-replicas-to-write', '0')
        else:
            found |= self.stopped()
            time.sleep(self.case['seconds'])
            self.flow = self.daprd('flow', 13500)
        answer = re.compile(r'^RESULT (\w+) after ([\d.]+) s', re.M)

        def result():
            if not (match := answer.search(self.read('flow.log'))) and self.client.poll() is not None:
                match = answer.search(self.read('flow.log'))
                if not match:
                    raise Broken('the client ended without a result')
            return match
        status, end = wait_for('RESULT', self.case['watch'] + 60, result, every=0.5).groups()
        # An activity that is started again just after the end still counts.
        time.sleep(5)
        starts, logs = self.starts(), self.read('daprd-flow.log') + self.read('daprd-other.log')
        lines = logs.splitlines()
        return found | {
            'finished': status.upper() == 'COMPLETED', 'status': status, 'end_s': float(end),
            'starts': len(starts), 'ids': len(set(starts)), 'extra_starts': len(starts) - self.case['activities'],
            'refusals': sum(REFUSED in line and DROPPED not in line for line in lines),
            'drops': sum(DROPPED in line for line in lines),
            'janitor_sends': sum('janitor re-dispatched' in line or 'janitor escalated' in line for line in lines),
            'daprd_error_lines': sum('level=error' in line or 'level=fatal' in line for line in lines),
        } | turn_stats(self.read('daprd-flow.log'))

    def down(self):
        for process in reversed(self.processes):
            if process.poll() is None:
                process.terminate()
        for process in self.processes:
            try:
                process.wait(20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        if (self.folder / 'stack/stack.pids').exists():
            subprocess.run([HERE / 'stack.sh', 'stop', self.folder / 'stack'], check=False)


def turn_stats(log):
    """The newest counters of each daprd of the workflow, added up. None for master, which counts nothing."""
    newest = {}
    for line in re.findall(r'TURN STATS ([^"]*)', log):
        counters = dict(field.split('=', 1) for field in line.split())
        newest[counters['pid']] = counters
    names = ('save_first_turns', 'send_first_turns', 'janitors', 'in_doubt', 'save_errors', 'dispatch_errors')
    return {name: sum(int(c[name]) for c in newest.values()) if newest else None for name in names}


def env_has(pid, entry):
    try:
        return entry in Path(f'/proc/{pid}/environ').read_text().split('\0')
    except OSError:
        return None


def measure(line, trial, what):
    """Adds what the trial found to the line. A trial that broke leaves a line that says so."""
    try:
        line |= what()
        line['env_save_first'] = trial.env_save_first
        line['broken'] = None
    except (Broken, subprocess.SubprocessError, OSError, KeyError) as e:
        line['broken'] = f'{type(e).__name__}: {e}'
    finally:
        trial.down()
    print(json.dumps(line), flush=True)
    return line


def write(name, lines):
    Path('results').mkdir(exist_ok=True)
    Path(f'results/{name}.jsonl').write_text(''.join(json.dumps(line) + '\n' for line in lines))


def trial_job(name):
    job = next(j for part in cases.PARTS.values() for j in part if j['job'] == name)
    case = cases.CASES[job['case']]
    kill_at = int(os.environ['KILL_AT']) if case['kind'] == 'restart' else None
    lines = []
    for position, side in enumerate(job['sides'].split(','), 1):
        trial = Trial(case, side, Path(f'logs/{name}-{side}').resolve(), kill_at)
        line = {'job': name, 'case': job['case'], 'n': job['n'], 'side': side, 'position': position,
                'activities': case['activities'], 'kill_at': kill_at}
        lines.append(measure(line, trial, trial.run))
        write(name, lines)


def pilot():
    """F must have saved nothing when it is stopped, 5 times of 5."""
    lines = []
    for kill_at in (100, 30):
        for n in range(1, 6):
            trial = Trial(cases.CASES['B75'], 'F', Path(f'logs/pilot-{kill_at}-{n}').resolve(), kill_at)

            def stop():
                trial.up()
                return trial.stopped()
            lines.append(measure({'job': 'pilot', 'kill_at': kill_at, 'n': n}, trial, stop))
            write('pilot', lines)
        if all(line['broken'] is None and line['history_rows_at_stop'] == 0 for line in lines[-5:]):
            print(f'stop the daprd at start {kill_at}')
            if 'GITHUB_OUTPUT' in os.environ:
                with open(os.environ['GITHUB_OUTPUT'], 'a') as out:
                    out.write(f'kill_at={kill_at}\n')
            return
    sys.exit('neither start 100 nor start 30 comes before the first save in 5 of 5')


if __name__ == '__main__':
    if sys.argv[1] == 'pilot':
        pilot()
    else:
        trial_job(sys.argv[2])
