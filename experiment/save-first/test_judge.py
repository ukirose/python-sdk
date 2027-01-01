"""judge.py on invented results. Run: python3 -m unittest test_judge"""

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

import cases
import judge


def cost_file(job, slower=0.0, hold_ms=10.0, noise=0.01):
    """Blocks in which S needs `slower` more of the turns per second than F."""
    lines = []
    for together in map(int, job['together'].split(',')):
        for pair in range(1, job['pairs'] + 1):
            base = 100.0 * together * (1 + noise * (pair % 3 - 1))
            for side in job['sides'].split(','):
                speed = {'F': base, 'F2': base, 'S': base * (1 - slower), 'H': 1000 / (1000 / base + hold_ms)}[side]
                # The first pair is cold and must not count.
                speed = speed * 0.1 if pair == 1 and side in 'SH' else speed
                saved_first = side in ('S', 'H')
                lines.append({'job': job['job'], 'together': together, 'pair': pair, 'side': side, 'turns': speed * 20, 'turns_per_s': speed, 'errors': 0,
                              'probe_rows_at_first_start': int(saved_first), 'env_save_first': saved_first, 'first_activity_ms': 20, 'one_commit_ms': 0.3,
                              'save_first_turns': speed * 20 * saved_first, 'send_first_turns': speed * 20 * (not saved_first),
                              'unsaved_ms': None if saved_first else 5, 'save_ms': 0.1, 'commits_per_turn': 4, 'daprd_cpu_ms_per_turn': 5, 'machine_busy': 0.5})
    return lines


EXTRA_OF_F = {'A45': 100, 'A75': 1, 'A105': 1, 'B75': 200, 'B75again': 200}


def failure_file(job, **s):
    case, lines = cases.CASES[job['case']], []
    for side in job['sides'].split(','):
        extra = EXTRA_OF_F.get(job['case'], 150) if side == 'F' else 0
        line = {'job': job['job'], 'case': job['case'], 'n': job['n'], 'side': side, 'finished': side != 'M', 'end_s': 100.0, 'extra_starts': extra,
                'refusals': 50 if side == 'F' else 0, 'drops': 0, 'redis_said': 'NOREPLICAS Not enough good replicas to write.',
                'history_rows_at_stop': 302 if side == 'S' else 0, 'starts_at_stop': 0 if case['kind'] == 'gap' else 100, 'env_save_first': side == 'S',
                'save_first_turns': int(side == 'S'), 'broken': None}
        line |= s if side == 'S' else {}
        line['starts'] = case['activities'] + line['extra_starts']
        lines.append(line)
    return lines


class Judge(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

    def write(self, name, lines):
        (self.folder / name).mkdir(exist_ok=True)
        (self.folder / name / f'{name}.jsonl').write_text(''.join(json.dumps(line) + '\n' for line in lines))

    def all_cost(self, **change):
        for job in cases.PARTS['cost']:
            self.write(job['job'], cost_file(job, **change))

    def all_failures(self, parts=('outages', 'restarts'), **change):
        self.write('pilot', [{'job': 'pilot', 'n': n, 'kill_at': 100, 'history_rows_at_stop': 0} for n in range(5)])
        for part in parts:
            for job in cases.PARTS[part]:
                self.write(job['job'], failure_file(job, **change))

    def cost_cell(self, name, **change):
        self.write(name, cost_file(next(j for j in cases.PARTS['cost'] if j['job'] == name), **change))

    def trial(self, name, **change):
        job = next(j for part in cases.PARTS.values() for j in part if j['job'] == name)
        self.write(name, failure_file(job, **change))

    def edit(self, name, change):
        file = self.folder / name / f'{name}.jsonl'
        lines = [json.loads(line) for line in file.read_text().splitlines()]
        change(lines)
        self.write(name, lines)

    def says(self, code, *arguments, text=''):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            got = judge.main([*arguments[:1], str(self.folder), *arguments[1:]])
        self.assertEqual(got, code, out.getvalue())
        self.assertIn(text, out.getvalue())
        return out.getvalue()

    # A clear win, a clear loss, no difference.

    def test_clear_win(self):
        self.all_cost()
        self.all_failures()
        self.says(0, 'all', text='# all: CLEAR')

    def test_first_pair_does_not_count(self):
        self.all_cost()
        self.assertNotIn('-90.0%', self.says(0, 'cost'))

    def test_slow_everywhere(self):
        self.all_cost(slower=0.2)
        self.says(1, 'cost', text='# cost: DROP')

    def test_one_slow_default_cell_is_enough(self):
        self.all_cost()
        for runner in (1, 2):
            self.cost_cell(f'cost-postgres-off-10-r{runner}', slower=0.11)
        self.says(1, 'cost', text='# cost: DROP')

    def test_limits_of_the_cost(self):
        for slower, verdict, code in ((0.05, 'CLEAR', 0), (0.06, 'NOT CLEAR', 1), (0.10, 'NOT CLEAR', 1), (0.101, 'DROP', 1), (-0.3, 'CLEAR', 0)):
            with self.subTest(slower):
                self.all_cost(slower=slower)
                self.says(code, 'cost', text=f'# cost: {verdict}\n')

    def test_slow_fast_path_is_only_shown(self):
        self.all_cost()
        for runner in (1, 2):
            self.cost_cell(f'cost-redis-on-1-r{runner}', slower=0.5)
        self.says(0, 'cost', text='DROP (shown only)')

    def test_no_fewer_starts_is_not_clear(self):
        self.all_cost()
        self.all_failures()
        for job in cases.PARTS['outages'] + cases.PARTS['restarts']:
            if 'F' in job['sides']:
                self.write(job['job'], failure_file(job, extra_starts=EXTRA_OF_F.get(job['case'], 150)))
        self.says(1, 'all', text='# all: NOT CLEAR')

    # The limits of the failures.

    def test_extra_starts(self):
        for name, extra, code in (('B75', 20, 0), ('B75', 21, 1), ('A45', 10, 0), ('A45', 11, 1), ('A75', 1, 1), ('B35', 150, 0)):
            with self.subTest(f'{name} with {extra}'):
                self.all_failures()
                for n in range(1, 6):
                    self.trial(f'{name}-{n}', extra_starts=extra)
                self.says(code, 'failures')

    def test_lower_in_four_of_five(self):
        self.all_failures()
        self.trial('B75-3', extra_starts=200)
        self.says(1, 'failures', text='S is not lower in every pair')

    def test_one_refusal(self):
        self.all_failures()
        self.trial('TERM75-2', refusals=1)
        self.says(1, 'failures', text='# failures: NOT CLEAR')

    def test_unfinished(self):
        for name in ('B75-1', 'TERM75-4', 'gap-5'):
            with self.subTest(name):
                self.all_failures()
                self.trial(name, finished=False, end_s=300)
                self.says(1, 'failures', text='one repair is allowed')
                self.says(1, 'failures', '--repaired', text='# failures: DROP')

    def test_ends_later(self):
        for end, code in ((130, 0), (131, 1)):
            with self.subTest(end):
                self.all_failures()
                for n in range(1, 6):
                    self.trial(f'B35-{n}', end_s=end)
                self.says(code, 'failures', text='DROP' if code else 'CLEAR')

    def test_fast_path_case_is_only_shown(self):
        self.all_failures()
        self.trial('B75fast-1', finished=False)
        self.says(0, 'failures', text='(shown only)')

    def test_fast_path_that_saved_before_the_stop(self):
        self.all_failures()
        self.edit('B75fast-1', lambda lines: [line.update(history_rows_at_stop=302) for line in lines if line['side'] == 'F'])
        self.says(0, 'failures', text='F had already saved its turn in 1 of 5')

    def test_wrong_case_is_not_judged(self):
        self.all_failures()
        for n in range(1, 6):
            self.edit(f'B75-{n}', lambda lines: [line.update(extra_starts=9, starts=309) for line in lines if line['side'] == 'F'])
        self.says(2, 'failures', text='the case is wrong')

    def test_master_must_hang(self):
        self.all_failures()
        self.edit('masterB35-2', lambda lines: lines[0].update(finished=True, starts=300))
        self.says(2, 'failures', text='master did not finish in 2 of 3')

    def test_aside(self):
        self.all_failures(('aside-outages', 'aside-restarts'))
        self.says(0, 'aside', text='# aside: CLEAR')
        self.trial('B75of2000-1', refusals=3)
        self.says(1, 'aside')

    # A file that is missing or broken is never a pass.

    def test_nothing_there(self):
        for part in ('cost', 'failures', 'aside', 'all'):
            self.says(2, part, text='NOT JUDGED')

    def test_each_missing_file(self):
        self.all_cost()
        self.all_failures()
        for file in sorted(self.folder.rglob('*.jsonl')):
            with self.subTest(file.stem):
                text = file.read_text()
                file.unlink()
                self.says(2, 'all', text=f'{file.stem}: the file is missing')
                file.write_text(text)
        self.says(0, 'all')

    def test_broken_files(self):
        self.all_cost()
        self.all_failures()
        for name in ('cost-redis-off-1-r1', 'control-hold-redis', 'B75-1', 'masterB35-1', 'gap-1', 'pilot'):
            file = self.folder / name / f'{name}.jsonl'
            good = file.read_text()
            first = good.splitlines()[0]
            number = 'turns_per_s' if 'turns_per_s' in first else 'end_s' if 'end_s' in first else 'kill_at'
            for what, text in {
                'empty': '', 'cut off': good[:-30], 'a line is missing': ''.join(good.splitlines(True)[:-1]), 'not JSON': 'killed\n',
                'another shape': '[1]\n', 'NaN': good.replace(f'"{number}": {json.loads(first)[number]}', f'"{number}": NaN'),
                'null': good.replace(f'"{number}": {json.loads(first)[number]}', f'"{number}": null'),
                'broke': json.dumps(json.loads(first) | {'broken': 'RESULT did not come'}) + '\n' + good,
            }.items():
                with self.subTest(f'{name}, {what}'):
                    self.assertNotEqual(text, good)
                    file.write_text(text)
                    self.says(2, 'all', text=f'- {name}: ')
            file.write_text(good)
        self.says(0, 'all')

    def test_a_slow_cell_stands_without_the_others(self):
        self.all_cost(slower=0.2)
        (self.folder / 'cost-redis-off-1-r1/cost-redis-off-1-r1.jsonl').unlink()
        self.says(1, 'cost', text='# cost: DROP')

    def test_wrong_side_or_no_work(self):
        self.all_cost()
        self.all_failures()
        for name, change in {
            'cost-redis-off-1-r1': {'env_save_first': None}, 'cost-redis-off-10-r1': {'probe_rows_at_first_start': 2}, 'cost-redis-off-10-r2': {'errors': 1}, 'cost-redis-off-300-r2': {'save_first_turns': 1},
            'cost-postgres-off-1-r1': {'turns': 0, 'turns_per_s': 0}, 'cost-postgres-off-1-r2': {'job': 'cost-redis-off-1-r2'},
            'B75-2': {'history_rows_at_stop': 5}, 'B75-3': {'starts': 299}, 'B35-2': {'history_rows_at_stop': None}, 'A75-2': {'redis_said': 'OK'}, 'A45-2': {'env_save_first': True}, 'A45-3': {'save_first_turns': 1},
        }.items():
            with self.subTest(name):
                file = self.folder / name / f'{name}.jsonl'
                good = file.read_text()
                self.edit(name, lambda lines: [line.update(change) for line in lines if line['side'] == 'F'])
                self.says(2, 'all', text=f'- {name}: ')
                file.write_text(good)
        self.says(0, 'all')

    def test_stopped_at_the_wrong_moment(self):
        for name, change in (('B75-2', {'history_rows_at_stop': 0}), ('gap-2', {'starts_at_stop': 1})):
            with self.subTest(name):
                self.all_failures()
                self.trial(name, **change)
                self.says(2, 'failures', text=f'- {name}: ')

    def test_controls_must_work(self):
        for name, change in (('control-hold-redis', {'hold_ms': 1.0}), ('control-hold-postgres', {'hold_ms': 40.0})):
            with self.subTest(name):
                self.all_cost()
                self.cost_cell(name, **change)
                self.says(2, 'cost', text=f'{name}: the measure')
        # Without a measure that works, not even a slow cell stands.
        self.all_cost(slower=0.2)
        self.edit('control-same-redis', lambda lines: [line.update(turns_per_s=line['turns_per_s'] * 0.9) for line in lines if line['side'] == 'F2'])
        self.says(2, 'cost', text='control-same-redis: the measure')


if __name__ == '__main__':
    unittest.main()
