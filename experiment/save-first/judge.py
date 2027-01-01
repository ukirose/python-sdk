"""Reads the result files and judges them by the limits of the plan. The limits were fixed before the first run.

Usage: judge.py PART FOLDER [--repaired]   PART is cost, failures, aside or all. Prints Markdown.
       judge.py check FILE                 says whether the file of one job can be used

Ends with 0 for CLEAR, 1 for a judged result that is not clear, 2 when something is missing or cannot be used.
A missing, broken or doubtful file is never a pass. Only DROP can stand without the other files.
"""

import json
import math
import sys
from pathlib import Path
from statistics import median

import cases

# From the plan.
SLOWER_CLEAR, SLOWER_DROP = 0.05, 0.10
EXTRA_SHARE, F_EXTRA_NEEDED, LATER_DROP_S = 0.10, 10, 30
EXTRA_CASES, LATER_CASES = ('A45', 'A75', 'B75'), ('B75', 'B35')
# Not in the plan, which says "no difference" and "about 10 ms slower".
CONTROL_SAME, CONTROL_HOLD_MS = 0.05, (5, 20)

CLEAR, NOT_CLEAR, DROP, UNKNOWN = 'CLEAR', 'NOT CLEAR', 'DROP', 'NOT JUDGED'
SAVE_FIRST_SIDES = ('S', 'H')
NUMBERS = {
    'cost': ('together', 'pair', 'turns', 'turns_per_s', 'errors', 'probe_rows_at_first_start', 'first_activity_ms', 'one_commit_ms',
             'save_first_turns', 'send_first_turns'),
    'failure': ('n', 'end_s', 'starts', 'extra_starts', 'refusals', 'drops'),
    'pilot': ('n', 'kill_at', 'history_rows_at_stop'),
}


class Unusable(Exception):
    pass


def expect(condition, why):
    if not condition:
        raise Unusable(why)


def read(file, kind):
    """The lines of one job. Every number that the judgment needs is there and finite."""
    expect(file.exists(), 'the file is missing')
    lines = []
    for number, text in enumerate(file.read_text().splitlines(), 1):
        try:
            line = json.loads(text)
        except json.JSONDecodeError:
            raise Unusable(f'line {number} is not JSON') from None
        expect(isinstance(line, dict), f'line {number} is not a result')
        expect(not line.get('broken'), f'line {number} broke: {line.get("broken")}')
        for field in NUMBERS[kind]:
            value = line.get(field)
            expect(isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value), f'line {number} has no number in {field}')
        lines.append(line)
    expect(lines, 'the file is empty')
    return lines


def read_cost(job, file):
    """{(workflows at once, pair, side): block}"""
    blocks = {}
    for line in read(file, 'cost'):
        side, where = line.get('side'), f'side {line.get("side")}, pair {line["pair"]}, {line["together"]} at once'
        expect(line.get('job') == job['job'], f'it belongs to the job {line.get("job")}')
        expect(line['errors'] == 0, f'{where}: {line["errors"]} errors')
        expect(line['turns'] > 0 and line['turns_per_s'] > 0, f'{where}: no work was done')
        expect(line.get('env_save_first') is (side in SAVE_FIRST_SIDES), f'{where}: the environment of daprd belongs to the other side')
        saved_first = line['probe_rows_at_first_start'] > 0
        expect(saved_first == (side in SAVE_FIRST_SIDES), f'{where}: the first activity started {"after" if saved_first else "before"} the save')
        expect((line['save_first_turns'] > 0) == (side in SAVE_FIRST_SIDES), f'{where}: daprd counted {line["save_first_turns"]:.0f} turns that saved first')
        blocks[line['together'], line['pair'], side] = line
    wanted = {(int(t), p, s) for t in job['together'].split(',') for p in range(1, job['pairs'] + 1) for s in job['sides'].split(',')}
    expect(blocks.keys() == wanted, f'{len(blocks.keys() & wanted)} of {len(wanted)} blocks are there')
    return blocks


def read_failure(job, file):
    """{side: trial}"""
    case, trials = cases.CASES[job['case']], {}
    for line in read(file, 'failure'):
        side = line.get('side')
        expect(line.get('job') == job['job'], f'it belongs to the job {line.get("job")}')
        expect(isinstance(line.get('finished'), bool), f'side {side} does not say whether it finished')
        expect(line.get('env_save_first') is (side in SAVE_FIRST_SIDES), f'side {side}: the environment of daprd belongs to the other side')
        expect(line['starts'] >= case['activities'] or not line['finished'], f'side {side} finished with too few starts')
        if case['kind'] == 'outage':
            expect('NOREPLICAS' in str(line.get('redis_said')), f'side {side}: Redis did not refuse')
            if line['finished']:
                expect(bool(line.get('save_first_turns')) == (side == 'S'), f'side {side}: daprd counted {line.get("save_first_turns")} turns that saved first')
        else:
            rows = line.get('history_rows_at_stop')
            expect(isinstance(rows, int), f'side {side} does not say what was saved at the stop')
            if side == 'S':
                expect(rows > 0, 'side S had saved nothing when it was stopped')
            elif case['signal'] == 9 and not case.get('fast'):
                expect(rows == 0, f'side {side} had already saved its turn when it was stopped')
            if case['kind'] == 'gap':
                expect(line.get('starts_at_stop') == 0, 'an activity had started before the stop')
        trials[side] = line
    expect(trials.keys() == set(job['sides'].split(',')), f'only the sides {sorted(map(str, trials))} are there')
    return trials


def read_all(part, folder, reader, problems):
    found = {}
    for job in cases.PARTS[part]:
        try:
            files = sorted(folder.rglob(f'{job["job"]}.jsonl'))
            expect(len(files) <= 1, f'{len(files)} files have this name')
            found[job['job']] = reader(job, files[0] if files else folder / f'{job["job"]}.jsonl')
        except Unusable as e:
            problems.append(f'{job["job"]}: {e}')
    return found


def table(head, rows):
    return ['| ' + ' | '.join(head) + ' |', '|' + '---|' * len(head), *('| ' + ' | '.join(map(str, row)) + ' |' for row in rows), '']


def span(values, form='{:.3g}'):
    return f'{form.format(median(values))} ({form.format(min(values))} to {form.format(max(values))})' if values else '-'


def both(pairs, field, form='{:.4g}'):
    """The medians of a field that is only shown, for both sides."""
    sides = [[pair[i].get(field) for pair in pairs] for i in (0, 1)]
    return ' / '.join(form.format(median(v)) if None not in v else 'not counted' for v in sides)


def pairs_of(jobs, together, first, second):
    """The pairs that count, without the first one of each job, in which everything is still cold."""
    return [(blocks[t, p, first], blocks[t, p, second]) for blocks in jobs for t, p, side in sorted(blocks) if t == together and p > 1 and side == first]


def speed(pairs):
    return [b['turns_per_s'] / a['turns_per_s'] for a, b in pairs]


def judge_cost(folder, out, problems):
    found = read_all('cost', folder, read_cost, problems)
    controls, controls_ok = [], True
    for store in ('redis', 'postgres'):
        for kind, first, second in (('same', 'F', 'F2'), ('hold', 'S', 'H')):
            blocks = found.get(f'control-{kind}-{store}')
            if blocks is None:
                controls.append([kind, store, '-', UNKNOWN])
                controls_ok = False
                continue
            pairs = pairs_of([blocks], 1, first, second)
            if kind == 'same':
                change = [r - 1 for r in speed(pairs)]
                good, shown = abs(median(change)) <= CONTROL_SAME, span(change, '{:+.1%}') + ' turns per second'
            else:
                change = [1000 / b['turns_per_s'] - 1000 / a['turns_per_s'] for a, b in pairs]
                good, shown = CONTROL_HOLD_MS[0] <= median(change) <= CONTROL_HOLD_MS[1], span(change, '{:+.1f}') + ' ms per turn'
            controls.append([kind, store, shown, 'works' if good else 'FAILED'])
            if not good:
                controls_ok = False
                problems.append(f'control-{kind}-{store}: the measure does not show what it has to show')
    out += ['## Controls of the cost measure', ''] + table(['control', 'store', 'median (range)', ''], controls)

    rows, verdicts = [], []
    for fast in ('off', 'on'):
        for store in ('redis', 'postgres'):
            for width in (1, 10, 300):
                jobs = [found.get(f'cost-{store}-{fast}-{width}-r{runner}') for runner in (1, 2)]
                for together in (1, 30) if width < 300 else (1,):
                    cell = [store, 'on' if fast == 'on' else 'off (default)', width, together]
                    if None in jobs:
                        rows.append([*cell, *['-'] * 10, UNKNOWN])
                        continue
                    pairs = pairs_of(jobs, together, 'F', 'S')
                    ratios = speed(pairs)
                    slower = 1 - median(ratios)
                    verdict = CLEAR if slower <= SLOWER_CLEAR + 1e-9 else DROP if slower > SLOWER_DROP + 1e-9 else NOT_CLEAR
                    if fast == 'off':
                        verdicts.append(verdict)
                    rows.append([*cell, both(pairs, 'turns_per_s'), span([r - 1 for r in ratios], '{:+.1%}'), f'{sum(r > 1 for r in ratios)} of {len(ratios)}',
                                 both(pairs, 'first_activity_ms', '{:.1f}'), both(pairs, 'save_ms', '{:.2f}'), both(pairs, 'unsaved_ms', '{:.2f}'),
                                 both(pairs, 'commits_per_turn', '{:.1f}'), both(pairs, 'daprd_cpu_ms_per_turn', '{:.1f}'), both(pairs, 'machine_busy', '{:.0%}'), both(pairs, 'send_first_turns', '{:.0f}'),
                                 verdict if fast == 'off' else f'{verdict} (shown only)'])
    out += ['## Cost of a normal turn, F / S', ''] + table(
        ['store', 'fast path', 'activities', 'workflows at once', 'turns per second', 'change, median (range)', 'pairs that S won', 'start to first activity ms',
         'save ms', 'first send to save ms', 'commits per turn', 'CPU of daprd ms per turn', 'machine busy', 'turns in the old order', 'verdict'], rows)
    return verdicts if controls_ok else []


def judge_cases(part_names, extra_cases, later_cases, folder, out, problems, repaired):
    found = {}
    for part in part_names:
        found |= read_all(part, folder, read_failure, problems)
    rows, verdicts = [], []
    jobs = [job for part in part_names for job in cases.PARTS[part] if job['case'] != 'masterB35']
    for name in dict.fromkeys(job['case'] for job in jobs):
        mine = [job['job'] for job in jobs if job['case'] == name]
        there = [found[job] for job in mine if job in found]
        only_s = name == 'gap'
        s = [t['S'] for t in there]
        f = [] if only_s else [t['F'] for t in there]
        reasons, verdict = [], CLEAR
        if len(there) < len(mine):
            verdict, reasons = UNKNOWN, [f'{len(there)} of {len(mine)} jobs can be used']
        if any(not t['finished'] for t in s):
            verdict = DROP if repaired else UNKNOWN if verdict == UNKNOWN else NOT_CLEAR
            reasons.append(f'{sum(not t["finished"] for t in s)} of S unfinished' + ('' if repaired else ', one repair is allowed'))
        later = [b['end_s'] - a['end_s'] for a, b in zip(f, s, strict=False) if a['finished'] and b['finished']]
        if verdict != UNKNOWN:
            if name in later_cases and later and median(later) > LATER_DROP_S:
                verdict = DROP
                reasons.append(f'S ends {median(later):.0f} s later')
            if verdict == CLEAR and sum(t['refusals'] for t in s):
                verdict = NOT_CLEAR
                reasons.append('S has refusals')
            if name in extra_cases:
                f_extra, s_extra = [t['extra_starts'] for t in f], [t['extra_starts'] for t in s]
                if name.startswith('B75') and median(f_extra) < F_EXTRA_NEEDED:
                    verdict = UNKNOWN
                    reasons = [f'the case is wrong, F has fewer than {F_EXTRA_NEEDED} extra starts']
                    problems.append(f'{name}: {reasons[0]}. Repair the case, do not judge')
                elif verdict == CLEAR and median(s_extra) > EXTRA_SHARE * median(f_extra) + 1e-9:
                    verdict = NOT_CLEAR
                    reasons.append(f'extra starts of S are over {EXTRA_SHARE:.0%} of F')
                elif verdict == CLEAR and not all(b < a for a, b in zip(f_extra, s_extra, strict=True)):
                    verdict = NOT_CLEAR
                    reasons.append('S is not lower in every pair')
        shown_only = bool(cases.CASES[name].get('fast'))
        # The pilot tries the default path only, and the fast path may save before the stop.
        if shown_only and (saved := sum(t['history_rows_at_stop'] > 0 for t in f)):
            reasons.append(f'F had already saved its turn in {saved} of {len(f)}, those say nothing about repeats')
        if not shown_only:
            verdicts.append(verdict)
        for label, side in (('F', f), ('S', s)):
            if side:
                won = f'{sum(b["extra_starts"] < a["extra_starts"] for a, b in zip(f, s, strict=True))} of {len(s)}' if f and label == 'S' else ''
                rows.append([name, label, f'{sum(t["finished"] for t in side)} of {len(side)}', span([t['extra_starts'] for t in side], '{:.0f}'), won,
                             sum(t['refusals'] for t in side), sum(t['drops'] for t in side), sum(t.get('janitors') or 0 for t in side), sum(t.get('janitor_sends', 0) for t in side),
                             span([t['end_s'] for t in side], '{:.0f}'), (span(later, '{:+.0f}') if later and label == 'S' else ''),
                             (verdict + (' (shown only)' if shown_only else '') if label == 'S' else ''), '; '.join(reasons) if label == 'S' else ''])
        if not s:
            rows.append([name, '', *['-'] * 9, verdict, '; '.join(reasons)])
    out += table(['case', 'side', 'finished', 'extra starts, median (range)', 'pairs in which S has fewer', 'refusals', 'drops', 'janitors armed', 'janitor sends',
                  'end, s after the start', 'S ends later by s', 'verdict', 'why'], rows)
    return found, verdicts


def judge_failures(folder, out, problems, repaired):
    out += ['## Failures', '']
    try:
        files = sorted(folder.rglob('pilot.jsonl'))
        last = read(files[0] if files else folder / 'pilot.jsonl', 'pilot')[-5:]
        expect(len(last) == 5 and len({line['kill_at'] for line in last}) == 1, 'there are no five tries at one start')
        expect(all(line['history_rows_at_stop'] == 0 for line in last), 'F had already saved its turn')
        out += [f'Pilot: stopped at start {last[0]["kill_at"]}, F had saved nothing in 5 of 5.', '']
    except Unusable as e:
        problems.append(f'pilot: {e}')
    found, verdicts = judge_cases(('outages', 'restarts'), EXTRA_CASES, LATER_CASES, folder, out, problems, repaired)
    hung = [not trial['M']['finished'] for job, trial in found.items() if job.startswith('masterB35')]
    out += [f'Gate: master did not finish in {sum(hung)} of {len(hung)}, 3 of 3 are needed.', '']
    if len(hung) == 3 and not all(hung):
        problems.append('masterB35: master finished, so the case does not show the fault')
    return verdicts


def judge_aside(folder, out, problems, repaired):
    """B75of2000 has no limit for its extra starts, the plan only says that they may come."""
    out += ['## Kept aside, used once', '']
    return judge_cases(('aside-outages', 'aside-restarts'), ('A105', 'B75again'), ('B75again', 'B75of2000'), folder, out, problems, repaired)[1]


def main(arguments):
    repaired = '--repaired' in arguments
    part, where = [a for a in arguments if a != '--repaired']
    where = Path(where)
    if part == 'check':
        job = next((j for jobs in cases.PARTS.values() for j in jobs if j['job'] == where.stem), None)
        try:
            expect(job, 'no job has this name')
            read_cost(job, where) if 'pairs' in job else read_failure(job, where)
        except Unusable as e:
            print(f'{where.stem} cannot be used: {e}')
            return 2
        print(f'{where.stem} can be used')
        return 0
    parts = {'cost': [judge_cost], 'failures': [judge_failures], 'aside': [judge_aside], 'all': [judge_cost, judge_failures]}[part]
    out, problems, verdicts = [], [], []
    for judge in parts:
        verdicts += judge(where, out, problems) if judge is judge_cost else judge(where, out, problems, repaired)
    verdict = DROP if DROP in verdicts else UNKNOWN if problems or UNKNOWN in verdicts or not verdicts else NOT_CLEAR if NOT_CLEAR in verdicts else CLEAR
    if problems:
        out += ['## Missing or not usable', '', *(f'- {p}' for p in problems), '']
    meaning = {CLEAR: 'every limit of this part is met', NOT_CLEAR: 'the plan drops this too, except for the one repair it allows',
               DROP: 'a limit for dropping is passed', UNKNOWN: 'nothing may be concluded, least of all a pass'}
    print('\n'.join([f'# {part}: {verdict}', '', f'{verdict}: {meaning[verdict]}.', '', *out]))
    return {CLEAR: 0, UNKNOWN: 2}.get(verdict, 1)


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
