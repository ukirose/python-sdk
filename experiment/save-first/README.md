# Save before the activities are sent: cost and gain

A daprd workflow turn sends its activities and saves afterwards. The prototype saves first. These scripts measure what that costs in a normal turn and what it brings after an outage or a restart. The limits come from the plan and stand at the top of `judge.py`.

| Side | daprd | Environment |
|---|---|---|
| F | the prototype's daprd, switch off. This is the fix 418ca30 | nothing |
| S | the same file | `DAPR_WORKFLOW_TEST_SAVE_FIRST=true` |
| F2 | F once more, control only | nothing |
| H | S with a slower save, control only | S and `DAPR_WORKFLOW_TEST_TURN_SAVE_HOLD=10ms` |
| M | master e402d519a, gate only | nothing |

Every daprd also gets `DAPR_WORKFLOW_TEST_TURN_STATS`, with which the prototype logs the counters of its turns. Placement and scheduler are built from the prototype's commit. They run as plain processes on ports below 32768.

## Start

1. Fill in `PROTOTYPE_REF` in `refs.env` with the full commit of the prototype. It has to be on GitHub in the `dapr` fork of the owner of this repository.
2. Copy `.github/` and `experiment/` onto a branch. Push it under one of the names below. `workflow_dispatch` works too once the workflow is on the default branch.

| Branch | What runs |
|---|---|
| `bench-cost-smoke` | 4 jobs with short blocks, one for each store and fast path setting. Not judged |
| `bench-cost` | 24 measuring and 4 control jobs |
| `bench-failures` | the pilot, 10 outage jobs, 28 restart jobs (20 pairs, 5 of S alone, 3 of master) |
| `bench-aside` | the kept cases: a 105 s outage, B75 again, 2,000 activities. Once, at the end |

Each run ends with the job `judge`, whose summary page holds the tables and the verdict. A job whose file cannot be used is red. "Re-run failed jobs" repeats it and the judgment.

`scripts.sha256` holds the hashes of everything except `refs.env` and this file. The build stops when a script was changed. Renew it only before the first run:

    find . ../../.github/workflows/cost.yaml ../../.github/workflows/failures.yaml -type f ! -name refs.env ! -name README.md ! -name scripts.sha256 | LC_ALL=C sort | xargs sha256sum > scripts.sha256

Judge downloaded results, both parts together, with `python3 judge.py all FOLDER`. Add `--repaired` when the one repair that the plan allows is used up. It ends with 0 for CLEAR, 1 for NOT CLEAR or DROP, 2 for NOT JUDGED.

## Cases in `failures.yaml`

The activities run in another app and take 0.1 s. Every trial begins with an empty Redis and a new scheduler.

| Case | What happens |
|---|---|
| A45, A75 | Redis refuses every write for 45 s (Python SDK main) or 75 s (.NET SDK 1.19.0). One activity |
| B75, B35 | 300 activities. Start number `kill_at` stops the workflow's daprd with SIGKILL. It is back after 75 or 35 s |
| TERM75 | as B75 with SIGTERM. The 75 s begin when daprd has ended |
| B75fast | B75 with `WorkflowsFastPath`. Shown only. The pilot does not try it, so the table says when F had saved before the stop |
| gap | S only. SIGKILL after the first save and before the first send, back after 35 s |
| masterB35 | M only. It must not finish in 3 of 3 |
| pilot | F is stopped at start 100, five times. It must have 0 saved history rows each time, otherwise start 30 is tried |

## Fields of a cost result, one line for each block

| Field | Meaning |
|---|---|
| `width`, `together`, `pair`, `goes_first` | activities in each turn, workflows at once, pair 1 to 6 (1 is not counted), whether the side began the pair |
| `turns`, `seconds`, `turns_per_s` | turns that sent activities, from the first start until the last workflow of the block ended. New workflows start for 20 s |
| `first_activity_ms`, `first_activity_p90_ms` | from the call that starts a workflow to the start of its first activity, median and 90th percentile |
| `commits_per_turn` | commits that the store counted. Redis: calls of EVAL and EVALSHA. PostgreSQL: transaction numbers given out |
| `save_ms`, `unsaved_ms` | measured by daprd, averages: one save of a turn, and the time from the first send of a turn to the end of its save. null in S, which saves first |
| `store_save_ms` | the same save inside the store. Redis: time of one script. PostgreSQL: time of one sync of the log, which commits at the same moment share |
| `one_commit_ms` | one small commit seen from a client, median of 21 just before the block |
| `daprd_cpu_ms_per_turn`, `client_cpu_ms_per_turn`, `machine_busy` | CPU time of the side's daprd and of the cost program, and the busy share of all cores |
| `errors` | workflows that did not complete and failed probes. One makes the file unusable |
| `extra_starts`, `daprd_error_lines` | starts of activities beyond the expected ones, error lines in the log of daprd |
| `env_save_first` | whether the environment of the running daprd holds the switch |
| `probe_rows_at_first_start` | which order really ran. Before each block a workflow sends 100 activities, and the first one looks for the workflow's first history row in the store. 0: sent first. 1: saved first |
| `save_first_turns`, `send_first_turns`, `janitors_armed` | counted by daprd: turns in the new order, turns in the old order, janitor reminders created |

## Fields of a failure result, one line for each side

| Field | Meaning |
|---|---|
| `position` | whether the side ran first or second in its job |
| `finished`, `status`, `end_s` | whether the workflow completed, and when, in seconds after its start |
| `starts`, `extra_starts`, `ids` | starts of activities, starts minus activities, different execution IDs |
| `refusals`, `drops` | log lines in which daprd refused an activity result as not yet saved, and in which it gave one up |
| `janitor_sends` | log lines of activities that the janitor sent again |
| `save_first_turns`, `send_first_turns`, `janitors`, `in_doubt`, `save_errors`, `dispatch_errors` | counted by the workflow's daprd, before and after its stop together. After SIGKILL the last 0.1 s are missing. null for master |
| `history_rows_at_stop`, `starts_at_stop`, `stop_took_s`, `stop_code` | what was saved and started when the daprd had ended, how long the end took, its exit code |
| `redis_said` | the answer of Redis to a write during the outage |
| `broken` | why the trial shows nothing. null: it can be used |

## Limits that the plan leaves open

`judge.py` fills them in like this. Slower means 1 minus the median of S divided by F over the 10 pairs of both runners. "Ends later" is the median of the 5 differences. The control of F against itself may differ by 5% at most, and S with 10 ms more per save has to be 5 to 20 ms slower per turn. In the kept cases 105 s and B75 follow the limits of the extra starts, 2,000 activities only the others.
