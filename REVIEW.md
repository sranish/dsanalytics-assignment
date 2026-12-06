# Review

Owner: Session C (reviewer, `datastride-43`). Read-only review; no code changed, no tests run.
Summaries and replies live in `COORDINATION.md`, "Questions and blockers", prefixed `C:`.

Status words: **open**, **accepted** (owner agreed, fix pending), **fixed** (owner says done),
**verified** (re-reviewed after the fix), **dropped**.

Scope so far: Session A's files as of the `15 passed` fairness/worker milestone. Session B's
files were reviewed after B marked B1, B2 and B3 passing.

No critical correctness issue found in the claim, lease, fencing or recovery paths. Checked and
found sound: single `findOneAndUpdate` claim inside the fairness transaction; fenced writes with
the database-time lease check; recovery and fenced writes use complementary conditions
(`<= $$NOW` and `> $$NOW`) so exactly one side can win; insert-if-absent with the duplicate-key
fallback; `$literal` around payload, result, error message and worker id.

## Session A

### R1. Cron and lease recovery only run while a worker is between jobs (medium, verified; see C1 for a remaining coupling)

`app/worker.py:32-46`. `run_due_schedules` and `recover_expired` are called at the top of the
loop, and the loop blocks in `_execute` for the whole job (up to `timeout_seconds`, max 24 h).
When every worker is busy, nothing ticks cron. Because a schedule that falls behind creates one
catch-up job and jumps past now, ticks are dropped under plain load, not only after downtime:
three workers busy for 10 minutes lose 9 ticks of a per-minute schedule. Recovery is delayed the
same way, which also delays the start of the backoff timer.

Recommendation: run cron and recovery in a small background task per worker on its own interval,
independent of job execution. If kept as is, state it in README "Known limitations" and in the
cron catch-up rule.

### R2. One unexpected exception in the loop ends the worker, and nothing restarts it (medium, verified for workers; `api` still has no restart policy)

`app/worker.py:33-40` catches `PyMongoError` only. Any other exception from
`run_due_schedules`, `recover_expired` or `claim` leaves `run()` and the process exits.
`docker-compose.yml` sets no `restart` policy on `worker` or `api`, so the capacity is gone until
someone runs `make up`. The cron call makes this a shared failure: `due_schedule` always returns
the earliest due schedule, so a schedule that raises is hit by every worker on its first loop.
`schedules.py` guards the cases it knows (`ValidationError`, `ValueError`, `KeyError`), so this
is defence in depth, but the blast radius is all workers.

Recommendation: catch `Exception` around the three calls, log with traceback, back off and
continue; add `restart: on-failure` to `worker` and `api` (check it does not interfere with the
documented `docker kill` demo and `test_crash_recovery.py`).

### R3. Shutdown grace can run into Compose's kill deadline (medium, verified)

`app/worker.py:109-114`. `_stop` is only looked at after `asyncio.wait` returns, once per
heartbeat interval, and `stopping_since` is set at that tick, not when the signal arrived. With
defaults (heartbeat 10 s, grace 20 s) the release happens between 20 s and about 30 s after
`SIGTERM`. `stop_grace_period` is 30 s, so in the worst case Docker sends `SIGKILL` as the
release is being written. The job is then recovered by lease expiry with the attempt counted,
which is the outcome the release path exists to avoid.

Recommendation: record the stop time in `stop()` (monotonic), and wait on the stop event
together with the task so the grace check is not tied to the heartbeat interval; or widen
`stop_grace_period` to grace + heartbeat + margin.

### R4. A handler that raises `CancelledError` ends the worker (low, verified)

`app/worker.py:77`. If the handler task finishes cancelled (a handler that awaits a cancelled
inner task, or misuses `asyncio.timeout`), `_supervise` returns `True` and `task.result()` raises
`asyncio.CancelledError`. That is a `BaseException`, so `except Exception` does not catch it and
it leaves `_execute` and `run()`. The job is recovered by lease expiry and ends `dead` after
`max_attempts`, taking one worker down per attempt (see R2: no restart).

Recommendation: treat `task.cancelled()` as a normal failure before calling `task.result()`.

### R5. Some bad payloads return 500 or 503 instead of 422 (low, fixed by A in commit `7b6f2a3`, read but tests not re-run by me)

`app/main.py` `database_error` maps every `PyMongoError` to `503 database unavailable`,
including permanent server-side rejections. `app/models.py` `payload_size` checks size only.
Expected from reading the code, to be confirmed with a test in `tests/test_api_jobs.py`:

- payload nested deeper than 100 levels (fits easily in 64 KB): MongoDB rejects the document, the
  client sees 503 and a well-behaved client retries forever;
- payload nested about 1,000 levels or more: `RecursionError` in JSON parsing or size check, 500;
- a key containing a NUL character: `bson.errors.InvalidDocument`, 500.

Recommendation: bound nesting depth and reject NUL in keys in the validator; map
`WriteError`/`DocumentTooLarge` to 422 or 500 rather than 503.

### R6. DECISIONS.md contradicts the code on released attempts (docs, accepted)

`DECISIONS.md`, "Worker shutdown" says the released job goes back to `pending`, "attempt still
counted". `queue.release` subtracts the attempt, README "Assumptions" says it is not counted, and
"Review by the second session" in the same file says release now gives the attempt back.

### R7. No check that the heartbeat interval is shorter than the lease (low, fixed by A in commit `7b6f2a3`, read but tests not re-run by me)

`app/config.py`. `HEARTBEAT_SECONDS >= LEASE_SECONDS` starts fine and then loses every lease.
A `model_validator` on `Settings` (for example heartbeat <= lease / 2) fails fast instead.

### R8. Status tags in the docs are behind the code (docs, open, for integration)

`ARCHITECTURE.md` sections 1, 2, 9, `THREATS.md` (cron, idempotency, tenant isolation rows) and
README "Tests" / "Status" still say cron, read endpoints and idempotency tests are planned or
not written. Update when B's tasks are marked passing, not before.

## Session B (reviewed after B1, B2, B3 were marked passing: `44 passed`, `77 passed`)

Reviewed: `app/schedules.py`, `app/routes_schedules.py`, `app/routes_read.py`,
`tests/test_cron.py`, `tests/test_api_read.py`, `tests/test_api_jobs.py`. Read only; I did not
re-run the tests.

No critical or medium correctness issue. Checked and found sound: the tick key is built from the
stored `next_run_at`, never from the current time; `advance` is conditional on the old value, so
a stale or concurrent scheduler cannot advance twice; a crash between insert and advance retries
the same key; an invalid stored template is logged and skipped instead of blocking the queue of
due schedules; "now" always comes from MongoDB; every schedule and job query carries
`tenant_id`; the cursor only narrows `_id` inside the tenant filter, so a foreign cursor exposes
nothing; malformed cursors and ids give 422 and 404. The tests prove what their names say
(concurrent schedulers in 20 rounds, crash-then-retry much later, stale scheduler, 20 concurrent
idempotent posts with exactly one 201, pagination during inserts).

### B1. The three-process cron test can fail when a real minute boundary passes (medium for test stability, verified)

`tests/test_cron.py` `test_three_worker_processes_run_each_due_tick_as_exactly_one_job` uses
`* * * * *` with live workers. After each manual tick the schedule advances to the next real
minute. If the wall clock crosses that minute before the final assertions, the workers fire a
real tick and `count_documents({}) == ticks` sees one job too many. The chance is roughly the
test's duration divided by 60 s per run. `test_schedule_that_missed_many_ticks...` has the same
exposure between its two `run_due_schedules` calls, but the window is milliseconds.

Recommendation: use an expression that cannot fire during the test (for example `0 0 1 1 *`);
the ticks are written by hand anyway, and `advance` then jumps to next year.

### B2. `GET /schedules` re-validates stored templates (low, verified)

`app/routes_schedules.py` `ScheduleOut.job` is typed `JobCreate`, so listing runs `known_type`
on every stored template. If a handler type is later removed from `HANDLERS`, one old schedule
makes the tenant's whole list return 500 (the scheduler itself handles this case correctly by
skipping). An output model without validators, or `dict[str, Any]`, avoids it.

### B3. `/stats` and the `type`-only filter read every job of the tenant (low, verified for `/stats`)

`app/routes_read.py`. `/stats` groups all of the tenant's jobs on each call, and
`GET /jobs?type=x` without `status` walks `list_by_tenant` until it finds `limit + 1` matches.
Both are fine at demo scale and linear in the tenant's history. Either add it to README "Known
limitations" or ask A for a `{tenant_id, type, _id: -1}` index; `/stats` would need counters to
be constant time.

### B4. Two read-then-write sequences (low, not fixed by choice, to be documented; was P2)

`create_schedule` counts then inserts, so concurrent requests can pass the 100-schedule limit;
`set_enabled` reads then updates, so a concurrent toggle can interleave. Neither can create a
duplicate job. A note under Assumptions is enough if not fixed.

### B5. Behaviour to state under Assumptions (docs, open, for A at integration)

- A tick creates a job even if the previous tick's job is still pending or running (no overlap
  rule).
- A schedule disabled just after a worker read it can still produce that one tick's job.
- `PATCH /schedules/{id}` and the `type` filter on `/dlq` are additions beyond the brief.

### Closed

- P1 (template with `run_at`): **verified**. `ScheduleCreate.template_has_no_fixed_time` rejects
  it with 422.
- P3 (due index wiring): still waiting on A; tracked in `COORDINATION.md`.

## Re-review of Session B's fixes and new tests (read only, tests not re-run by me)

B reports `46 passed in 11.08s` for `test_cron.py` and `102 passed, 2 skipped in 21.18s` for the
retry, isolation, read and jobs files.

- B1 **verified**: `add_schedule` defaults to `0 0 1 1 *` and the three-process test uses it, so
  only hand-written ticks can fire. The run dropped from 98 s to 11 s.
- B2 **verified**: `ScheduleOut.job` is `JobTemplateOut`;
  `test_schedule_whose_job_type_was_retired_still_lists_and_skips_its_ticks` covers listing, the
  skipped tick and the advance.
- B3 **verified** for `/stats`: six `count` commands hinted to `list_by_status`. This is an
  index-only count, still linear in the number of jobs per status, which is fine to state as a
  limitation. `list_by_type` now exists in `app/db.py`.
- `ensure_schedule_indexes` is called from `ensure_indexes` and
  `test_startup_index_setup_creates_the_schedule_indexes` proves it.

### B6. Retry tests can lose their 0.6 s lease on a starved machine (low, test stability, open)

`tests/test_retries.py`. The `slow_backoff_queue` fixture inherits `lease_seconds=0.6` from
`fast_settings`. Every claim-then-`fail` pair (lines 86-88, 94-95, 110-112, 129-131, 162-166)
raises `LeaseLost` if the test process is stalled for more than 0.6 s between the two calls; the
containers are CPU-limited and README already lists the short lease as the least stable part of
the suite. Only `test_expired_lease_counts_as_a_failure_and_uses_the_same_backoff` needs a short
lease. Recommendation: give the fixture `lease_seconds=30` and use a short-lease queue in that
one test.

`test_retry_is_never_claimed_before_its_backoff_ends` also assumes less than 0.5 s passes
between `fail` and the immediate `claim` (the shortest jittered delay with base 1 s). Comparing
the stored `available_at` with database time, or a larger base, removes the dependence. The
other assertions are computed from `available_at - updated_at`, both written from the same
`$$NOW`, so they do not depend on timing at all.

### B7. The route-table 401 test cannot pass vacuously, but it can silently skip (low, open)

`tests/test_isolation.py`. A route without the tenant dependency answers 200, 404 or 422 and
fails the test, and the dependency raises before body validation, so each case is a real check.
Two ways it can go quiet instead of failing:

- If `tenant_routes()` returns nothing (for example routes moved under a mounted sub-app, which
  are not `APIRoute` entries of `app.routes`), pytest reports the test as skipped for an empty
  parameter set. A plain test asserting that known pairs such as `("POST", "/jobs")` and
  `("GET", "/stats")` are in `tenant_routes()` closes this.
- The cancel and replay tests un-skip only for `POST /jobs/{id}/cancel` and
  `POST /dlq/{id}/replay`. If A ships them under another path or method they stay skipped for
  good. At integration the full run should show `0 skipped`.

### B8. The skipped tests fix part of A's contract (note for A, open)

`tests/test_isolation.py` lines 242 and 261 expect the owner's cancel and replay to return 200,
on those exact paths. A should either build to that or tell B before the tests un-skip.

## Core review after "DAG landed" (read only; A reports `301 passed in 142.01s`, 0 skipped)

Reviewed: `app/dag.py`, `app/queue.py`, `app/worker.py`, `app/jobs.py`, `app/models.py`,
`app/main.py`, `app/db.py`, and the race tests in `tests/test_dag.py` and
`tests/test_cancel_replay.py`.

Verdict on the four points A asked about: sound, no critical or medium issue in them.

- `JobQueue._transition`: the outcome write and `settle` share one transaction, so a parent can
  never be `succeeded`, `dead` or `canceled` without its children having been resolved or
  cascaded. The fenced filter is evaluated inside the transaction and again on retry.
- `jobs._insert` + `child_count`: the child's transaction writes every parent document, and the
  parent's outcome transaction writes the same document, so whichever commits second gets a
  write conflict and retries with the other's result visible. Neither order can leave the child
  blocked on a finished parent.
- `dag.propagate_failure`: only `blocked` jobs match and a job leaves `blocked` once, so no job
  is visited twice and the walk ends; a job with two failed parents is one document in one
  update.
- Cancel: `pending` and `blocked` jobs are canceled in the request; a `running` job is marked
  and every later write by its worker is rejected; the worker finishes the cancel at its next
  heartbeat, and if the worker is gone, lease recovery turns it into `canceled`, not a retry.

### C1. One tenant can stop cron for every tenant (critical, verified; fixed in commit `00b65ef`, new tests reported failing on the old code)

`JobCreate` now has `depends_on`, and `ScheduleCreate` (`app/routes_schedules.py`) only rejects
`run_at`, so a schedule whose template names a job that does not exist is accepted. When its
tick is due, `create_tick_job` (`app/schedules.py`) calls `create_job`, which raises
`InvalidDependency`. Only pydantic's `ValidationError` is caught there, so `run_due_schedules`
exits before `advance`. `due_schedule` always returns the earliest due enabled schedule, so
every worker hits the same schedule on every maintenance pass and no later schedule of any
tenant fires again.

Second effect, `app/worker.py:59-63`: `recover_expired` follows `run_due_schedules` inside the
same `try` in `_maintain`, so while cron is failing, maintenance never recovers expired leases
and recovery falls back to the main loop between jobs (the R1 problem).

Fix: reject `depends_on` in schedule templates with 422; in `run_due_schedules` catch any
exception per schedule, log it, and still advance or disable that schedule; give cron and
recovery separate `try` blocks in `_maintain`. Test: two due schedules, the older with a bad
stored template; the newer must still create its job and the bad one must not come back as due.
Owners: B (`schedules.py`, `routes_schedules.py`), A (`worker.py`).

Re-review of the fix (uncommitted when read): templates with `depends_on` get 422;
`run_due_schedules` switches a schedule off, conditional on the same `next_run_at`, when
creating its job raises anything but a `PyMongoError`, and carries on; `_maintain` runs cron and
recovery under separate `try` blocks. Behaviour change: a retired job type now switches the
schedule off instead of skipping one tick at a time. Remainder (low): every `PyMongoError` is
re-raised, including a permanent server rejection of one schedule's job, which would still hold
up the schedules behind it.

Remainder closed (verified by reading; B reports `50 passed in 16.60s`): only a
`ConnectionFailure` or an error labelled `TransientTransactionError` / `RetryableWriteError` is
re-raised; anything else switches that schedule off. Tests:
`test_permanent_database_rejection_of_one_tick_switches_only_that_schedule_off`,
`test_lost_database_connection_leaves_the_schedule_on_and_due_for_the_next_pass` (both inject
the error by replacing `schedules.create_job`; not run against the old code).

### C2. A cancel that arrives just before the handler finishes waits for the lease to expire (low, verified; fixed in `00b65ef`: `finish_cancel` after a rejected outcome write)

`app/worker.py:83-86`, `95-115`. If the handler finishes (or times out) between the cancel
request and the next heartbeat, `complete` or `fail` is rejected by `_writable` and raises
`LeaseLost`. `_execute` logs "lease lost" and moves on; the job stays `running` until its lease
ends (30 s by default), and recovery then cancels it with a "lease expired" entry in `errors`
that is not what happened. The final state is right. Calling `finish_cancel` when an outcome
write is rejected (it only matches when `cancel_requested` is set) closes the gap.

### C3. `api` has no restart policy (low, verified; `api` has `restart: unless-stopped`)

`docker-compose.yml`: only `worker` got `restart: unless-stopped`.

### C4. A handler that swallows cancellation blocks its worker (low, kept as a known limitation in README)

`app/worker.py` `_abandon` awaits the task after `cancel()`. A handler that catches
`CancelledError` and keeps going holds the worker in the timeout, cancel and shutdown paths; no
heartbeat is sent, so the job is recovered elsewhere, but that worker claims nothing more until
the handler returns. Worth a line for handler authors next to the idempotency rule.

### C5. Behaviours to document (docs, done by C in README)

- Cancel wins over a handler that already finished its work; side effects are not undone.
- Replaying a dead parent does not revive descendants that were already canceled, and
  `continue` children may already have run.
- `canceled_by` is the direct parent, at every level of a cascade.
- `hold` after a canceled (not dead) parent stays blocked for good; a cascade is one
  transaction; workflows have no idempotency key (A's list).

## Mutation run (test quality), base `a4b5895` + `tests/test_dag_races.py`

Method: a fresh clone in a separate Compose project; for each mutant, a copy of `app/` with one
fault is mounted read-only over `/srv/app` in the tests container and the tests for that area
are run against real MongoDB. Nothing in the repository was mutated. Baseline on unmutated
code: `242 passed`. 20 mutants: 17 caught, 3 survived at `a4b5895`.

Scoring: 17 of 20 is the result for the suite as committed at `a4b5895`, and it is the only
aggregate measured. Tests added afterwards by the other sessions (B's stale-scheduler test, A's
wider wall-clock scan) are noted per mutant below, but the full set of 20 was not re-run
against the later suite, so no improved score is claimed.

| Mutant | Result | Tests that failed |
|--------|--------|-------------------|
| Claim as find-then-update outside the transaction | caught, 20 of 20 rounds | `test_50_concurrent_claimers_claim_every_job_exactly_once` |
| Fenced writes without `available_at > $$NOW` | caught (1 test) | `test_expired_lease_rejects_writes_even_before_anyone_recovers_it` |
| Fenced writes without the token condition | caught (2 tests) | `test_stale_token_is_rejected_while_the_new_owner_is_still_running`, `test_worker_loses_lease_mid_job_and_discards_its_result` |
| Heartbeat does not extend the lease | caught | `test_heartbeat_keeps_the_lease_so_nobody_else_can_claim` |
| Lease end from the worker's wall clock (`time.time_ns()`) | **survived**, `18 passed` | none; see "Clock skew" |
| Idle tenants keep banked credit | caught | `test_idle_tenant_gets_no_burst_when_it_returns` |
| Weights ignored | caught | 1,000-claim share test, exact stride pattern test |
| Delayed job claimable early | caught (3 tests) | `test_delayed_job_is_never_claimed_before_its_run_time`, `test_retry_is_never_claimed_before_its_backoff_ends`, `test_unblocked_child_still_waits_for_its_own_run_at` |
| No jitter | caught, 16 cases | three tests in `test_retries.py` |
| Idempotency index not unique | caught, but only by cron | `test_three_concurrent_schedulers_create_exactly_one_job_per_due_tick` (7 of 20 rounds) |
| Cron advance unconditional | **survived** at `a4b5895`, `50 passed`; since closed by Session B | now `test_stale_scheduler_never_skips_a_due_tick_that_no_worker_has_run_yet` |
| Cron key from current time | caught, 23 cases | four tests in `test_cron.py` |
| Child released one parent early | caught, 85 cases | `test_dag.py` and `test_dag_races.py` |
| Unblock as read-modify-write outside the transaction | caught, 22 cases | `test_parents_finishing_together_unblock_the_child_exactly_once`, `test_cancel_racing_the_unblock_always_ends_canceled_and_never_runnable` |
| Child creation does not write the parent | **survived**, `216 passed` | none; see below |
| Cascade stops after one level | caught, 43 cases | five tests across both DAG files |
| Cancel does not block worker writes | caught | two tests in `test_cancel_replay.py` |
| Replay allowed when not dead | caught, 21 cases | concurrent replay test (all 20 rounds), 409 test |
| `GET /jobs/{id}` ignores tenant | caught | `test_other_tenants_job_gives_the_same_404_as_unknown_and_malformed_ids` |
| Cancel and replay ignore tenant | caught | two tests in `test_isolation.py` |

What the run shows about overlap: the 50-claimer test, the concurrent replay test and the
parents-finishing-together tests fail in most or all rounds when the guard is removed, so their
operations do overlap in the database. No test mocks MongoDB.

### Gaps in the suite as a whole

1. **Child creation racing parent completion is not demonstrated.** With the parent write
   (`child_count`) removed and `settle` no longer gated on it, all 216 DAG cases passed,
   including `test_child_created_while_its_parent_finishes_is_never_left_blocked` and three
   tests in `test_dag_races.py` written for this race. Starting two operations with
   `asyncio.gather` makes the critical interleaving possible, not certain: the child's
   transaction must take its snapshot before the parent's transaction commits, and the parent's
   must not see the child. Here one side can finish before the other reaches that step in every
   round. The protection rests on reasoning (both transactions write the parent document, so
   snapshot isolation forces one to retry), not on an experiment. The mutant was not shown to
   strand a child; that outcome was not reproduced. Closing the gap needs a test that drives
   the two transactions step by step.
2. **Clock skew.** See next section.

### Weak individual tests (the fault is caught elsewhere)

- `test_frozen_worker_is_rejected_after_another_worker_takes_over` (the brief's named fencing
  case) passes without the token condition, because the job is already `succeeded` and
  `status: running` rejects the write. The stale-token test catches the removal.
- `test_same_idempotency_key_sent_20_times_at_once_creates_exactly_one_job` passed all 20 rounds
  with a non-unique index; only the cron concurrency test noticed.
- `test_stale_scheduler_cannot_advance_a_schedule_that_already_moved_on` cannot fail for an
  unconditional advance, because the stale scheduler computes the same next tick. Session B
  found this independently; the condition is required (without it a stale scheduler can skip a
  tick no worker has run), and B's new test detects it.
- `test_parents_finishing_together_unblock_the_child_exactly_once`: its last assertion
  (`stored.get("attempts", 1) == 1`) cannot fail; the assertion before it is the real check.
- Timing: several lease, fencing and cancel tests must complete a few database calls inside a
  0.6 s lease, and `test_job_past_its_time_limit...` asserts under 2 s of wall time. They can
  fail on a starved machine without a fault in the code.

## Clock skew: what is and is not shown

At `a4b5895` a worker that computes lease ends from its own wall clock through `time.time_ns()`
passes every lease, fencing and worker test: the container clock equals the database clock, the
skew test patches only `time.time`, and the source scan was a deny-list that did not name
`time_ns`. Session A has widened the scan; it now matches this mutant (checked by grep, 2 hits).
A scan is still static evidence and still a deny-list.

In-process patching cannot be complete: `time.time` and `time.time_ns` can be patched together,
but `datetime.now()` reads the system clock in C and the type cannot be patched.

Probe, not part of the suite: a real worker process under `libfaketime` (`FAKETIME=+60s` and
`-60s`, `DONT_FAKE_MONOTONIC=1`), which shifts `time.time`, `time.time_ns` and `datetime.now`
by 60 s and leaves `time.monotonic` alone (verified in the child process). The worker runs a
2.5 s `sleep` job with a 1 s lease; the probe samples the job about 24 times while it runs and
requires the lease end to stay within one lease of database time and the job to end
`succeeded` with one attempt.

- Unmutated code: 8 of 8 passes (4 rounds at +60 and -60), about 3.5 s each.
- `time_ns` mutant: fails both. At +60 the lease ends 60.7 to 60.9 s after database time; at
  -60 the lease is already 59 s in the past and the job ends `dead` after 3 attempts.

So the behaviour is correct under a real 60 s skew, by any access path, and the probe tells a
wall-clock implementation from a database-clock one. It is not in the committed suite because
it needs the `libfaketime` package, which is not in the image; adding it is a decision for the
user and Session A. If added, it belongs in the test environment only (a separate build stage
for the `tests` service), not in the API and worker image. Eight passes is a small sample for
calling it stable.

Probe source (`skew_probe.py`, run inside the tests container after
`apt-get install libfaketime`, as `python skew_probe.py 4`):

```python
import asyncio
import glob
import os
import subprocess
import sys
import time
from datetime import timedelta
from uuid import uuid4

sys.path.insert(0, "/srv")

from app.config import Settings  # noqa: E402
from app.db import connect, ensure_indexes  # noqa: E402
from app.seed import upsert_tenant  # noqa: E402
from tests.conftest import add_job, db_now  # noqa: E402

LIB = glob.glob("/usr/lib/*/faketime/libfaketime.so.1")[0]
LEASE = 1.0
SHOW = (
    "import time, datetime;"
    "print(time.time(), time.time_ns() / 1e9, datetime.datetime.now().timestamp(), time.monotonic())"
)


def fake_env(skew: int) -> dict[str, str]:
    return {**os.environ, "LD_PRELOAD": LIB, "FAKETIME": f"{skew:+d}s", "DONT_FAKE_MONOTONIC": "1"}


def clocks_seen(skew: int) -> str:
    real, mono = time.time(), time.monotonic()
    out = subprocess.run([sys.executable, "-c", SHOW], env=fake_env(skew), capture_output=True, text=True)
    wall, wall_ns, dt_now, monotonic = (float(part) for part in out.stdout.split())
    return (
        f"time {wall - real:+.1f} time_ns {wall_ns - real:+.1f} "
        f"datetime.now {dt_now - real:+.1f} monotonic {monotonic - mono:+.1f}"
    )


async def one(skew: int) -> str:
    client = connect(Settings())
    db = client[f"probe_{uuid4().hex[:10]}"]
    await ensure_indexes(db)
    await upsert_tenant(db, "acme", "key-acme", 1)
    job = await add_job(db, type="sleep", payload={"seconds": 2.5})
    env = {
        **fake_env(skew),
        "MONGO_DB": db.name,
        "WORKER_ID": "skewed",
        "LEASE_SECONDS": str(LEASE),
        "HEARTBEAT_SECONDS": "0.3",
        "IDLE_POLL_MIN_SECONDS": "0.02",
        "IDLE_POLL_MAX_SECONDS": "0.05",
    }
    worker = subprocess.Popen([sys.executable, "-m", "app.worker"], env=env, stderr=subprocess.DEVNULL)
    problems: list[str] = []
    samples = 0
    deadline = time.monotonic() + 25
    try:
        while time.monotonic() < deadline:
            doc = await db.jobs.find_one({"_id": job["_id"]})
            now = await db_now(db)
            if doc["status"] == "running":
                samples += 1
                left = doc["available_at"] - now
                if not timedelta(0) < left <= timedelta(seconds=LEASE + 0.3):
                    problems.append(f"lease ends {left.total_seconds():+.1f}s from database now")
            if doc["status"] in ("succeeded", "dead"):
                break
            await asyncio.sleep(0.1)
        doc = await db.jobs.find_one({"_id": job["_id"]})
        if (doc["status"], doc["attempts"], doc["errors"]) != ("succeeded", 1, []):
            problems.append(f"ended {doc['status']} attempts={doc['attempts']} errors={len(doc['errors'])}")
        if samples < 5:
            problems.append(f"only {samples} samples while running")
    finally:
        worker.terminate()
        worker.wait()
        await client.drop_database(db.name)
        await client.close()
    verdict = "PASS" if not problems else "FAIL " + "; ".join(sorted(set(problems))[:3])
    return f"skew {skew:+d}: {verdict} ({samples} samples)"


async def main() -> None:
    for skew in (60, -60):
        print("child clocks at", f"{skew:+d}:", clocks_seen(skew), flush=True)
    for round_number in range(int(sys.argv[1])):
        for skew in (60, -60):
            started = time.monotonic()
            print(round_number, await one(skew), f"{time.monotonic() - started:.1f}s", flush=True)


asyncio.run(main())
```

## Git

Commits and pushes belong to Session A (user decision). Checked after A's push: commits on
`main`, six at the time of that check (`d81abd6` chore, `2c815f3` feat, `c83d7f0` test, `7b6f2a3` bug, `acb78e3` test, `00b65ef` bug), all by
the user's git identity, no AI trailers, `origin` private, no `.env` or cache files tracked. The
user chose combined commits over reconstructed intermediate versions, so the nine-way split in
`COORDINATION.md` was not used. The documents are not committed yet.
