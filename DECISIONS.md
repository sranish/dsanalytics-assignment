# Decisions

Technical decisions, what was rejected, design corrections made before implementation, bugs
found during it, and what the AI got wrong.

## Stack

- **PyMongo async, not Motor.** Motor is deprecated in favour of PyMongo's native async API.
  Heartbeats and the handler share one event loop, so a handler that blocks the loop also blocks
  its own heartbeat. The lease then expires and the job is recovered elsewhere, which is the safe
  outcome.
- **Single-node replica set.** Needed for transactions. Transactions are used where more than
  one document must change together: the fair claim, every job outcome (complete, fail,
  release, lease recovery, cancel) with its fan-out to children, child creation, and workflow
  creation. The heartbeat is the one worker write outside a transaction.
- **Compound index, not per-worker heaps.** Three heaps would need cross-process invalidation.

## Time

- Every lease decision uses the database clock (`$$NOW`). The worker's wall clock is never read.
- The claim transaction reads `$$NOW` in the same query that lists tenants and passes it to the
  job filter as a literal, so the filter is a plain range on the index.
- The worker uses `time.monotonic()` only to measure durations: handler timeout, shutdown grace,
  and how long it has gone without a successful renewal.
- `run_at` and `created_at` are also set from `$$NOW` at insert, so a delayed job is measured on
  the same clock that later decides whether it is ready.

## Job timing fields

- `run_at` is the client's scheduled time and never changes.
- `available_at` is the next moment the queue may act on the job: `run_at` while first pending,
  the retry time after a failure, the lease end while running.

## Claim

- One transaction: list tenants by `vtime`, `findOneAndUpdate` the first ready job
  (status, token + 1, attempts + 1, lease end), charge that tenant one stride, lift skipped idle
  tenants to the served tenant's `vtime`.
- The job claim itself is a single `findOneAndUpdate`; there is no read-then-update.
- Index `claim_next`: `{tenant_id, status, priority: -1, available_at: 1}`. `explain()` shows
  `IXSCAN` with no sort stage.

### Rejected: charge the tenant and claim the job as two separate operations

See "AI-Assisted Design Corrections", correction 1, for the proposal, the failure and the
decision.

Cost accepted: claims serialise on the tenant document and conflicting transactions retry.
Measured: 50 concurrent claimers over 60 jobs, 20 rounds, all pass.

### Retries and lost replies

Checked against the driver's retry loop (pymongo 4.20.2) and `tests/test_claim_retry.py`:

- A write conflict reruns the whole claim function from a fresh read. The tenant charge comes
  after the job claim, so a conflicted attempt never reaches it.
- A commit whose reply is lost is retried as a commit only; the claim function runs once, one
  job is claimed and the tenant is charged once.
- If the outcome is never learned, the job stays `running` under a worker that holds no token,
  the lease expires, and recovery returns it with one attempt used. The tenant is charged per
  claim, so it pays for the claim nobody ran.
- Consequence accepted: a job with `max_attempts` 1 orphaned this way ends `dead` without
  running.

## Lease expiry and fencing

- Recovery and claiming are separate steps, told apart by status. Each worker loop first recovers
  `running` jobs whose lease has ended (append a "lease expired" error, then `pending` with
  backoff, or `dead` if attempts are used up), then claims `pending` jobs. Recovery does not
  change the token, charge fairness or run anything. It is part of every worker's loop, so it
  works with one worker alive and needs no cleanup job.
- Every worker write filters on `_id`, `fencing_token`, `status: running` **and**
  `available_at > $$NOW`. The last condition rejects a worker whose lease has ended even if
  nobody has recovered the job yet.
- Failure and recovery share one update pipeline, so the retry-or-dead rule and the backoff
  formula exist once.
- Backoff jitter is drawn in Python and passed in as a table of delays per attempt. A delay is a
  duration, not a clock reading, so it does not depend on the worker's clock.

## Worker shutdown

- On `SIGTERM` the worker stops claiming and finishes its current job. If the job is still
  running after `SHUTDOWN_GRACE_SECONDS`, it cancels the handler and releases the lease
  (back to `pending`; that attempt is given back, the token still grows).

## DAG, cancel and replay

- Every job outcome (succeed, fail, lease recovery, cancel) is one transaction: a fenced
  `findOneAndUpdate` on the job, then the fan-out to its children. Heartbeats stay outside
  transactions.
- Creating a child writes each parent (`child_count`) in the same transaction, so it conflicts
  with the parent's completion instead of racing it. Race tests run 20 rounds and pass, but a
  mutation check showed they do not force the critical ordering; see design correction 3.
- A finishing parent removes itself from the child's `waiting_on` and flips `blocked` to
  `pending` in one update; two parents finishing together conflict on the child and one retries.
- Cancel of a running job sets `cancel_requested`. From that moment `complete`, `fail` and
  `release` are rejected; the heartbeat still succeeds so the worker can see the flag, stop the
  handler and write `canceled`. If the worker is gone, lease recovery writes `canceled`.
- A child whose parent has already failed when it is created follows its policy immediately.
- `hold` after a parent is canceled (not dead) stays blocked for good, since a canceled job
  cannot be replayed. Accepted.
- Replay resets `attempts` to 0 and keeps errors and the fencing token. A second replay finds
  the job no longer `dead` and returns 409, so repeats create no extra work.

## Cron

- The job's unique key is `cron:{schedule_id}:{stored next_run_at}`, never a tick derived from
  the current time. Jobs are never deleted and replay reuses the same document, so the key
  survives both. Built by Session B.
- Cron and lease recovery run in a background task in each worker, so a busy worker still
  fires ticks and recovers leases.

## Indexes and stride scale

- `claim_next` is partial on `status: "pending"` and `recover_expired` on `status: "running"`,
  so index size follows live work, not history.
- `STRIDE_SCALE` is 2,520,000 (1000 x lcm of 1..10). The first value, 1,000,000, gave weight 3 a
  stride of 333,333, which let that tenant win one extra claim at the start.
- Cron dedup reuses the idempotency index with key `cron:{schedule_id}:{tick}`. The API rejects
  client keys with that prefix.

## Resources and parallel work

- Every container has CPU and memory limits; MongoDB's cache is capped at 0.25 GB.
- Heavy Docker commands go through `make`, which holds a `flock` lock so two sessions queue.
- A second AI session builds API tests, read endpoints and cron in its own files. Ownership and
  interfaces are in `COORDINATION.md`. Session A integrates and runs the full suite.

## Review by the second session

Session B reviewed Session A's files and reported 11 points. Accepted and fixed, each with a test
unless noted:

- Handler time limit was only checked once per heartbeat interval. The wait is now the smaller of
  the heartbeat interval and the time left.
- `release` on the last attempt left `attempts == max_attempts`, so the next claim went past the
  maximum. Release now gives the attempt back.
- A result BSON cannot encode, or an unknown job type, raised out of the worker loop and ended
  the process. Both now fail the job permanently.
- `delay_seconds` and `timeout_seconds` had no upper bound; a huge delay overflowed and returned
  a non-JSON 500. Both are bounded, and unexpected errors use the common error format (no test
  yet for the 500 handler).
- Payload size was measured with spaces; it is now measured compact.
- The clock-skew test could not fail for `datetime.now()`. Added a source scan test.
- A tenant created later started at `vtime` 0 and got a burst. It now starts at the highest
  existing `vtime`.
- Compose project name is pinned so the documented `docker kill` name is stable.

Not changed: the claim still probes idle tenants on every claim (documented as O(T)); request
bodies are not size-limited before parsing.

## Bugs found, fixes and evidence

"Failed before" means the regression test was run against the old code and failed. Where that
was not done, the row says so.

| # | Bug | Found by | Fix | Regression test | Failed before? |
|---|-----|----------|-----|-----------------|----------------|
| 1 | MongoDB aborted with "Too many open files" during a combined test run; 47 tests errored in setup | test run | `nofile` 64000 on the Mongo service | none (infrastructure); the same run went from `1 failed, 2 passed, 47 errors` to `49 passed`, and the full suite passes with about 9,800 files open | n/a |
| 2 | One schedule whose template cannot produce a job stopped cron for every tenant, and with it background lease recovery | Session C, reading | templates with `depends_on` rejected; a schedule that cannot create its job is switched off and the loop moves on; only lost connections and transient database errors are re-raised; cron and recovery fail independently in the worker | `test_cron.py::test_schedule_that_cannot_create_its_job_never_blocks_other_tenants_schedules`, `::test_schedule_whose_job_type_was_retired_still_lists_and_is_switched_off`, the `template-depends-on` 422 case; `test_worker.py::test_failing_cron_does_not_stop_background_lease_recovery` | yes, all four |
| 3 | Handler time limit was only checked once per heartbeat interval | Session B, reading | wait for the smaller of heartbeat interval and time left | `test_worker.py::test_job_past_its_time_limit_is_failed_without_waiting_for_a_heartbeat` | not checked |
| 4 | Releasing a lease on the last attempt let the next claim exceed `max_attempts` | Session B, reading | release gives the attempt back | `test_worker.py::test_release_gives_the_attempt_back_so_the_last_attempt_is_not_lost` | not checked |
| 5 | A handler result BSON cannot encode, or an unknown job type, ended the worker process | Session B, reading | fail the job permanently; the loop also catches unexpected errors | `test_worker.py::test_result_that_cannot_be_stored_...`, `::test_unknown_job_type_is_dead_...` | not checked |
| 6 | `delay_seconds` and `timeout_seconds` had no upper bound; a huge delay overflowed and returned a non-JSON 500 | Session B, reading | bounds on both; common error format for 500 | Session B's 422 cases in `test_api_jobs.py` | not checked |
| 7 | Payloads nested very deeply, with NUL in a key, or with integers over 64 bits could reach the BSON layer | Session C, reading (unverified) | validation returns 422 | `test_validation.py` (9 cases) | not checked; the original failure was never reproduced |
| 8 | Heartbeat equal to or longer than the lease was accepted | Session C, reading | settings refuse to load | `test_validation.py::test_heartbeat_not_shorter_than_the_lease_is_refused_at_startup` | not checked |
| 9 | Cron and lease recovery only ran between jobs, so busy workers dropped ticks | Session C, reading | background task in each worker | covered indirectly by row 2's test; no test runs cron while a job executes | no |
| 10 | Shutdown grace was measured from the first heartbeat after `SIGTERM`, and could meet Compose's kill | Session C, reading | measure from the signal; stop grace 45 s | none | no |
| 11 | A tenant created later started at `vtime` 0 and got a burst | Session B, reading | start at the highest existing `vtime` | `test_fairness.py::test_tenant_added_later_starts_level_with_the_others` | not checked |
| 12 | Stride scale 1,000,000 does not divide by 3; the weight-3 tenant won one extra claim | writing the worked example | scale 2,520,000 | `test_fairness.py::test_backlogged_tenants_follow_the_exact_stride_pattern` | not checked |
| 13 | Clock-skew test could not fail for code that used `datetime.now()` | Session B, reading | source scan test added | `test_worker.py::test_application_code_never_reads_the_wall_clock` | n/a (test bug) |
| 14 | 404 handler was registered for `LookupError`, which would have turned any internal `KeyError` into "job not found" | Session A, re-reading before the first run | dedicated `NotFound` exception | none | no |
| 15 | First draft of the topological sort contained leftover broken lines | Session A, before the first run | rewritten; checked by hand on 5 graphs, then by `test_dag.py` | `test_dag.py` loop cases | n/a (never ran) |
| 16 | Two sessions each added the same `ulimits` key, leaving the Compose file unparseable for a few minutes and breaking another session's run | Compose parse error | duplicate removed; file ownership rule restated | none | n/a |
| 17 | The 401 test walked `app.routes`, which omits routers added with `include_router`, so it silently covered only part of the API | Session B | reads the OpenAPI paths instead | `test_isolation.py` | n/a (test bug) |
| 19 | A cancel arriving just before the handler finished was rejected as a lost lease, so the job waited for lease expiry and gained a misleading "lease expired" error | Session C, reading | worker finishes the cancel when an outcome write is rejected | `test_cancel_replay.py::test_cancel_arriving_just_before_the_handler_finishes_ends_canceled_at_once` | yes |
| 20 | The API container had no restart policy | Session C, reading | `restart: unless-stopped` | none | no |
| 21 | After an outage, a worker that stalled between reading a due schedule and advancing it set a next tick that was already past, so one pass created two catch-up jobs (brief: at most one) | Session B, crash-consistency review asked for by the user | `advance` reads database time again just before computing the next tick | `test_cron.py::test_outage_gives_one_catch_up_job_even_when_the_worker_stalls_mid_tick[stalled-10-minutes]` | yes: `assert 2 == 1` against the previous `app/schedules.py`, checked by Session B and again by Session A with the old file mounted over the new one (`1 failed, 2 passed`); `3 passed` on the fix |
| 18 | A cron test used `* * * * *` with live workers and would fail if a minute boundary fell inside it | Session C, reading | yearly expression | `test_cron.py` | n/a (test bug) |

## Verification from a clean checkout

Done twice, each time from a fresh `git clone` of the remote into an empty directory with no
`.env`, under a separate Compose project name so it shared nothing with the working copy.

| | First run | Final run |
|---|-----------|-----------|
| Commit | `b1a34e7` | `ad21fb1` |
| `docker compose up --build -d --wait` | MongoDB healthy, seed exited 0, API healthy, 3 workers | same |
| Seed | 3 tenants; second run leaves 3; keys stored as 64-character hashes | 3 tenants |
| Runs as | non-root `scheduler` | non-root `scheduler` |
| Job created with a README demo key | `succeeded`, attempts 1 | `succeeded`, attempts 1 |
| `docker compose run --rm tests` | `319 passed in 132.46s` | `524 passed in 277.48s` |
| Workers after the suite | 3 running | 3 running |

The final run covers every test file in the repository (17). Its first build attempt failed on
a DNS timeout reaching the image registry and succeeded on retry; nothing in the repository
changed between the two attempts.

Not covered by these runs: the documented `docker kill` command (exercised by
`scripts/demo.py` on the working copy; screenshots in `docs/demo/`), and a machine with no
cached base images.

## Mutation check of the fairness tests

Question: would `tests/test_fairness_dynamic.py` notice if the scheduler were wrong, or does it
only pass because it is weak? To answer it, the claim step was deliberately broken in two
ways and the same tests were run against each broken version.

### Method

- A temporary test file imported every test from `tests/test_fairness_dynamic.py` and added an
  autouse fixture, parametrized over the two broken versions, that monkeypatched
  `JobQueue._claim` for the duration of each test. MongoDB stayed real; nothing else changed.
- `app/queue.py` was never edited. After the run the temporary file was deleted, the test
  image was rebuilt without it, and `app/queue.py` was checked to be byte-identical to the
  committed version (`git diff --quiet HEAD -- app/` and matching blob hash).

### The two broken versions

1. **Banked credit.** Same stride claim, but tenants that are skipped because they have no
   ready job are no longer lifted to the served tenant's `vtime`. An idle tenant keeps its old,
   low `vtime` and, when it returns, is served repeatedly until it catches up.
2. **Priority before fairness.** Claim the highest-priority ready job across all tenants, then
   charge that job's tenant. Tenant `vtime` still moves, but it no longer decides who runs.

### Results

`tests/test_fairness_dynamic.py` has 8 test functions. One of them,
`test_tenant_joining_while_3_workers_claim_concurrently_gets_its_share_and_no_burst`, runs 5
rounds, so a normal run has 7 + 5 = **12 test cases** (`12 passed in 49.58s`). The mutation run
ran every case once per broken version: 12 x 2 = **24 cases**, `21 failed, 3 passed in 77.45s`.

| Test function (cases) | Correct scheduler | Banked credit | Priority before fairness |
|---|---|---|---|
| weight 3 tenant returning from idle with 1000 urgent jobs (1) | pass | **fail** | **fail** |
| how long a tenant was idle does not change what it gets (1) | pass | **fail** | **fail** |
| tenant that keeps going idle and returning (1) | pass | **fail** | **fail** |
| jobs waiting for their run time earn no credit (1) | pass | **fail** | **fail** |
| tenant joining while 3 workers claim concurrently (5) | pass | **fail** x5 | **fail** x5 |
| priority 9 jobs of a weight 1 tenant vs a weight 3 tenant (1) | pass | pass | **fail** |
| mixed priorities order jobs inside each tenant (1) | pass | pass | **fail** |
| urgent burst mid stream runs first inside its tenant (1) | pass | pass | **fail** |
| **Cases failed** | 0 of 12 | 9 of 12 | 12 of 12 |

The 3 cases that pass under "banked credit" are the three priority tests. They involve no idle
tenant, so the lift step never matters to them, and passing is the expected result, not a gap:
each broken version is caught by every test aimed at the property it breaks, and the five
idle-return functions catch banked credit while the three priority functions catch priority
bypass.

### Limits

- Two hand-written mutants, not a mutation-testing tool; other bugs (for example a wrong
  stride for one weight) are covered by `test_fairness.py`, not by this check.
- The check is not part of the suite; it was run once, on 2026-12-06, and is reproducible from
  this description.

## Mutation check of the cron crash tests

Run by Session B with the same method as the fairness check (temporary test file, real MongoDB,
`app/` not edited, file deleted afterwards). 7 crash-consistency tests, 2 broken versions, 14
cases: `7 failed, 7 passed`.

| Broken version | Caught by | Not caught by |
|----------------|-----------|---------------|
| Job key derived from the current time, not the stored tick | 6 of 7 tests | `test_stale_scheduler_cannot_advance_a_schedule_that_already_moved_on`, which checks the advance, not the key |
| `advance` without the condition on the old tick | 1 of 7: `test_stale_scheduler_never_skips_a_due_tick_that_no_worker_has_run_yet` | the other 6: the job key already prevents duplicates, and their yearly cron makes a stale advance write the same value |

The second row was `0 of 6` on the first run. That gap is why
`test_stale_scheduler_never_skips_a_due_tick_that_no_worker_has_run_yet` was added: without the
condition a stale worker jumps past a due tick nobody has run, and that tick is lost.

## Mutation check of the core guarantees

Run by Session C from a fresh clone of `a4b5895` plus `tests/test_dag_races.py`, in a separate
Compose project, with a mutated copy of `app/` mounted over the real one in the tests container.
The working tree was never changed and no mutant code is in the repository. Baseline on
unmutated code: `242 passed`.

**Score: 17 of 20 mutants detected by the suite as committed at `a4b5895`.** That is the only
aggregate that was measured. The full set was not re-run against the later suite, so no
improved total is claimed; later changes are listed per mutant below the table.

| Mutant | Result | Tests that failed |
|--------|--------|-------------------|
| Claim as find-then-update outside the transaction | caught, `20 failed, 3 passed` | `test_50_concurrent_claimers_claim_every_job_exactly_once`, all 20 rounds |
| Worker writes without `available_at > $$NOW` | caught, `1 failed, 17 passed` | `test_leases.py::test_expired_lease_rejects_writes_even_before_anyone_recovers_it`, and only that one |
| Worker writes without the `fencing_token` condition | caught, `2 failed, 16 passed` | `test_stale_token_is_rejected_while_the_new_owner_is_still_running`, `test_worker_loses_lease_mid_job_and_discards_its_result` |
| Heartbeat does not extend the lease | caught, `1 failed, 33 passed` | `test_heartbeat_keeps_the_lease_so_nobody_else_can_claim` |
| Idle tenants keep banked credit | caught, `1 failed, 6 passed` | `test_idle_tenant_gets_no_burst_when_it_returns` |
| Weights ignored | caught, `2 failed, 5 passed` | the 1,000-claim share test and the exact stride pattern test |
| Delayed job claimable early | caught, `3 failed, 94 passed` | `test_delayed_job_is_never_claimed_before_its_run_time`, `test_retry_is_never_claimed_before_its_backoff_ends`, `test_unblocked_child_still_waits_for_its_own_run_at` |
| No jitter in backoff | caught, `16 failed, 5 passed` | `test_retries.py` |
| Idempotency index not unique | caught, `7 failed, 90 passed` | `test_three_concurrent_schedulers_create_exactly_one_job_per_due_tick` |
| Cron job key from the current time | caught, `23 failed, 27 passed` | `test_cron.py` |
| Child released one parent early | caught, `85 failed, 131 passed` | `test_dag.py`, `test_dag_races.py` |
| Unblock as read-modify-write outside the transaction | caught, `22 failed, 194 passed` | `test_parents_finishing_together_unblock_the_child_exactly_once`, `test_cancel_racing_the_unblock_always_ends_canceled_and_never_runnable` |
| Cascade stops after one level | caught, `43 failed, 173 passed` | `test_dag.py`, `test_dag_races.py` |
| Cancel does not block worker writes | caught, `2 failed, 26 passed` | `test_cancel_replay.py` |
| Replay allowed when not dead | caught, `21 failed, 7 passed` | `test_cancel_replay.py` |
| Reads ignore the tenant | caught, `1 failed, 74 passed` | isolation tests |
| Cancel and replay ignore the tenant | caught, `2 failed, 54 passed` | isolation tests |
| Cron advance without the old-tick condition | **survived**, `50 passed` | none at `a4b5895` |
| Child creation does not conflict with the parent (`child_count` increment made a no-op, fan-out no longer gated on `child_count`) | **survived**, `216 passed`, 0 failures in any of 20 rounds | none |
| Lease end taken from the worker's wall clock (`time.time_ns()`) | **survived**, `18 passed` | none at `a4b5895` |

Later improvements, each checked for its own mutant only, by the session named:

- **Cron advance without the old-tick condition.** Session B added
  `test_stale_scheduler_never_skips_a_due_tick_that_no_worker_has_run_yet`, which fails for this
  mutant in Session B's own check (see the cron section above). The condition is required, not
  defence in depth: without it a stale scheduler can skip a tick nobody has run.
- **Lease end from `time.time_ns()`.** Session A widened the source scan and the skew test; the
  same mutant then failed 3 of 18 tests in Session A's run. A different clock source still
  passes; see the next section.
- **Child creation not conflicting with the parent.** Still undetected; see design correction 3.

Individual tests that turned out weaker than their names, where the fault is still caught by
another test (not gaps in the suite):

- `test_frozen_worker_is_rejected_after_another_worker_takes_over`, the fencing case named in
  the brief, passes without the token condition: by then the job is `succeeded` and the status
  condition rejects the write. The token is proven by
  `test_stale_token_is_rejected_while_the_new_owner_is_still_running`.
- `test_same_idempotency_key_sent_20_times_at_once_creates_exactly_one_job` passed all 20
  rounds with a non-unique index; only the cron concurrency test caught that mutant, in 7 of
  its 20 rounds.
- `test_stale_scheduler_cannot_advance_a_schedule_that_already_moved_on` cannot fail for an
  unconditional advance; Session B's new test covers it.
- The last assertion of `test_parents_finishing_together_unblock_the_child_exactly_once` cannot
  fail; its other assertions can.
- Tests on a 0.6 s lease and the under-2-seconds assertion in the time-limit test could fail on
  a starved machine. They have not failed in any run.

Design correction 2 rests on one test: remove the lease check and only
`test_expired_lease_rejects_writes_even_before_anyone_recovers_it` fails.

## Clock-skew test coverage gap

This is a weakness that was found in how the database-time rule was verified. It is not a bug
found in the scheduler: the committed code takes every lease time from `$$NOW`, and the mutants
below were never part of it.

### What was found

Session C replaced, in a copy of `app/queue.py`, both places that set the lease end (claim and
heartbeat). Instead of `$$NOW + lease` the copy wrote `time.time_ns()` on the worker plus the
lease, so lease ends came from the worker's own clock. That breaks the requirement that all
lease decisions use the database's time.

All 18 tests that should have objected passed: `test_leases.py` (6 cases, including the two
clock-skew cases), `test_worker.py` (9, including the source scan) and `test_fencing.py` (3).
Session C: `18 passed in 12.60s`. Reproduced by Session A against the committed tests:
`18 passed in 11.92s`.

### Why the tests did not notice

1. **The clocks agree in the test environment.** The test process and MongoDB run on one
   machine, so a lease computed from the wrong clock still has the right value.
2. **The clock-skew test shifted one function.** It patched `time.time`. The mutant called
   `time.time_ns`, which was not shifted, so the "skewed worker" saw the true time.
3. **The source scan was a short deny-list.** It looked for `datetime.now`, `utcnow`,
   `time.time(` and `date.today`. `time_ns` and `datetime.fromtimestamp` match none of them.

### Two kinds of check, and what each can show

- **Static source check** (`test_worker.py::test_application_code_never_reads_the_wall_clock`):
  searches `app/` for known wall-clock calls. It cannot run code, so it only finds spellings it
  was told about.
- **Behavioural clock-skew test**
  (`test_leases.py::test_worker_clock_60s_wrong_still_follows_database_lease_times`): shifts the
  clock the process sees by 60 seconds each way and compares stored lease times with database
  time. It only shifts the functions it patches.

### What was changed

- The scan now also matches `time_ns`, `localtime`, `gmtime`, `ctime(` and `.today(`.
- The skew test now shifts `time.time`, `time.time_ns`, and the `datetime` class that
  `app/queue.py` sees, so `datetime.now()` in that module is shifted as well.

No application code changed.

### Before and after, same mutant

| Run | Tests | Result |
|-----|-------|--------|
| `time_ns` mutant, tests as committed | 18 | `18 passed` (mutant survives) |
| `time_ns` mutant, improved tests | 18 | `3 failed, 15 passed`: both skew cases and the scan |
| Unmutated code, improved tests | 18 | `18 passed` |
| A second mutant using `time.clock_gettime(0)`, improved tests | 18 | `18 passed` (mutant survives) |

### What remains open

The gap is narrower, not closed. The last row is the evidence: a wall-clock source that is
neither in the scan's list nor among the patched functions still passes every test.

- The scan remains a deny-list. An allow-list (in `app/`, only `time.monotonic` from the `time`
  module) would be tighter, but it is still a static check.
- In-process patching cannot be complete. Python's `datetime.now()` reads the system clock in C
  and the built-in type cannot be patched; the test covers it only inside `app/queue.py` by
  swapping the name that module imported.
- The only check that does not depend on how the code reads the clock is to run a real worker
  process with its system clock shifted. Session C did this once, outside the suite, with
  `libfaketime` (+60 s and -60 s; wall clock shifted, monotonic clock left alone) on a 2.5 s job
  with a 1 s lease. Unmutated code passed 8 of 8 runs (4 rounds, both directions). The
  `time_ns` mutant failed both directions: at +60 s the lease ended about 60.8 s after database
  time, and at -60 s the lease was 59 s in the past and the job ended `dead` after 3 attempts.
  So the probe separates a correct implementation from one that reads the worker's clock. It
  is not in the committed suite: it needs an extra package in the test image, and 8 passes is
  a small sample. Its source and results are in `REVIEW.md`.

What supports "the worker's clock is never used" today: reading the code, the scan, the skew
test for the functions it shifts, and one manual run of the probe above. In the automated
suite the gap is narrower but still open.

## AI-Assisted Design Corrections

Two different things are kept apart in this file:

- **Architectural corrections made before implementation** (this section). The design was
  changed in discussion, before the code for it existed, so there was never a failing build of
  the rejected version.
- **Bugs discovered during implementation and review** ("Bugs found, fixes and evidence"
  above). Those existed in code and were fixed.

Attribution was checked against the conversation history of the core session. "User" is the
candidate; "Claude" is the AI assistant.

### Correction 1: atomic fairness accounting

- **Original proposal (Claude).** Two separate atomic operations: charge the lowest-`vtime`
  tenant, then claim one of its jobs; if the claim finds nothing, refund the charge and clamp
  the tenant to the frontier. Claude described a crash between the two as "fairness drift, not
  a correctness bug".
- **Challenge (user).** Two questions: what happens if a worker crashes after charging a tenant
  but before claiming, and whether another worker updating the same tenant's `vtime` before the
  refund could interfere with that worker's accounting. The user also set the priority:
  correctness over transaction overhead unless the two-step version could be shown safe, with
  only three workers in play.
- **Analysis (Claude, in answer).** Both concerns hold. A crash leaves the tenant overcharged
  for good. For the interleaving Claude worked out a concrete case: tenant A idle at low
  `vtime`; W1 and W2 both charge A and miss; W2 refunds and clamps A to frontier `f`; a job
  arrives and W3 charges A to `f + s` and runs it; W1's late refund computes
  `max(f + s - s, f) = f`, erasing W3's legitimate charge. The error is bounded at one stride
  per race, but bounded drift is not correct accounting.
- **Adopted (decided together, on the user's priority).** One transaction per claim: read
  tenants by `vtime`, claim the first ready job with a single `findOneAndUpdate`, charge that
  tenant, lift skipped idle tenants. The charge exists if and only if the claim committed, and
  there is no refund path. Heartbeats stay outside transactions, at the user's request.
- **Code.** `app/queue.py:48` (`JobQueue._claim`), charge at `app/queue.py:82`, transaction
  wrapper `app/db.py:31`.
- **Evidence.** The rejected version was never built, so no test shows it failing. What is
  tested is the adopted one: `test_claiming.py::test_50_concurrent_claimers_claim_every_job_exactly_once`
  (20 rounds), `test_claim_retry.py::test_two_workers_racing_for_one_job_claim_it_once_and_charge_the_tenant_once`
  (20 rounds, `vtime` equals exactly one stride), `::test_lost_commit_reply_retries_the_commit_only_and_claims_and_charges_once`,
  and the share tests in `test_fairness.py` and `test_fairness_dynamic.py`. The mutation check
  above shows those fairness tests fail when the accounting is wrong.
- **Cost.** Claims serialise on tenant documents; see "Known limitations" in `README.md`.

### Correction 2: fencing before reclamation

- **Original statement (Claude).** "The zombie is fenced either way, because its writes require
  `running` plus its token." The proposed write filter was `_id`, `fencing_token`, `status`.
- **Challenge (user).** That is not enough: a worker can lose its lease before anyone reclaims
  the job, and in that window its token and the `running` status still match. Lease expiry has
  to be checked against database time on every worker write, even before recovery happens.
  This correction is the user's; Claude had not seen the gap.
- **Adopted.** Every worker write (heartbeat, complete, fail, release, finish-cancel) filters on
  `_id`, `fencing_token`, `status: "running"` and `available_at > $$NOW`, in the same operation
  that writes.
- **Code.** `app/queue.py:176` (`JobQueue._owned`), used by `_writable` at `app/queue.py:185`.
- **Evidence.** `test_leases.py::test_expired_lease_rejects_writes_even_before_anyone_recovers_it`
  lets the lease run out with no other worker involved and shows heartbeat and complete are
  rejected while the job is still `running` with the same token. In the mutation check, removing
  the lease condition made exactly this test fail (`1 failed, 17 passed`); no other test
  notices.
  `test_fencing.py::test_frozen_worker_is_rejected_after_another_worker_takes_over` covers the
  case after reclamation.

### Correction 3: concurrent dependency creation

- **Starting point.** Claude's design had a finishing parent update its children, and said
  nothing about a child being created at that moment.
- **Challenge (user).** How is a parent finishing while a child is being created handled?
- **Analysis (Claude, in answer).** The race is real: the API reads the parent as `running`,
  the parent finishes and fans out to no children, then the child is inserted `blocked` and
  stays blocked for good. Reading the parent inside a transaction does not help, because a read
  does not conflict with the parent's completion.
- **Adopted (proposed by Claude, approved by the user).** Creating a child also writes each
  parent (`child_count`) in the same transaction. Completion writes the parent too, so the two
  transactions conflict and one retries with the other's result visible: either the fan-out
  finds the child, or creation sees the parent's final state and applies it.
- **Code.** `app/jobs.py:90` (`_insert`), parent write at `app/jobs.py:122`; completion and
  fan-out in one transaction at `app/queue.py:158` (`_transition`) and `app/dag.py:57`
  (`settle`).
- **Evidence, and its limit.** Two tests run creation and completion concurrently:
  `test_dag.py::test_child_created_while_its_parent_finishes_is_never_left_blocked` (20 rounds)
  and `test_dag_races.py::test_child_created_while_its_parent_dies_follows_its_policy_and_is_never_stranded`
  (20 rounds for each of the three policies). Both pass. But in Session C's mutation check,
  taking away the conflict (the `child_count` increment made a no-op, with the fan-out no longer
  gated on `child_count` so that nothing else changed) left all 216 DAG cases passing
  (`test_dag.py` plus `test_dag_races.py`), with no failure in any of the 20 rounds of the tests
  written for this race. Starting two operations with `asyncio.gather` makes the critical
  ordering possible, not guaranteed: the child's transaction has to take its snapshot before
  the parent commits, and the parent's must not see the child. One side finished first in every
  round. A stranded child was not reproduced with the mutant either, so the mutant is not shown
  to fail; it is only shown not to be detected.
- **What that means.** The protection is supported by reasoning about transaction conflicts:
  both transactions write the parent document, so MongoDB aborts one and it retries. It is not
  demonstrated by a test that fails when the protection is removed. This is a gap in the tests.
  It is not evidence of a defect: the committed code has the parent write, and no run has
  produced a stranded child. A deterministic test would have to step the two transactions by
  hand; it was not written.

### Other design points that came from the user's questions

Decided in the same discussions, before the code existed. Detail is in the section named.

| User's point | What it settled | Recorded in |
|--------------|-----------------|-------------|
| Expired leases must respect backoff, so recovering a job and claiming it cannot be one step | recovery and claim split by status | "Lease expiry and fencing" |
| Keep the original scheduled time | `run_at` separate from `available_at` | "Job timing fields" |
| Cron: a crash after inserting the job, and deleting or replaying a generated job, must not break deduplication | key taken from the stored tick; jobs never deleted | "Cron" |
| Two parents finishing together must not leave the child blocked | unblock is one atomic update per child; conflicting transactions retry | "DAG, cancel and replay" |

Raised after the build, answered with tests and document changes, not design changes:

| User's question | Outcome | Recorded in |
|-----------------|---------|-------------|
| Can a transaction retry claim a second job or charge twice when a commit reply is lost? | no; tested, and the one-attempt edge case documented | "Retries and lost replies" |
| Does the claim index really give a logarithmic lookup? | cost restated as up to one seek per distinct priority; worst cases measured | `DSA.md` 6.1; item 9 below |

## What the AI got wrong

1. Proposed the two-operation fairness update and called a crash "fairness drift, not a
   correctness bug". See correction 1 above.
2. Proposed folding expired-lease reclaim into the claim query. That would have re-run the job
   immediately and skipped backoff. Split into recover then claim.
3. Said a zombie was fenced by `status` and token alone. See correction 2 above.
4. Proposed overloading one `available_at` field for the scheduled time too, which would have
   lost the original `run_at` on the first retry.
5. Wrote a worker that a single unencodable handler result would have killed, and a time limit
   that could overrun by a full heartbeat interval. Found by the second session's review.
6. Wrote a clock-skew test that could not fail. Found by the second session's review.
7. Picked a stride scale (1,000,000) that does not divide by 3, giving the weight-3 tenant one
   extra claim. Found while writing the worked example by hand.
8. Left `recover_expired` in the same `try` as the cron call, so a failing schedule also stopped
   background lease recovery. Found by the third session's review.
9. Described a claim probe as a single logarithmic index lookup. It is up to one seek per
   distinct priority value (11 keys measured in the worst case); the bound comes from
   validating priority to 0-9, not from the index. Corrected in `DSA.md` after the user asked
   for worst-case evidence.
10. Left "Stack" saying that complete, fail and release were outside transactions after they
    had moved inside one. Found in the final documentation review.
