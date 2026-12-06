# Decisions

Running log of technical decisions, what was rejected, and what the AI got wrong.
Newest feature at the bottom.

## Stack

- **PyMongo async, not Motor.** Motor is deprecated in favour of PyMongo's native async API.
  Heartbeats and the handler share one event loop, so a handler that blocks the loop also blocks
  its own heartbeat. The lease then expires and the job is recovered elsewhere, which is the safe
  outcome.
- **Single-node replica set.** Needed for transactions. Transactions are used only where two
  documents must change together (the fair claim today; workflows and DAG fan-out later).
  Heartbeat, complete, fail and release are single fenced updates outside any transaction.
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

First proposal (AI): atomically charge the lowest-`vtime` tenant, then claim a job; on a miss,
refund and clamp to the frontier. Rejected after review because it is not safe:

1. A crash between charge and claim leaves the tenant overcharged forever.
2. Interleaving loses a charge. Tenant A idle at low `vtime`; W1 and W2 both charge A and miss;
   W2 refunds and clamps A to frontier `f`; a job arrives and W3 charges A to `f + s` and runs
   it; W1's late refund computes `max(f + s - s, f) = f`, erasing W3's charge.

The error is bounded at one stride per race, but "bounded drift" is not "correct". With the
transaction the charge happens if and only if the claim does, and there is no refund path.

Cost accepted: claims serialise on the tenant document and conflicting transactions retry.
Measured: 50 concurrent claimers over 60 jobs, 20 rounds, all pass.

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
  with the parent's completion instead of racing it. Tested 20 rounds.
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
| 18 | A cron test used `* * * * *` with live workers and would fail if a minute boundary fell inside it | Session C, reading | yearly expression | `test_cron.py` | n/a (test bug) |

## Verification from a clean checkout

Done once, on commit `b1a34e7`, from a fresh `git clone` of the private remote into an empty
directory with no `.env`, under a separate Compose project name so it shared nothing with the
working copy:

- `docker compose up --build -d --wait`: MongoDB healthy, seed exited 0, API healthy, three
  workers running as the non-root `scheduler` user.
- Seed log shows the three tenants; running the seed again leaves 3 tenants; all three keys are
  stored as 64-character hashes with no plaintext field.
- A job created with a README demo key reached `succeeded` with attempts 1.
- `docker compose run --rm tests`: `319 passed in 132.46s`, nothing skipped, with the three
  workers still running afterwards.

Not covered by that run: the documented `docker kill` command (exercised separately by
`scripts/demo.py` on the working copy), and a machine with no cached base images.

## What the AI got wrong

1. Proposed the two-operation fairness update and called a crash "fairness drift, not a
   correctness bug". The interleaving above shows it also loses charges. Replaced with a
   transaction.
2. Proposed folding expired-lease reclaim into the claim query. That would have re-run the job
   immediately and skipped backoff. Split into recover then claim.
3. Said a zombie was fenced by `status` and token alone. That leaves a window between lease
   expiry and recovery where a late worker could still write. Added the `$$NOW` lease check to
   every worker write, with a test.
4. Proposed overloading one `available_at` field for the scheduled time too, which would have
   lost the original `run_at` on the first retry.
5. Wrote a worker that a single unencodable handler result would have killed, and a time limit
   that could overrun by a full heartbeat interval. Found by the second session's review.
6. Wrote a clock-skew test that could not fail. Found by the second session's review.
7. Picked a stride scale (1,000,000) that does not divide by 3, giving the weight-3 tenant one
   extra claim. Found while writing the worked example by hand.
8. Left `recover_expired` in the same `try` as the cron call, so a failing schedule also stopped
   background lease recovery. Found by the third session's review.
