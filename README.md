# Distributed Job Scheduler

FastAPI + MongoDB job scheduler: lease-based claiming, fencing tokens, weighted fair scheduling,
retries with a dead-letter queue and replay, cancel, job dependencies and workflows, and cron
schedules.
"Status" lists exactly what is built and tested, and what is not.

## Run

```
docker compose up --build
```

Starts MongoDB (single-node replica set, created by its own health check), a one-off seed step,
the API on port 8000 and three workers. Every setting has a default; to change one,
`cp .env.example .env` and edit it. `.env` is not committed.

## Demo tenants

| Tenant  | API key            | Weight |
|---------|--------------------|--------|
| acme    | `demo-key-acme`    | 1      |
| globex  | `demo-key-globex`  | 1      |
| initech | `demo-key-initech` | 3      |

```
curl -X POST localhost:8000/jobs -H 'X-API-Key: demo-key-acme' \
  -H 'content-type: application/json' -d '{"type":"echo","payload":{"hello":"world"}}'
curl localhost:8000/jobs/<id> -H 'X-API-Key: demo-key-acme'
```

## Tests

```
docker compose run --rm --build tests
```

Real MongoDB from Compose, one throwaway database per test, no mocks. The last full run, from a
clean clone of commit `ad21fb1`, was `524 passed in 277.48s` (17 test files, nothing skipped).
`make test` does the same behind a lock so two runs never overlap; `make test T=tests/test_leases.py`
runs one file.

## Kill a worker

```
docker kill -s SIGKILL datastride-worker-1
```

## Delivery guarantee

A handler may run more than once (at-least-once): a worker can crash or lose its lease after
doing the work. At most one run can save a result, because every write carries a fencing token.
Handler authors must make side effects idempotent, for example by keying them on the job id.

## Cron schedules

`POST /schedules` `{"cron": "*/5 * * * *", "job": {...}, "enabled": true}`, `GET /schedules`,
`PATCH /schedules/{id}` `{"enabled": false}` (the on/off switch), `DELETE /schedules/{id}`.
Cron is 5 fields, UTC. The job template takes the same fields as `POST /jobs` except `run_at`
and `depends_on`.

Every worker checks for due schedules. The job for a tick is created with the idempotency key
`cron:<schedule id>:<stored next_run_at>`, so three workers that see the same due tick create
one job. The schedule then moves on with a conditional update on the old `next_run_at`, so only
one worker advances it.

Missed ticks: if the system was down or fell behind, a schedule creates one catch-up job for the
oldest stored tick, then jumps to the first tick after the current database time. Ticks in
between are skipped, not queued.

## Requirement to test map

"Passing" means the owning session reported a passing `make test` run for that file; the runs
are recorded in `COORDINATION.md`, "Progress". Test names are in the named file.

| Area (brief section 8) | Test | State |
|------------------------|------|-------|
| Tenant isolation | `test_api_jobs.py::test_other_tenants_job_gives_the_same_404_as_unknown_and_malformed_ids`; `test_api_read.py::test_tenant_never_sees_another_tenants_jobs_in_list_stats_or_dlq`, `::test_cursor_from_one_tenant_does_not_expose_jobs_to_another_tenant`; `test_cron.py::test_deleting_another_tenants_schedule_gives_404_and_leaves_it_running`, `::test_tenant_lists_only_its_own_schedules`; `test_isolation.py::test_every_tenant_route_rejects_a_missing_or_wrong_api_key_with_401` (every route in the OpenAPI schema), `::test_route_table_used_by_the_401_test_lists_the_known_tenant_routes` | passing |
| Claiming | `test_claiming.py::test_50_concurrent_claimers_claim_every_job_exactly_once` (20 rounds) | passing |
| Lease expiry | `test_leases.py::test_expired_lease_is_claimed_again_after_expiry_and_not_before`, `::test_heartbeat_keeps_the_lease_so_nobody_else_can_claim` | passing |
| Crash recovery | `test_crash_recovery.py::test_job_of_a_sigkilled_worker_finishes_on_another_worker_with_two_attempts` | passing |
| Fencing | `test_fencing.py` (3 tests), `test_leases.py::test_expired_lease_rejects_writes_even_before_anyone_recovers_it` | passing |
| Clock skew | `test_leases.py::test_worker_clock_60s_wrong_still_follows_database_lease_times` (+60 s, -60 s) | passing |
| Fairness | `test_fairness.py` (7 tests): 1,000 claims within 5 points, late small tenant, idle tenant, no wasted capacity, priority stays inside a tenant | passing |
| Priority and delay | `test_claiming.py::test_higher_priority_runs_first_then_longest_waiting`, `::test_delayed_job_is_never_claimed_before_its_run_time` | passing |
| Retries | `test_retries.py` (8 tests): formula for attempts 1 to 12 with jitter pinned low and high, default settings up to the 5-minute cap, 2,000 jittered draws inside 50 to 100 percent, growing delays until `dead`, retry not claimed before its backoff ends, 20 failures spread out, lease expiry uses the same backoff, permanent failure; `test_worker.py::test_permanent_error_goes_straight_to_dead_with_attempts_left`, `::test_job_past_its_time_limit_is_failed_without_waiting_for_a_heartbeat` | passing |
| Dead-letter queue | `test_api_read.py::test_dlq_lists_only_dead_jobs_with_their_error_history_after_real_failures`, `::test_dlq_uses_the_same_cursor_pagination_and_type_filter`; `test_leases.py::test_job_that_keeps_losing_its_lease_ends_dead_instead_of_looping`; `test_cancel_replay.py::test_exhausted_job_is_dead_with_history_and_replay_starts_a_new_attempt_cycle`, `::test_replaying_a_job_that_is_not_dead_gives_409_and_unknown_gives_404`, `::test_20_concurrent_replays_put_the_job_back_exactly_once` | passing |
| Idempotency | `test_api_jobs.py::test_same_idempotency_key_sent_20_times_at_once_creates_exactly_one_job` (20 rounds), `::test_same_idempotency_key_from_two_tenants_creates_two_jobs`, `::test_repeating_an_idempotency_key_later_returns_the_same_job_with_200`, `::test_requests_without_an_idempotency_key_always_create_new_jobs`, `::test_idempotency_key_with_the_reserved_cron_prefix_is_rejected_with_422` | passing |
| Cron | `test_cron.py::test_three_concurrent_schedulers_create_exactly_one_job_per_due_tick` (20 rounds), `::test_three_worker_processes_run_each_due_tick_as_exactly_one_job` (3 real worker processes), `::test_crash_between_creating_the_job_and_advancing_never_creates_a_second_job`, `::test_stale_scheduler_cannot_advance_a_schedule_that_already_moved_on`, `::test_schedule_that_missed_many_ticks_creates_one_catch_up_job_then_jumps_past_now`, `::test_disabled_schedule_creates_nothing_even_when_its_tick_is_due`, `::test_deleted_schedule_creates_nothing`, `::test_switching_a_schedule_off_and_on_does_not_fire_ticks_missed_while_off` | passing |
| API validation, list, stats | `test_api_jobs.py::test_bad_input_gets_422_in_the_common_error_format_and_creates_nothing` (14 cases), `::test_api_keys_are_stored_hashed_not_in_plain_text`; `test_api_read.py::test_cursor_pagination_returns_every_job_exactly_once_in_order`, `::test_pagination_sees_every_existing_job_once_while_new_jobs_are_inserted` (5 rounds), `::test_list_jobs_filters_by_status_and_type_together_and_alone`, `::test_stats_count_the_tenants_jobs_by_status` | passing |
| DAG | `test_dag.py::test_workflow_with_a_loop_is_rejected_with_422_showing_the_path_and_creates_nothing`, `::test_workflow_with_unknown_or_duplicate_key_or_over_500_jobs_is_rejected`, `::test_workflow_of_500_jobs_is_created_in_full`, `::test_child_stays_blocked_until_every_parent_succeeds_and_shows_parents_and_children`, `::test_parents_finishing_together_unblock_the_child_exactly_once` (20 rounds), `::test_child_created_while_its_parent_finishes_is_never_left_blocked` (runs the race without forcing the critical ordering; see "Known limitations") (20 rounds), `::test_unblocked_child_still_waits_for_its_own_run_at` | passing |
| Cascade | `test_dag.py::test_failed_parent_cancels_descendants_once_including_a_job_with_two_parents`, `::test_hold_keeps_the_child_blocked_until_the_parent_is_replayed_and_succeeds`, `::test_continue_runs_the_child_as_if_the_failed_parent_had_succeeded`, `::test_canceling_a_parent_cascades_and_records_the_parent`, `::test_child_of_an_already_failed_parent_follows_its_policy_at_creation` | passing |
| Cancel | `test_cancel_replay.py::test_cancelling_a_pending_job_cancels_it_at_once_and_it_is_never_claimed`, `::test_cancelling_a_finished_job_gives_409_and_an_unknown_job_404`, `::test_cancelling_a_running_job_rejects_every_later_write_by_its_worker`, `::test_worker_sees_the_cancel_at_its_next_heartbeat_and_stops_the_handler`, `::test_cancelled_running_job_whose_worker_died_ends_canceled_not_retried`; cross-tenant: `test_isolation.py::test_tenant_cannot_cancel_another_tenants_job_and_gets_the_unknown_id_404`, `::test_tenant_cannot_replay_another_tenants_dead_job_and_gets_the_unknown_id_404`, `::test_job_cannot_depend_on_another_tenants_job_and_gets_the_unknown_parent_422` | passing |
| Input the database cannot store | `test_validation.py::test_payload_that_mongodb_cannot_store_is_rejected_with_422_not_a_server_error`, `::test_json_nested_far_beyond_the_limit_is_rejected_not_a_server_error`, `::test_heartbeat_not_shorter_than_the_lease_is_refused_at_startup` | passing |
| Claim retry and lost replies | `test_claim_retry.py` (4 tests): two workers racing for one job claim it once and charge the tenant once (20 rounds); a lost commit reply retries the commit only; a claim whose outcome is never learned is recovered by lease expiry; the one-attempt edge case | passing |
| Fairness under changing load | `test_fairness_dynamic.py` (8 tests): tenant returning from idle with 1,000 urgent jobs, idle length does not matter, repeated idle and return, delayed jobs earn no credit, priority cannot take share across tenants, mixed priorities, urgent burst, tenant joining while 3 workers claim (5 rounds) | passing |
| DAG and cascade races | `test_dag_races.py` (9 tests, concurrent ones 20 rounds): diamond with one parent unfinished, parents finishing together, one parent succeeding while the other dies, two roots dying together, failure paths of different length, cancel racing the unblock, child created while its parent dies (3 policies; runs the race but does not force the critical ordering, see "Known limitations"), replay after a cascade, `hold` child created during a replay | passing |

Tests I am less sure are stable: the lease tests use a 0.6 s lease, and the crash test starts
real worker processes. Both passed in every full run so far but depend on the machine not
being starved; the containers are CPU-limited, which makes this more likely, not less.

Clock skew: the skew test shifts `time.time`, `time.time_ns` and the `datetime` used by the
queue module by 60 seconds each way, and a source scan looks for known wall-clock calls in
`app/`. A mutation check showed the earlier versions of both let a lease computed from the
worker's clock pass, and that a clock source outside their lists still does. The details and
the remaining gap are in `DECISIONS.md`, "Clock-skew test coverage gap". Neither test runs a
worker on a machine with a wrong clock; a one-off run of a real worker under a shifted system
clock passed 8 of 8 and failed the wrong-clock mutant, but is not part of the suite.

## Status

Built and tested: Docker stack, seed, claim, leases, heartbeat, fencing, expired-lease recovery
with backoff, attempt exhaustion to `dead`, `SIGTERM` and `SIGKILL` handling, weighted fair
scheduling, handler time limit, `PermanentError`, `POST /jobs` (validation, idempotency key),
`GET /jobs/{id}`, `GET /jobs`, `/stats`, `GET /dlq`, `POST /dlq/{id}/replay`,
`POST /jobs/{id}/cancel`, `depends_on`, `POST /workflows` with cycle detection, failure cascade
with `cancel` / `hold` / `continue`, cron schedules.

Built, not tested: the 500 handler for unexpected errors; behaviour while MongoDB is
unreachable; the shutdown path where a job outlives `SHUTDOWN_GRACE_SECONDS` inside a real
container stop.

Bugs found during the build and in review, with the fix and the regression test for each, are
listed in `DECISIONS.md`, "Bugs found, fixes and evidence".

Not built: rate limits, key rotation, metrics, archival of finished jobs.

## Assumptions

- A repeated `Idempotency-Key` returns the original job with `200`, even if the body differs.
  Keys starting with `cron:` are reserved and rejected.
- "Waited longest" means earliest `available_at`: the time the job last became ready. A retried
  job therefore queues behind newer jobs of the same priority.
- A lease that expires counts as a failed attempt and the retry waits for backoff.
- `run_at` in the past means "ready now". `run_at` must carry a UTC offset.
- On `SIGTERM` a worker finishes its current job; after `SHUTDOWN_GRACE_SECONDS` it gives the
  lease back instead, and that attempt is not counted (the token still grows).
- API keys are stored as unsalted SHA-256. They are meant to be long random strings, where a
  slow password hash adds nothing; the demo keys are deliberately weak and public.
- Unknown job types are rejected at creation with `422`.
- MongoDB runs without authentication inside the Compose network and is not published.
- Ticks of one schedule may overlap: a tick's job is created even if the previous tick's job is
  still running.
- Disabling or deleting a schedule while a worker is processing its due tick can still produce
  that one job. Re-enabling starts from the next tick after now; ticks missed while it was off
  do not fire.
- At most 100 schedules per tenant (`409` beyond that). The limit is checked before insert, so
  concurrent creates can overshoot it slightly.
- A schedule whose stored job template can no longer create a job (for example, a retired job
  type) is switched off and logged; re-enable it with `PATCH /schedules/{id}`.
- `GET /dlq` takes the same `type`, `limit` and `cursor` parameters as `GET /jobs`.
- Cancel: a `pending` or `blocked` job is canceled at once (`200`). A `running` job is marked
  (`202`); its worker stops the handler at the next heartbeat. From the mark on, no result is
  saved, even if the handler had already finished its work; side effects are not undone. A cancel
  that arrives just before the handler finishes still ends `canceled` at once
  (`test_cancel_replay.py::test_cancel_arriving_just_before_the_handler_finishes_ends_canceled_at_once`).
- `on_parent_failure` is per child: `cancel` (default), `hold` (stay blocked until the parent is
  replayed and succeeds) or `continue` (treat the failed parent as done).
- `canceled_by` is the direct parent that caused the cancel, at every level of a cascade, not
  the job where the failure started.
- A cascade applies each descendant's own `on_parent_failure`. A `cancel` child is canceled and
  the cascade continues below it, but a `hold` or `continue` grandchild of a canceled job is
  held or released, not canceled. The brief says a `cancel` child "and all of its descendants"
  are canceled and also that the behaviour is "set per job"; this follows the per-job reading.
- Replay puts a `dead` job back to `pending` with `attempts` 0 and keeps its error history and
  fencing token. It does not revive descendants that were already canceled, and `continue`
  children may already have run.
- A single job with `depends_on` can only name existing jobs of the same tenant; anything else
  is `422`. A workflow is at most 500 jobs and is created in full or not at all.

## Known limitations

- Claims serialise on tenant documents, so claim throughput does not grow with worker count.
- Each claim reads every tenant document: O(T) per decision.
- Request bodies are size-checked after parsing; there is no limit before parsing.
- `delay_seconds` is capped at one year and `timeout_seconds` at 24 hours.
- A handler that blocks the event loop also blocks its heartbeat; the job is then recovered
  elsewhere while the first run continues until it yields.
- No rate limits, no key rotation, no per-tenant concurrency cap.
- `/stats` counts from an index but is still linear in the tenant's number of jobs.
- Finished jobs are never deleted; cron deduplication relies on that.
- Payloads are limited to 64 KB, 32 levels of nesting and 64-bit integers.
- `hold` after a parent is canceled (not dead) stays blocked, because a canceled job cannot be
  replayed. The way out is to cancel the held child.
- Every claim counts as an attempt, including one whose reply never reaches the worker. A job
  with `max_attempts` 1 that is claimed and then orphaned (lost reply, or a worker killed right
  after claiming) ends `dead` without its handler running
  (`test_claim_retry.py::test_job_with_one_attempt_whose_claim_reply_is_lost_ends_dead_without_running`).
  This follows from two rules in the brief, not from a defect: every claim counts as one
  attempt, and a lease expiry is a failure. The database cannot tell a worker that never
  started the handler from a handler that killed its worker at once, and the second is the
  poison job that must reach the dead-letter queue. The job is not lost: it is listed in
  `/dlq` with a "lease expired" error and can be replayed. The default is 3 attempts.
- A child created at the moment its parent finishes is protected by a transaction conflict on
  the parent document. The tests run that race but do not force the one ordering that would
  expose a missing protection, so this guarantee is argued, not demonstrated by a failing test
  (`DECISIONS.md`, design correction 3).
- A cascade runs in one transaction. A very large dependent subgraph could exceed MongoDB's
  transaction time limit; then the parent's failure is not saved and is retried.
- Workflows have no idempotency key; a retried `POST /workflows` creates a second workflow.
- A handler that swallows cancellation holds its worker until it returns.
- While MongoDB is unreachable no cron tick is created; schedules stay on and catch up with one
  job when it returns. A permanent rejection of one schedule's job switches only that schedule
  off.

## Demo run

Output of `make up` followed by `python3 scripts/demo.py`, one screenshot per scenario.

Stack up, all containers healthy:

![make up](docs/demo/00-make-up.png)

1. Normal run: a job is submitted and succeeds on the first attempt.

   ![normal](docs/demo/01-normal.png)

2. Killed worker: the worker holding the job gets SIGKILL, the lease expires and another worker
   finishes it on attempt 2.

   ![kill](docs/demo/02-kill.png)

3. Zombie worker: a frozen worker wakes up with token 1 after token 2 was issued, and its
   result is discarded.

   ![zombie](docs/demo/03-zombie.png)

4. Dead letter and replay: a job that always fails goes dead after `max_attempts`, the first
   replay returns 200 and the second 409.

   ![dlq](docs/demo/04-dlq.png)

5. Workflow: a dependency loop is rejected with 422, and a permanently failed parent cancels
   its descendants while the independent step still succeeds.

   ![workflow](docs/demo/05-workflow.png)

6. Fairness: with weights 1, 1, 3 the tenants finish in roughly a 20 / 20 / 60 split.

   ![fairness](docs/demo/06-fairness.png)

## Documents

`ARCHITECTURE.md`, `DSA.md` (with real `explain()` output), `DECISIONS.md`, `THREATS.md`.
`COORDINATION.md` is the working agreement between the AI sessions used during the build and
`REVIEW.md` is the review log of the third one.

Exported AI conversation history is in [`ai-history/`](ai-history/), one unedited transcript per
Claude Code session: [`01-primary-original.txt`](ai-history/01-primary-original.txt),
[`02-supporting-original.txt`](ai-history/02-supporting-original.txt) and
[`03-reviewer-original.txt`](ai-history/03-reviewer-original.txt).

## Submission checklist

- [x] Source, Docker files, `.env.example`
- [x] Test suite covering all of section 8 (see map above)
- [x] Demo screenshots of the six scenarios (`docs/demo/`, shown under "Demo run")
- [x] Final pass on all five documents
- [ ] Complete AI history: every AI conversation used for this task, exported in full. That
  means all Claude Code sessions (core, parallel and reviewer, including restarts) and every
  conversation with any other assistant, such as ChatGPT
