# Architecture

Written alongside the build. Each answer is tagged: **[tested]** has a named passing test (see
the map in `README.md`), **[built, not tested]** exists without its own test, **[not built]** is
design only.

## 1. Parts and flow [tested]

```mermaid
flowchart LR
    client([Client]) -->|X-API-Key| api[API<br/>FastAPI :8000]
    api -->|insert job| mongo[(MongoDB<br/>single-node replica set)]
    seed[Seed<br/>runs once] -->|tenants, indexes| mongo
    subgraph workers [3 worker processes]
        loop[Worker loop:<br/>cron tick, recover, claim, run]
    end
    loop -->|claim transaction| mongo
    loop -->|fenced heartbeat / result| mongo
    client -->|GET /jobs, /stats, /dlq, /schedules| api
```

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant M as MongoDB
    participant W as Worker
    C->>A: POST /jobs
    A->>M: insert if absent (pending)
    A-->>C: 201 job
    W->>M: recover expired leases
    W->>M: claim transaction (token 1, lease end)
    loop every heartbeat
        W->>M: renew lease if token and lease still valid
    end
    W->>M: save result if token and lease still valid
    C->>A: GET /jobs/{id}
    A-->>C: succeeded + result
```

Workers know nothing about each other; MongoDB is the only shared state. There is no separate
scheduler process: every worker also fires due cron ticks and recovers expired leases, so both
keep working with one worker alive [tested: `test_cron.py::
test_three_worker_processes_run_each_due_tick_as_exactly_one_job`].

## 2. Data model

| Collection | Contents | Status |
|------------|----------|--------|
| `tenants` | `_id` (name), `key_hash` (SHA-256), `weight`, `stride`, `vtime` | tested |
| `jobs` | see `COORDINATION.md`, "Agreed interfaces", plus `depends_on` (all parents, fixed), `waiting_on` (parents not yet resolved), `child_count`, `on_parent_failure`, `canceled_by`, `cancel_requested`, `workflow_key`, `replays` | tested |
| `schedules` | `tenant_id`, `cron` (5 fields, UTC), `job` template, `enabled`, `next_run_at` | tested |

| Index | Serves |
|-------|--------|
| `tenants.key_hash` unique | API key lookup |
| `tenants {vtime, _id}` | tenant order in the claim |
| `jobs claim_next {tenant_id, status, priority: -1, available_at}`, partial on `pending` | claim |
| `jobs recover_expired {status, available_at}`, partial on `running` | expired-lease recovery |
| `jobs {tenant_id, idempotency_key}` unique, partial | idempotent create |
| `jobs list_by_tenant`, `list_by_status`, `list_by_type` | `GET /jobs`, `/dlq`, `/stats` |
| `jobs children_waiting {waiting_on}`, partial on `blocked` | unblocking and cascading |
| `jobs children_by_parent {depends_on}` | children shown by `GET /jobs/{id}` |
| `schedules due_schedules {enabled, next_run_at}` | finding the next due tick |
| `schedules schedules_by_tenant {tenant_id, _id}` | `GET /schedules` |

"Find the next job" stays fast with millions of jobs because `claim_next` holds only pending
jobs in claim order; see `DSA.md` for the `explain()` output. Fairness state (`vtime`) lives on
the tenant document so it can change in the same transaction as the claim.

## 3. The claim [tested]

Inside one transaction:

```
findOneAndUpdate(
  { tenant_id, status: "pending", available_at: { $lte: now } },
  [ { $set: { status: "running", fencing_token: +1, attempts: +1,
              available_at: $$NOW + lease, lease_owner } } ],
  sort: { priority: -1, available_at: 1 } )
```

The job is never read and then updated in two steps: finding it and marking it `running` is
this one `findOneAndUpdate`. The transaction around it exists only so the tenant's fairness
charge commits together with the claim; the only read before it is the list of tenants.

Two workers cannot both succeed: both write the same document, the second sees a write conflict,
its transaction retries, and the job is no longer `pending`.

If the commit succeeds but the reply is lost, the driver retries the commit, which is
idempotent; the claim function is not run again, so no second job is claimed and the tenant is
charged once (`test_claim_retry.py`, which commits for real and then raises the lost-reply
error). If the worker never learns the outcome, it holds no token and does nothing; the lease
expires and the job is recovered, at the cost of one attempt. For a job with `max_attempts` 1
that means `dead` without having run.

## 4. Leases and fencing [tested]

Timeline: claim sets `available_at = now + lease`. Each heartbeat moves it forward. If
heartbeats stop, any worker's next loop sees `running` with `available_at <= now`, records
"lease expired" and sets it back to `pending` with backoff (or `dead`). The next claim
increments the token.

Zombie case: A claims (token 1) and freezes. The lease ends. B recovers and claims (token 2) and
finishes. A wakes and writes with token 1; the filter matches nothing, A gets `LeaseLost`,
cancels its handler and discards its result. B's result stands.

Every worker write (heartbeat, complete, fail, release) uses the filter
`{_id, fencing_token, status: "running", available_at > $$NOW}` in the same update that writes.

## 5. Time [tested]

Every "now" is MongoDB's `$$NOW`: job creation, readiness, lease start, lease end, expiry
checks, retry times. A worker with a wrong clock changes nothing, because its clock is never
read. Workers use `time.monotonic()` only for durations (handler timeout, shutdown grace, time
since last successful renewal).

## 6. Fairness [tested]

Stride scheduling: each tenant has a `vtime`; the tenant with the lowest `vtime` and a ready job
goes next, and its `vtime` grows by `2,520,000 / weight`. With weights 1, 1 and 3 the pattern is
acme, globex, initech, initech, initech, repeating: 20%, 20%, 60%. Worked table in `DSA.md`.
Tenants that go idle, return, or join mid-stream are covered by `test_fairness_dynamic.py`.

What keeping this in the database costs: claims serialise on tenant documents and conflicting
transactions retry, so claim throughput does not scale with worker count. Accepted for
correctness; alternatives are in `DECISIONS.md`.

## 7. Retries and the DLQ [tested]

Failure means: the handler raised, the job passed `timeout_seconds`, or the lease expired.
Delay before attempt N+1 is `min(cap, base * 2^(N-1))` times a random factor in [0.5, 1.0].
When attempts are used up, or the handler raises `PermanentError`, the job becomes `dead` with
its last 10 errors (`test_retries.py`, `test_worker.py`, `test_leases.py`). `GET /dlq` lists a
tenant's dead jobs with their error history (`test_api_read.py`).

Replay (`POST /dlq/{id}/replay`) is one conditional update: `dead` to `pending`, `attempts` 0,
errors and fencing token kept. A second replay finds the job no longer `dead` and gets 409, so
20 concurrent replays put it back once (`test_cancel_replay.py`).

## 8. DAG, cascade and cancel [tested]

Every job outcome (success, failure, lease recovery, cancel) is one transaction: the fenced
`findOneAndUpdate` on the job, then the fan-out to its children. Heartbeats stay outside
transactions.

- **Unblocking.** A child stores `waiting_on`. A parent that succeeds removes itself from each
  blocked child's `waiting_on` and flips the child to `pending` when the array is empty, in one
  update per child. Two parents finishing together write the same child, so one transaction
  conflicts and retries; the `blocked` filter makes a second flip impossible.
- **Child created while the parent finishes.** Creating a child increments `child_count` on each
  parent in the same transaction that reads the parents' status. Creation and completion both
  write the parent document, so one retries with the other's result visible. This rests on
  transaction conflict reasoning: the race tests pass, but a mutation check showed they also
  pass without the parent write, so they do not prove it (`DECISIONS.md`, design correction 3).
- **Cascade.** When a job ends `dead` or `canceled`, a breadth-first walk over its blocked
  descendants runs in the same transaction: `cancel` children become `canceled` with
  `canceled_by` set to their direct parent and form the next level, `continue` children drop
  the failed parent from `waiting_on`, `hold` children are left blocked.
- **Workflows.** `POST /workflows` checks keys and loops with an iterative depth-first search
  (`DSA.md` 6.2) and inserts all jobs with one `insert_many` in a transaction.
- **Cancel.** `pending` and `blocked` jobs are canceled in the request. A `running` job gets
  `cancel_requested`; from then on `complete`, `fail` and `release` are rejected, the heartbeat
  still succeeds so the worker sees the flag, stops the handler and writes `canceled`. If the
  worker is gone, lease recovery writes `canceled` instead of retrying. If the handler finishes
  before the worker sees the flag, the rejected result write is followed by the cancel write.

Tests: `test_dag.py`, `test_dag_races.py`, `test_cancel_replay.py`. Limits: `README.md`, "Known
limitations".

## 8a. Cron [tested]

A schedule stores its next tick, `next_run_at`. A worker that finds it due creates the job with
the idempotency key `cron:{schedule_id}:{stored next_run_at}` and then moves `next_run_at` to
the first tick after database time, with an update that only matches the old value. The key
comes from the stored tick, never from the current time, so two workers, a retry after a crash,
or a retry much later all name the same job, and the unique index allows it once. A schedule
that fell behind creates one catch-up job for the stored tick and then skips to the next future
tick. Cron and lease recovery run in a background task in each worker, so a busy worker still
fires ticks. A schedule whose template cannot create its job is switched off, so it cannot
block the schedules behind it (`test_schedule_that_cannot_create_its_job_never_blocks_other_tenants_schedules`;
fixed after review finding C1, see `REVIEW.md`). Tests: `test_cron.py` (three concurrent schedulers over 20 rounds, crash between insert
and advance, stale scheduler, missed ticks, disabled and deleted schedules).

## 9. Failure halfway

| Failure | State left | Recovery | Status |
|---------|-----------|----------|--------|
| Worker dies mid-job | `running`, lease in the future | lease ends, next worker loop recovers it, attempt counted | tested (`SIGKILL`) |
| API dies after saving a job, before replying | job exists | client retries with the same `Idempotency-Key` and gets the same job | tested (`test_api_jobs.py`, 20 concurrent posts, 20 rounds) |
| Workflow created halfway | | one transaction, so nothing is created | tested (a rejected workflow creates nothing; a mid-insert crash relies on the transaction and is not tested) |
| Worker dies after a parent's result is saved, before children are unblocked | cannot happen | both are one transaction | tested through the 20-round race tests |
| Cancel requested, worker dies before acting | `running` with `cancel_requested` | lease recovery writes `canceled`, no retry | tested |
| Cron tick: worker dies before creating the job | `next_run_at` unchanged | next worker creates it | tested |
| Cron tick: worker dies after creating the job, before advancing | job exists, `next_run_at` unchanged | next worker retries the same key, gets a duplicate, advances | tested (`test_crash_between_creating_the_job_and_advancing_never_creates_a_second_job`) |
| MongoDB unreachable | nothing changes | API answers 503; workers back off and retry; running jobs whose leases end are recovered when it returns | built, not tested |

## 10. AWS and scaling [not built; design only]

Nothing here has been deployed or measured.

| Part | AWS service | Why |
|------|-------------|-----|
| API | ECS Fargate service behind an Application Load Balancer, 2+ tasks in two zones | stateless, so it scales on request count |
| Workers | ECS Fargate service, scaled on the number of ready jobs (a CloudWatch metric published from `/stats`-style counts) | stateless; `stop_grace_period` maps to the task `stopTimeout` |
| Database | MongoDB Atlas on AWS, 3-node replica set across zones (DocumentDB is not a drop-in: the claim relies on transactions, update pipelines and `$$NOW`) | transactions and majority writes survive a node loss |
| Secrets | Secrets Manager for the connection string; API keys stay hashed in the database | no secrets in images or task definitions |
| Logs and alarms | CloudWatch: dead-job count, age of the oldest ready job, lease-expiry rate | these three show a stuck queue, starvation and sick workers |

What breaks first as load grows, in order:

1. **The claim transaction.** (Outcome writes are transactions too, but touch only the job and
   its children.) Every claim reads all tenant documents and writes at least one, so
   claims serialise and cost O(T). First step: stop lifting idle tenants on every claim (keep a
   global virtual time and lift a tenant only when it becomes active). Next: partition tenants
   into groups with one fairness order each.
2. **Polling.** Idle workers poll every 0.2 to 1 s. With hundreds of workers that is a steady
   query load; change streams or a longer adaptive poll would replace it.
3. **`jobs` growth.** Finished jobs stay forever and cron dedup depends on that. Archive finished
   jobs to a cold collection after a retention period and keep cron keys in their own small
   collection.
4. **One replica set.** Past a single primary's write capacity, shard `jobs` by `tenant_id`; the
   claim already filters on it. The tenant collection stays unsharded.

## What I left out and what I would build next

Left out on purpose: rate limits and quotas on job creation, key rotation and revocation, a
per-tenant concurrency cap, request size limits before parsing, MongoDB authentication in
Compose, metrics, and archival of finished jobs.

Next, in order: (1) rate limit and per-tenant concurrency cap, because one tenant can still fill
the disk; (2) cheaper fairness (item 1 above); (3) metrics and the three alarms; (4) key
rotation; (5) retention and archival.

The current list of what is and is not built is in `README.md`, "Status" and "Known
limitations".
