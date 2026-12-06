# Data structures and algorithms

Describes the code as it is now. Each section says whether it is built and tested.
N = jobs stored, P = pending jobs, R = running jobs, T = tenants.

## 6.1 Picking the next job: compound index

**Status: built and tested** (`tests/test_claiming.py`, `tests/test_claim_retry.py`).

Choice: a MongoDB compound index, not an in-memory heap. Three workers with three heaps would
each need to learn about every claim, retry and cancel made by the others; the index is the one
shared structure and the database keeps it correct.

### Order and index

Order: tenant fairness first (lowest `vtime`, section 6.3), then inside the tenant
`priority` descending, then `available_at` ascending (longest waiting first).

```
claim_next:      { tenant_id: 1, status: 1, priority: -1, available_at: 1 }
                 partialFilterExpression: { status: "pending" }
recover_expired: { status: 1, available_at: 1 }
                 partialFilterExpression: { status: "running" }
```

Claim query, inside the claim transaction (`now` is `$$NOW` read in the same transaction):

```
findOneAndUpdate(
  { tenant_id: <tenant>, status: "pending", available_at: { $lte: now } },
  [ { $set: { status: "running", fencing_token: +1, attempts: +1,
              available_at: $$NOW + lease, lease_owner: <worker> } } ],
  sort: { priority: -1, available_at: 1 }, hint: "claim_next" )
```

The index is a B-tree. The equality prefix (`tenant_id`, `status`) selects one tenant's pending
jobs; inside it the keys are already in claim order, so the first key within the
`available_at <= now` bound is the answer and no sort stage is needed. Delayed jobs are outside
the bound and are skipped by seeking, at most once per priority value (10 values).

Both indexes are partial, so their size follows waiting and running jobs, not history.

### Costs

N = jobs stored, P = pending jobs, R = running jobs, T = tenants, D = distinct priority values
among one tenant's pending jobs (at most 10, because the API only accepts 0 to 9).

| Operation | Cost | Why |
|-----------|------|-----|
| Add a job | O(log N) | One insert; B-tree inserts into `_id`, the three list indexes, `claim_next`, and the two dependency indexes |
| Claim next: reading | O(T + k * D * log P) | One read of all T tenant documents, then k tenant probes. A probe is up to D + 1 index seeks, not one (see below). k = 1 when the lowest-`vtime` tenant has a ready job, k <= T otherwise |
| Claim next: writing | O(log N) | The job's status change removes its key from `claim_next`, adds one to `recover_expired`, and moves its key in `list_by_status`; then 1 to T tenant writes |
| Reclaim an expired lease | O(log R) each | `recover_expired` holds only running jobs; live leases are outside the bound and are not examined |

#### The index does not make a probe one seek

`claim_next` is ordered by priority first and `available_at` second, and the claim filters on
`available_at`. Inside one priority value the ready jobs come first, so the answer is the first
key. But if the highest priority holds only future jobs, the scan has to leave that priority and
seek to the start of the next one, and so on down. Each priority value that holds only delayed
jobs costs one extra seek, however many delayed jobs it contains.

So a probe costs O(D * log P), and D is small only because priority is validated to 0 to 9.
The bound comes from that validation, not from the index: with an unbounded priority field the
same index would degrade to one seek per distinct value. The number of delayed jobs never
matters; the number of distinct priorities above the first ready job does.

Documents examined stay at 0 or 1 per probe in every case, because tenant, status and
`available_at` are all in the index key and nothing is filtered after the fetch.

Space: `claim_next` O(P) entries, `recover_expired` O(R) entries.

### explain() proof

Produced by `make explain` (`scripts/explain_proof.py`). The script builds a throwaway database
with the application's own `ensure_indexes`, inserts 252,001 jobs directly, and explains the
application's own filters (`ready_jobs`, `EXPIRED_LEASE`) with `executionStats`. The table is the
script's output; only the layout is changed.

Data: 139,884 succeeded, 105,093 pending (about 40% of them scheduled in the future, across all
ten priorities), 5,024 running (5,000 with a live lease, 24 expired), 2,000 blocked.
MongoDB 7.0.43.

| Scenario | Index | Keys examined | Docs examined | Returned | Stages |
|----------|-------|---------------|---------------|----------|--------|
| Claim, as the application runs it | `claim_next` | 1 | 1 | 1 | `UPDATE <- LIMIT <- FETCH <- IXSCAN` |
| Same claim without the hint | `claim_next` | 1 | 1 | 1 | same |
| Tenant whose priorities 5-9 are all delayed | `claim_next` | 6 | 1 | 1 | same |
| One ready job at priority 0 behind 20,000 delayed jobs at priorities 1-9 | `claim_next` | 10 | 1 | 1 | same |
| Tenant with 20,000 pending jobs, all delayed | `claim_next` | 11 | 0 | 0 | same |
| Tenant with no pending jobs | `claim_next` | 0 | 0 | 0 | same |
| Recover an expired lease among 5,000 live leases | `recover_expired` | 1 | 1 | 1 | `UPDATE <- FETCH <- IXSCAN` |
| Blocked children of one parent (10 exist) | `children_waiting` | 10 | 10 | 10 | `FETCH <- IXSCAN` |
| All children of one parent (10 exist) | `children_by_parent` | 10 | 10 | 10 | `FETCH <- IXSCAN` |
| Contrast: the same claim forced onto `list_by_status` | `list_by_status` | 35,931 | 35,931 | 1 | `UPDATE <- SORT <- FETCH <- IXSCAN` |

Claim bounds, identical with and without the hint:

```
tenant_id:    ["acme", "acme"]
status:       ["pending", "pending"]
priority:     [MaxKey, MinKey]
available_at: [new Date(-9223372036854775808), new Date(...now...)]
```

Recovery bounds: `status: ["running", "running"]`, `available_at: [MinKey, now]`. The `$expr`
comparison against `$$NOW` became an index bound, which is why the 5,000 live leases cost
nothing.

What the measurements show:

- The worst claim probe measured is 11 keys: ten priority values with nothing ready, plus one.
  That matches D + 1 with D = 10, and it did not grow with the 20,000 delayed jobs.
- Documents examined never exceed documents returned for the claim and recovery.
- The planner chooses `claim_next` without the hint; the hint only pins it.
- The contrast row is what the claim would cost if the index did not match the sort: a
  blocking `SORT` over every pending job of the tenant, 35,931 documents read to return 1.
  An index on the right fields in the wrong order is not enough.

What they do not show:

- Timings (0 ms for the indexed plans, 56 ms for the contrast) are from a warm, idle,
  single-node database and are not a benchmark.
- A full claim is a transaction over up to T tenants; only single probes are explained here.
  A claim that skips k idle or all-delayed tenants pays up to 11 keys for each.
- Index maintenance on the write side is not visible in a read plan.
- Concurrent write conflicts and retries are not measured.

## 6.2 Topological sort and cycle detection

**Status: built and tested** (`tests/test_dag.py`, `tests/test_dag_races.py`,
`tests/test_cancel_replay.py`).

### Cycle detection (`app/dag.py`, `topological_order`)

Depth-first search with three colours, written iteratively so a 500-job chain cannot hit
Python's recursion limit. Each job is unseen, open (on the current path) or done. Following a
`depends_on` edge to an open job means the path has come back to itself; the loop is the slice of
the current path from that job onward, reported as `a -> b -> c -> a`. A job that depends on
itself is the one-edge case `a -> a`. An edge to a key that is not in the request is rejected
by the same walk. Jobs are appended when they turn done, which yields parents before children;
that order is used to build the documents.

Cost: O(V + E) time, O(V) space. Every job is opened and closed once and every edge is followed
once. V is at most 500 per workflow.

The whole workflow is then inserted with one `insert_many` inside a transaction, so it is
all-or-nothing. A single job created with `depends_on` cannot form a loop: it can only point at
jobs that already exist, and nothing can point at it yet.

### Finding children

Each job stores `depends_on` (all parents, never changes) and `waiting_on` (parents not yet
resolved).

```
children_waiting:   { waiting_on: 1 }   partialFilterExpression: { status: "blocked" }
children_by_parent: { depends_on: 1 }
```

Both are multikey indexes, with one entry per (job, parent) pair. Unblocking and cascading use
`children_waiting`, which only holds blocked jobs; `GET /jobs/{id}` uses `children_by_parent`.
Neither scans the collection.

### Unblocking exactly once

When a parent succeeds, the same transaction that saves its result runs one `update_many` on its
blocked children: remove the parent from `waiting_on` and set `pending` if the array is now
empty, both in one pipeline update per document. Two parents finishing together write the same
child document, so one transaction hits a write conflict and retries against the other's result.
The filter `status: "blocked"` makes a second flip impossible.

A child created while its parent is finishing cannot be missed: creating it increments
`child_count` on each parent in the same transaction, so creation and the parent's completion
conflict and one of them retries with the other's outcome visible.

### Cascading cancel (`propagate_failure`)

Breadth-first from the failed or canceled job, inside the transaction that made it fail. For
each level (the frontier): children with `continue` have the frontier removed from `waiting_on`;
children with `cancel` are set to `canceled` with `canceled_by` set to the frontier parent that
caused it, and become the next frontier; children with `hold` are left alone.

- Not visiting a job twice: only `blocked` jobs match, and a canceled job is no longer blocked.
  A job with two failed parents in the same level is one document in one `update_many`.
- Termination: every level consists of jobs that just left `blocked`, a job can leave it once,
  and the graph is finite and acyclic.
- Cost: O(V' + E') over the affected subgraph, with one index lookup per level.

A job's `child_count` of zero skips all of this, so jobs without dependants pay nothing extra.

## 6.3 Fair queueing: stride scheduling

**Status: built and tested** (`tests/test_fairness.py`: shares within 5 points over 1,000
claims by 3 concurrent claimers, the exact pattern below, late small tenant, idle tenant, single
busy tenant, priority not crossing tenants, tenant added later).

Stride scheduling is a virtual-time method. Chosen over deficit round robin because its shared
state is one number per tenant; DRR needs a ring position, deficits and an active list, and its
O(1) decision relies on an in-memory list that the shared-state rule forbids.

### State

Per tenant, in the `tenants` collection: `weight`, `stride = 2,520,000 / weight`, `vtime`.
2,520,000 is 1000 x lcm(1..10), so strides are exact integers for weights 1 to 10 and there is
no rounding drift.

### Picking

Inside one transaction: read tenants ordered by (`vtime`, `_id`); take the first tenant that has
a ready job; claim that job; add `stride` to that tenant's `vtime`. A tenant with weight 3
advances a third as far per job, so it is chosen three times as often.

### Worked example, weights 1, 1, 3

Strides: acme 2,520,000, globex 2,520,000, initech 840,000. All start at 0; ties break by `_id`.

| Claim | acme | globex | initech | Chosen |
|-------|------|--------|---------|--------|
| 1 | 0 | 0 | 0 | acme |
| 2 | 2,520,000 | 0 | 0 | globex |
| 3 | 2,520,000 | 2,520,000 | 0 | initech |
| 4 | 2,520,000 | 2,520,000 | 840,000 | initech |
| 5 | 2,520,000 | 2,520,000 | 1,680,000 | initech |
| 6 | 2,520,000 | 2,520,000 | 2,520,000 | acme |

After five claims all three are level again, so the pattern repeats: 1, 1 and 3 claims out of
every 5, which is 20%, 20% and 60%.

### Idle tenants get no banked credit

A tenant with no ready job is skipped. In the same transaction, every skipped tenant whose
`vtime` is below the served tenant's is raised to it. A tenant that was idle for an hour
therefore returns level with the tenants that kept working, not an hour behind them. A tenant
created later is inserted at the highest existing `vtime` for the same reason.

### Atomic shared state

The read of the tenants, the job claim, the charge and the lift are one transaction. Two workers
choosing at the same moment write the same tenant document, so one gets a write conflict and
`with_transaction` retries it against the new state. A charge exists if and only if the claim
committed. The rejected two-operation version and its failure are in `DECISIONS.md`.

### Cost of one decision

O(T): every claim reads all tenant documents. Idle tenants sorted ahead of the first busy one
each cost one index probe and one write per claim, because lifting them to the served tenant's
old `vtime` keeps them just ahead of it.
It could be O(log T) with an index on `vtime` restricted to tenants known to have ready work,
but "has ready work" changes as `run_at` times pass without any write, so keeping that flag
correct needs extra machinery. Not done: tenant documents are tiny, T is small next to N, and
the job lookup stays O(log P). It becomes the first thing to change at thousands of tenants.
