# Data structures and algorithms

Describes the code as it is now. Each section says whether it is built and tested.
N = jobs stored, P = pending jobs, R = running jobs, T = tenants.

## 6.1 Picking the next job: compound index

**Status: built and tested** (`tests/test_claiming.py`).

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

| Operation | Cost | Depends on |
|-----------|------|------------|
| Add a job | O(log N) | One insert; B-tree inserts into `_id`, two list indexes and `claim_next` |
| Claim next | O(T + k log P) | Reads all T tenant documents once, then probes k tenants (k = 1 when the lowest-`vtime` tenant has a ready job, k <= T worst case). Each probe is at most 10 seeks in `claim_next`. Then 1 job write and 1 to T tenant writes |
| Reclaim an expired lease | O(log R) each | `recover_expired` holds only running jobs, so R is at most the number of jobs running at once |

Waiting jobs affect cost only through log P. Tenant count affects the claim linearly (see 6.3).

Space: `claim_next` O(P) entries, `recover_expired` O(R) entries.

### explain() proof

Produced by `make explain` (`scripts/explain_proof.py`). The script builds a throwaway database
with the application's own `ensure_indexes`, inserts 207,000 jobs, and explains the application's
own filters (`ready_jobs`, `EXPIRED_LEASE`) with `executionStats`. It prints a summary of each
winning plan; the numbers below are that output, with the index bounds shortened to one line
each.

Data: 139,884 succeeded, 65,092 pending, 2,000 blocked, 24 running. MongoDB 7.0.43.

| Query | Stages (top to bottom) | Index | Keys examined | Docs examined | Returned |
|-------|------------------------|-------|---------------|---------------|----------|
| Claim, as the application runs it (hinted) | `UPDATE <- LIMIT <- FETCH <- IXSCAN` | `claim_next` | 1 | 1 | 1 |
| Claim, without the hint | `UPDATE <- LIMIT <- FETCH <- IXSCAN` | `claim_next` | 1 | 1 | 1 |
| Claim for a tenant whose priorities 5-9 are all delayed | `UPDATE <- LIMIT <- FETCH <- IXSCAN` | `claim_next` | 6 | 1 | 1 |
| Recover an expired lease | `UPDATE <- FETCH <- IXSCAN` | `recover_expired` | 1 | 1 | 1 |
| Blocked children of one parent (10 exist) | `FETCH <- IXSCAN` | `children_waiting` | 10 | 10 | 10 |
| All children of one parent (10 exist) | `FETCH <- IXSCAN` | `children_by_parent` | 10 | 10 | 10 |

Claim bounds, identical with and without the hint:

```
tenant_id:    ["acme", "acme"]
status:       ["pending", "pending"]
priority:     [MaxKey, MinKey]
available_at: [new Date(-9223372036854775808), new Date(1796532572620)]
```

What this supports:

- No plan contains `COLLSCAN` or `SORT`. The claim reads its answer from the first matching
  index key out of 207,000 documents.
- The planner picks `claim_next` on its own; the hint in the code only pins that choice.
- Delayed jobs cost seeks, not scans: with five priority levels holding only future jobs
  (about 2,500 of them), the claim examined 6 keys, one per skipped priority plus the answer.
  The bound is 11 keys for 10 priority values.
- Child lookups examine exactly as many keys as there are children.

What it does not show: timings are 0 to 2 ms on a warm, idle, single-node database and are not
a benchmark. The script fills the collection directly instead of going through the API.

## 6.2 Topological sort and cycle detection

**Status: built and tested** (`tests/test_dag.py`, `tests/test_cancel_replay.py`).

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
