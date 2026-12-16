# Furnace account attribution

A model ID alone cannot identify which account served a request. These helpers
keep the selection and delivery checks separate. They do not authorize requests,
change balances or reconstruct history.

## What earns credit

The launcher must verify the exact sender account, endpoint, generation and
model before recording a selection. A binding proves selection only. The
collector must separately verify the account scope, accepted model, provider
and completion using trusted server records. A generation can cover multiple
models but only one reviewed account scope. Never infer that scope from a
model name, client field or unverified account label.

Use a consistent snapshot. Pass the entire collision domain to
`join_verified` before filtering, sorting into pages or splitting for export.
When the history cannot fit, require a source-wide uniqueness check before
adopting a paged implementation. Keep every attempt of a retried call in the
input. Multiple attempts can be legitimate, but attribution stays unknown until
an independent decision can establish the authoritative completion.

| Evidence for a call | Result |
|---|---|
| Unique completed attempt, both request links match, approved generation and bucket | Verified bucket |
| Missing proof, duplicate, old generation or prior history | Zero (unknown account) |
| Conflicting verified links or bucket | Reject the snapshot |

Zero is an account label. Missing cost remains unknown. Never replace missing
cost with zero from this result.

## Validation and rollback

Run `python3 -B -m unittest` in this directory. Tests use synthetic data.
There is no service activation here. To roll back, remove the helper before
wiring any consumers. Live integration requires a reviewed writer boundary,
an independent account mapping, paired source and replica cutoffs, and
verified replay of the unchanged historical prefix.

## Sender transaction

Call `selection.record` only inside a caller-owned writer transaction after
checking the exact outgoing account and model. The transaction must be started
explicitly, for example with `BEGIN IMMEDIATE`. Provision the binding table
separately under the writer lock before enabling the sender. Abort the transaction
on any error. The helper executes one conditional insert and never commits.
It handles SQLite connections with either setting of `count_changes`.

The binding stores the attempt, call, generation and selected model only.
The collector supplies the bucket from the separately reviewed scope. Neither
a selection nor a row count is evidence that a provider received the request.

## Detecting duplicate calls across pages

Use `collisions.unique_calls(db, attempts)` inside the same read transaction
as the rest of the attribution checks. Pass up to 128 distinct positive
attempt IDs. A call must match exactly in both tables and occur just once
in each, even outside the requested page. Missing or ambiguous calls return
`None` for their attempt.

For large histories, provision indexes on both tables before collecting.
The helper never creates indexes or ends the transaction.

```sql
CREATE INDEX gateway_call ON gateway_attempt(call_id);
CREATE INDEX binding_call ON go_binding(call_id);
```

SQLite can use the ordinary equality predicate to find possible siblings
before checking exact bytes. The work-budget tests catch a return to scanning
the history for each row. They also exercise correctness without indexes.

A reader can miss a retry committed after its snapshot began. Advance the
collector only after the writer has finalized the call and ruled out further
attempts. This helper alone cannot establish finality or replace the receipt
and policy checks in `join_verified`.

## Setting up the binding table

Use `binding_schema.provision(db)` on a trusted SQLite connection with
default text handling and the standard tuple or SQLite row factory.
Acquire the application writer lock and start an explicit write transaction
first. The caller owns the commit and must roll back on failure.

```python
from binding_schema import provision

db.execute("BEGIN IMMEDIATE")
try:
    provision(db)
    db.commit()
except Exception:
    db.rollback()
    raise
```

The helper creates the binding table and its call index, or adds the missing
index to a compatible table. It rejects incompatible declarations, extra
indexes, triggers and temporary objects that would interfere with writes.
It leaves existing rows alone. The gateway owns the separate gateway call
index. Provisioning does not populate historical accounts, grant access to a
provider or enable account reporting.

Use a disposable database to rehearse this before a migration. Roll back
uncommitted changes if the schema check fails. After commit, disable callers
before reverting the code and preserve the binding history.

An interruption can abort SQLite's outer transaction or interrupt savepoint
cleanup. Use a dedicated transaction. On any exception, discard the transaction
and verify schema state after reopening before another attempt. Do not commit
other work on a connection after a failed provisioning call.

## When can the reader move forward?

A usage row can arrive before the gateway records the final request status.
If events 41 and 43 are complete but 42 is waiting, advancing to 43 would
lose the chance to account for 42. Call `finalized_prefix(db, events)` in the
same read transaction used to load the page. It returns only event 41.
After the next snapshot sees 42 finish, the reader can process 42 and 43.

Pass up to 128 pairs of positive SQLite integers in increasing sequence order.
Save the last returned sequence only after committing the corresponding
output. An empty prefix means keep the current cursor. On ValueError, discard
the page and investigate. A missing linked request or a NULL status can hold
progress indefinitely. Reconcile the writer before moving past such a gap.

This assumes the writer records every applicable attempt link **before**
publishing usage and never changes a final status. The helper treats unlinked
attempts as final. A failed request can be final, and a completed request can
still have unknown account attribution. Keep the separate collision and
receipt checks. Reverting a reader change must preserve the last durable cursor.
