# Queue journal local-cursor preflight

The append-and-replay service validates the local SQLite cursor against the
fully downloaded and hash-chain-verified remote queue journal **before** it
publishes a new event.

This ordering matters after a stale or partial registry restore. If the local
cursor is ahead of the remote stream, or if its hash does not match the event
at the same sequence, the service stops before creating a Release asset. It
does not roll back the cursor, apply domain mutations, or extend the remote
journal from an incompatible prefix.

When the cursor is a valid prefix of the remote stream, normal append and
replay continue. Replay applies only the suffix after the cursor, with each
domain mutation and cursor advancement committed in one SQLite transaction.
A remote journal that changes after preflight is still subject to the existing
append-time head re-read and non-clobbering asset publication checks.

Regression tests cover both failure cases and assert that the remote journal
remains unchanged, the local cursor is preserved, and no domain row is applied.

The tests are committed but have not been executed. No GitHub Actions, real
Releases, Wordstat API calls, or production database operations were performed.

## Replayed success and parent batch finalization

A worker can crash after a successful task-outcome event is durably published.
On the next run, queue replay may apply the task association and mark the task
collected before batch reconciliation starts. In that case there is no pending
association left for the older reconciliation path to repair, but the parent
batch may still be running because the previous worker never reached its
finalization step.

Reconciliation now also finds running batches with at least one registered
task and no pending task outcomes, then finalizes them from the durable
association rows. Batches with pending rows remain open and are not finalized
prematurely. Regression coverage models the replayed-success state and checks
that finalization produces exactly one batch-finished event.

## Batch finalization replay guards

Batch finalization now requires the local parent run to remain in the
`running` state. The event handler also validates the event type, the exact
outcome-fingerprint precondition, and the parent state before writing terminal
status. It refuses to overwrite an already-terminal parent or an existing
finalization event. This keeps terminal batch state immutable and fails closed
if registry state is inconsistent.

A crash after the finalization event is durably published but before SQLite
replay is recoverable: the next attempt finds the same deterministic event and
replays it against the still-running parent. Repeating finalization after it
has already been applied is rejected locally without extending the journal.
Regression tests cover both paths. Tests remain unexecuted.

These guards do not create a distributed lock across independent manual CLI
processes or external writers. The supported GitHub Actions writers remain
serialized by the shared workflow concurrency group. Do not run an independent
writer concurrently with batch finalization; an external writer can still race
between local outcome snapshot and remote event publication. Such a conflict
must fail closed and be repaired at the journal level before further writes.


## Batch event contract and region isolation

Batch lifecycle replay now validates the complete domain contract before
mutating registry rows. Batch creation requires the exact supported payload
and precondition, a valid batch identifier, a unique non-empty string task
list, and a task set belonging to the region encoded by the journal stream.
Task outcome events require the exact payload fields, a supported outcome,
strict boolean status-update flag, a well-formed previous-state precondition,
and a stream matching the task's region. Finalization similarly validates its
payload shape and summary types and is bound to the batch's single region.

These checks prevent a hash-valid but semantically malformed event, an
unexpected extra field, or a cross-region event from being applied merely
because it belongs to a valid journal hash chain. Domain checks remain
fail-closed; they do not replace the journal's checksum/hash-chain validation
or create a distributed lock for independent writers.

Regression tests cover malformed preconditions and payloads, invalid outcome
values, and cross-region batch-created, task-outcome, and finalization events.
The tests are committed but have not been executed.


## Retrying failed tasks after batch finalization

A batch is immutable after its finalization event is replayed. A task whose
outcome was recorded as `failed` remains eligible for a later attempt, but
that attempt must be represented by a new batch run ID. The original batch
continues to preserve its historical failed outcome; the later batch records
the restored or newly collected result independently. Reusing the finalized
batch ID is rejected and must not be treated as a retry mechanism.

The orchestrator regression test now models this contract: the first batch
finishes with a failed task, and a second batch retries the same task and
succeeds. The test is committed but has not been executed.


## Exclusive active-batch claims for semantic tasks

A semantic-expansion task may belong to historical finalized batches, but it
may be claimed by at most one currently running batch. Batch creation checks
for an existing active association before publishing its `batch_created`
event. The replay handler repeats the same check against the durable registry
state, so a second writer that publishes later in the same regional journal
fails closed before its batch is created.

The claim is represented by the existing batch-task association plus the
parent batch's `running` status; no separate lease or expiry is introduced.
Finalization releases the claim. A subsequent batch can then perform
restore-first recovery for the same task, including retrying a prior failed
attempt. If a worker crashes and leaves its parent batch running, the task
remains claimed until reconciliation/finalization repairs that batch. This
deliberately prefers blocking duplicate paid work over automatically expiring
a potentially live claim.

Regression tests cover both the local preflight and the authoritative journal
replay guard, and verify that a finalized batch releases the task for a later
attempt. Tests are committed but have not been executed.

The journal's append protocol still uses non-clobbering asset creation rather
than a distributed lock. Concurrent writers racing for one sequence can
cause one append to fail; that writer must reread the verified stream and
retry. The active-batch domain guard ensures that, once both events are
serialized into the stream, the later conflicting claim cannot be applied.


## Recovery of claims left by interrupted workflow attempts

A running batch can retain pending task claims if its workflow stops before
those tasks acquire successful child runs. Recovery does not use a time-based
lease or infer liveness from an old timestamp. For workflow-owned batch IDs
(`WORDSTAT-BATCH-{run_id}-{run_attempt}`), the durable worker queries the
GitHub Actions run metadata before releasing the claim.

The exact owning attempt is finalized only when GitHub reports that attempt
as completed with a non-empty conclusion. If GitHub reports a higher
`run_attempt`, the older attempt is superseded: GitHub cannot start that
newer attempt until the prior attempt has ended, so the old batch can be
finalized even while the newer attempt is queued or running. A lower attempt,
an active exact attempt, malformed metadata, or an API error never releases
the claim. API errors fail the worker closed.

Finalizing an interrupted batch preserves all task outcomes, including
`pending`; it changes only the parent batch to a terminal partial result.
Pending tasks remain eligible for a later batch, which must still perform
restore-first result and request-ledger recovery before any paid request.
Timestamp-based/manual batch IDs have no authoritative workflow owner and
are intentionally not auto-reclaimed; they require operator reconciliation.

Regression tests cover exact-attempt completion, an active exact attempt,
stale metadata, and a newer attempt superseding the old one. Tests are
committed but have not been executed. This mechanism relies on GitHub Actions
run metadata and does not introduce a distributed lease for arbitrary
external/manual processes.


## Task-result recovery after a partial Release upload

Task-result publication consists of a CSV asset followed by its manifest.
If a runner stops after the CSV upload, the next restore-first attempt now
recognizes only that exact one-asset inventory as a recoverable partial
publication. It first verifies the independent paid-attempt intent marker,
downloads the CSV, rejects symlinks/non-regular/empty files, and resumes the
same immutable Release upload. The shared uploader verifies the existing CSV
bytes, publishes the manifest, reads both assets back, and checks the final
inventory. Normal restore then verifies the manifest/checksum and downloads
the complete pair.

A manifest-only Release, unknown asset, missing intent marker, failed
read-back, or changed inventory remains fail-closed. No Wordstat request is
made during this repair. A regression test simulates a runner crash immediately
after the first result asset upload and confirms that restore itself completes
the pair. Tests are committed but have not been executed.
