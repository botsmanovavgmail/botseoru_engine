# Partition-first Wordstat task adapter contract

Status: design gate; not production integration.

## Why the existing task callback cannot call the partition-first coordinator safely

The current task state machine is restore-first and deliberately passes only
`(run_id, restored_csv_path)` to `import_result`. The current
`build_wordstat_task_callbacks` knows the task's region and repository, but it
does not receive or persist the remaining partition provenance:

- `collected_at` — the exact timestamp bound to the task result;
- `source_file` — the stable logical source filename;
- `verified_at` — the time used for registry finalization;
- the identity of the verified registry snapshot and its complete partition
  corpus.

The task-result Release manifest produced by `stage_task_result` contains
only the CSV file name, size and SHA-256. It does not contain a durable
collection timestamp or source-file provenance. A restored CSV's local mtime
is not a durable substitute. Generating a new timestamp or filename on retry
would conflict with the coordinator's durable run-intent equality checks.

The coordinator also requires a complete partition corpus. Passing the
worker's current `output_root/partitions` directory is not proof that it is
complete. `restore_partition_corpus` requires a verified registry-snapshot
context; `restore_partitioned_runtime` obtains that context by restoring the
registry and corpus as a coordinated bootstrap. It is not currently wired
into the active worker's database lifecycle.

## Required integration contract

Before enabling partition-first import in a worker, implement these steps in
the worker/bootstrap lifecycle, not as implicit guesses inside the import
callback:

1. Persist task collection provenance before the paid request can start. The
   durable task intent/result record must bind the task ID, deterministic run
   ID, canonical region ID, collection timestamp and stable source filename.
   The same values must be recoverable after a runner restart.
2. On recovery, restore and verify the task-result CSV first. A missing result
   plus an existing paid-attempt intent remains ambiguous and must continue to
   fail closed; never recollect automatically.
3. Restore the central registry snapshot and its exact complete partition
   corpus, and retain the verified snapshot identity for the whole import
   operation. Do not treat an arbitrary local directory as a complete corpus.
4. Call `import_restored_task_result_csv` with the restored CSV, exact durable
   provenance, a complete corpus directory, and a fresh `verified_at`.
   The coordinator must remain API-free.
5. Mark the parent task collected only after the coordinator returns success.
   If the child run already succeeded, retry must be verification-only and
   must not rewrite keyword metadata or register a second partition.
6. Only after parity tests pass should the production worker opt into the new
   adapter. Until then, keep `partitioned_import=False`.

## Safety constraints

- Do not infer `collected_at` from filesystem timestamps.
- Do not synthesize a new `source_file` on retry.
- Do not use a partial partition directory for catalog-wide verification.
- Do not run Wordstat API calls to test this integration.
- Do not enable production partitioned import or change workflows as part of
  this design-only step.
- Validate task-level restore-first behavior and coordinator-level
  restore-before-write behavior independently, then add integration/parity
  tests before activation.

## D53 implementation status

The task-intent record now supports schema version 3. For partition-first
callbacks, the built-in paid-attempt marker persists the following provenance
before the collector can make its first request:

- canonical `region_id`;
- timezone-aware UTC `collected_at`;
- stable canonical task-result `source_file`.

The marker reader validates the exact field set, canonical region, ISO-8601
timezone, and task-specific filename. `restore_task_provenance` retrieves
these values from the verified durable intent, and `stage_task_result`
returns the same provenance alongside the CSV digest. Legacy schema-v1/v2
intent markers remain readable, but they return no provenance. A
partition-first callback now fails closed if provenance is missing and refuses
a custom marker callback that cannot guarantee provenance persistence.

This closes the task-level provenance gap for newly started partition-first
tasks. It does **not** yet persist the provenance as a field in the task-result
Release manifest; the durable source of truth is the separately verified
task-intent Release. It also does not solve the full registry/corpus bootstrap
requirement.

## Current conclusion

The existing task recovery state machine still prevents automatic paid
recollection when the durable intent is ambiguous. D53 adds a durable
provenance envelope to new partition-first task intents, while retaining
legacy intent readability. The worker must still obtain a verified registry
snapshot and complete partition corpus before the new coordinator can safely
be wired in. Production `partitioned_import` remains disabled.


## D54 implementation status — task-result provenance binding

For schema-v3 task intents, the task-result Release now contains a third,
deterministically named asset: `wordstat-task-{task_id}.result-binding.json`.
The binding records the exact CSV byte length and SHA-256, the exact durable
provenance object, its canonical digest, and a checksum over the complete
binding payload. Publication is append-only by policy and includes remote
readback plus a final exact three-asset inventory check.

`stage_task_result` now reads the source CSV once and derives both the
uploaded immutable snapshot and binding from those same bytes. It refuses
partition-first staging when the intent is legacy schema v1/v2 and has no
provenance. A retry can verify and reuse an already-published identical
binding; conflicting bytes or metadata fail closed.

`restore_task_result` now requires the binding for schema-v3 intents, checks
the exact Release inventory, restores the CSV through the existing manifest
and SHA-256 verifier, then verifies that the binding matches the restored CSV
and the provenance read from the durable intent. Legacy v1/v2 task results
retain their prior two-asset restore path. If publication stops after the CSV
pair but before the binding asset, restore is blocked; staging can resume only
when the same local result bytes are available. No automatic recollection is
introduced.

This binding is a cryptographic consistency link, not a signature or WORM
guarantee: GitHub Releases remain mutable by privileged actors. It also does
not close the remaining full-registry/full-partition-corpus bootstrap gap.
No tests, Actions, live Release operations, Wordstat API calls, worker cutover,
or production changes were performed for D54.


## D55 audit — crash windows and compatibility corrections

A static crash-state audit found and corrected three integration defects in the
D54 implementation:

1. The binding publisher's local JSON write had an indentation defect. It is
   corrected; the serialized binding is newline-terminated JSON.
2. The generic `download_partition` reader normally requires exactly two
   assets. Schema-v3 task results now invoke its additional-asset mode only
   after the task-result inventory gate has established the exact expected
   three assets (CSV, generic manifest, provenance binding); the inventory is
   checked again after download. This does not permit arbitrary third assets.
3. The prior legacy recovery path for a Release containing only its CSV asset
   (crash before generic manifest upload) was restored for schema-v1/v2
   intents. Schema-v3 results do not use that legacy repair path and are not
   exposed until their provenance binding exists.

Binding validation now also rejects bool-as-int substitutions and malformed
digest types, rather than relying on Python's permissive equality semantics.

The intended recovery states are:

- No intent and no result: collection may start.
- Intent without result: ambiguous paid attempt; automatic recollection stays
  blocked.
- Legacy result with CSV only: verify intent, finish the generic manifest,
  then restore the verified pair.
- Schema-v3 result with CSV/manifest but no binding: restore stays blocked;
  staging may resume only from the same local CSV bytes.
- Complete schema-v3 result: exact three-asset inventory, generic manifest
  byte verification, request-ledger verification, then provenance-binding
  verification against the restored CSV.

Concurrent identical publishers may still encounter a harmless upload race:
one can receive an upload error after another publishes the same binding.
A subsequent retry verifies and reuses the already-published identical asset.
Different CSV bytes or different provenance are rejected. This is not a
distributed lease or WORM guarantee; privileged Release mutation and the
cross-resource race limits remain.

No tests or GitHub Actions were run. No live Releases, Wordstat API calls,
production worker changes, workflow changes, or production cutover were made.



## D56 audit — provenance handoff and coordinator wiring

A static trace across the task store, adapter and partition coordinator confirms
that the durable provenance values are preserved at the task-result boundary:

- The partition-first adapter creates canonical region, UTC collection time and
  the stable task CSV filename before the first paid request, then passes that
  exact object to the schema-v3 intent marker.
- `stage_task_result` reloads provenance from the verified intent Release and
  binds it to the exact staged CSV bytes. It does not derive provenance from
  local file timestamps.
- `restore_task_result` verifies the result binding against both the restored
  CSV and the intent provenance. The public restore helper currently returns
  only the CSV path; the adapter's stage callback returns provenance metadata.
- The coordinator independently checks its supplied region/time/source filename
  against its durable `pipeline_runs.config_json` marker, then propagates
  those values into the partition manifest and Release v3 provenance. A
  finalized-run retry is verification-only and must match the original source
  digest and provenance.

The audit also confirms a material integration gap: the adapter's current
`import_result` partitioned branch still calls the legacy
`publish_partitioned_csv` backend. It does not call
`import_restored_task_result_csv`, does not pass the verified task provenance
to that coordinator, and therefore does not exercise the coordinator's
`pipeline_runs` provenance binding. The coordinator is not yet wired into
the worker lifecycle. Consequently, D53–D55 establish task-result provenance
durability, but do not establish end-to-end provenance continuity through the
new partition-first coordinator in the active adapter.

There is a second prerequisite before wiring: the coordinator requires a
complete restored partition corpus matching the central registry catalog.
The current adapter only receives a partition directory; it does not itself
bootstrap and verify the registry snapshot plus complete corpus. Wiring the
coordinator directly into `import_result` without that orchestration would
risk treating a partial directory as a complete corpus and is not safe.

Required integration sequence:
1. Resolve the stable task ID from the deterministic collection run ID.
2. Read the verified schema-v3 provenance from the durable task intent (and
   retain the result-binding verification performed by task-result restore).
3. Bootstrap the exact registry snapshot and complete partition corpus using
   the strict restore orchestration before coordinator invocation.
4. Pass the original `region_id`, `collected_at` and `source_file`
   unchanged; never regenerate a timestamp or infer it from file metadata.
5. Call the new coordinator only after the task CSV has been restored and
   verified; preserve the task-success-after-import ordering.
6. Keep production partitioned import disabled until this adapter/worker
   integration and full query-parity/recovery tests are implemented and
   executed in an approved environment.

D56 was a static audit and documentation update only. No tests, Actions, live
Releases, Wordstat API calls, worker/workflow changes, production database
changes or cutover were performed.



## D57 bridge design — verified task result to isolated partition runtime

The bridge must be a storage-layer orchestration boundary, not a direct
replacement of the adapter's current importer call. The existing
`restore_partitioned_runtime(repo, database, partition_dir, runner)` is the
required corpus bootstrap primitive: it restores the latest registry snapshot,
requires marker-v2 checkpoint verification, opens that exact registry
read-only, and restores the complete catalog-defined partition corpus. It
rejects missing snapshots and legacy/unbound checkpoints.

The safe bridge sequence is therefore:

1. Resolve exactly one task ID from the deterministic collection `run_id`;
   reject zero or multiple matches.
2. Call `restore_task_result(repo, task_id, task_result_dir)`. Continue only
   with the returned regular CSV path; a missing result or ambiguous paid
   attempt is a hard stop, never a collection fallback.
3. Call `restore_task_provenance(repo, task_id)`. Require schema-v3
   provenance and compare its canonical region with the adapter's configured
   region. Do not construct a replacement timestamp or filename.
4. Invoke `restore_partitioned_runtime` against dedicated, isolated registry
   and partition-corpus paths. Do not point its database argument at a live
   worker database: registry restore atomically replaces that path with the
   latest snapshot before the coordinator mutates it.
5. Open the restored registry database read/write only after runtime restore
   has returned ready. Invoke `import_restored_task_result_csv` with the
   restored CSV, deterministic run ID, original provenance fields and a
   separately generated verification timestamp.
6. Return success to the task-batch state machine only after the coordinator
   reports success. The caller must then persist/publish the updated registry
   snapshot through the existing registry snapshot lifecycle before discarding
   the isolated working state.
7. On any failure, retain the durable task result and intent. A retry repeats
   restore-first and reuses the same CSV/provenance; it must not invoke the
   collector. If the partition Release already exists, coordinator recovery
   verifies/restores it before local partition creation.

Important boundary conditions:

- `restore_partitioned_runtime` is a bootstrap/restore operation, not a
  merge operation. Its database destination must be a disposable isolated
  workspace or a path whose replacement is explicitly intended.
- The coordinator mutates the restored registry in place. Its updated
  `observation_partitions`, compact observation index, keyword dictionary and
  finalized run marker must be durably snapshotted before the isolated
  database is discarded.
- A complete corpus restore is performed against the registry snapshot that
  was restored in the same bridge invocation. Do not reuse a directory from a
  different snapshot or assume that a previous directory is still current.
- The task-result binding verifies CSV bytes and provenance; the coordinator
  independently binds those values to its run marker and Release v3. These
  checks are complementary and both remain mandatory.
- The bridge must not call `stage_task_result` again for an already restored
  result unless staging is specifically needed to resume a known incomplete
  publication with the exact same local bytes.
- This orchestration is not yet implemented in the adapter or worker. In
  particular, the current worker owns a mutable registry database and has an
  established snapshot-publication lifecycle; replacing that database with a
  scratch restore requires an explicit handoff/merge design. Do not wire the
  bridge by simply calling `restore_partitioned_runtime` on the worker's
  active database path.

D57 is a design/audit checkpoint only. No adapter, worker, workflow, runtime
or production code was changed. No tests, Actions, live Releases, Wordstat API
calls, production database changes or cutover were performed.


## D58 audit — registry snapshot handoff, parent guard and no-merge boundary

A static review of `registry_snapshot_store.py`, `partitioned_runtime_restore.py`,
`partition_corpus_restore.py` and the partition import coordinator establishes
the following behavior.

### What the current snapshot protocol guarantees

- `restore_partitioned_runtime` restores the latest committed registry
  snapshot into the supplied database path. The restore implementation writes
  a verified temporary SQLite file and atomically replaces that destination.
  The destination must therefore be disposable/isolated; it must not be a
  worker's active database with uncheckpointed WAL/SHM/journal state.
- The runtime then restores the complete partition set named by that exact
  registry catalog and binds the corpus to the restored snapshot identity and
  catalog checkpoint.
- `upload_registry_snapshot` accepts an optional
  `expected_parent_snapshot_id`. It restores the current remote head, rejects
  a stale parent, and checks that the candidate preserves required parent
  identities/history. Immediately before publishing the commit marker it
  checks the remote parent again.
- The parent-descendant check protects append-only registry tables, task
  identities and attempt monotonicity, pipeline run identities, batch-task
  links, API reservation identities and non-regressing queue cursors.
- Before a snapshot is committed, `_verify_publishable_registry_snapshot`
  requires durable external histories to be verifiable and the queue journal
  to be fully replayed.

### What it does not guarantee

This protocol is not a three-way merge and does not import changes made in a
separate live SQLite database into the isolated candidate. The descendant
check is a preservation gate, not a row-level merge algorithm. Some mutable
business state is intentionally allowed to change; the guard does not make
arbitrary concurrent edits commute.

The parent check is optimistic, not an atomic compare-and-swap across GitHub
Releases and Git refs. The implementation explicitly relies on official
writers being serialized by a shared workflow concurrency group. A final
parent recheck narrows the race but cannot eliminate the interval between that
check and commit-marker publication.

Consequently, a scratch database restored from parent P and modified by the
partition coordinator may be published as child C only if P is still the
expected remote head and the candidate passes all durable-history and
descendant checks. If another writer publishes P2 or makes independent
unreplayed changes, the correct response is to reject/rebase/replay; never
overwrite the newer head with the scratch copy and never assume the snapshot
uploader merged it.

### Required handoff protocol before adapter activation

1. Keep task collection/result recovery independent and restore-first. Do not
   hold a registry publication lock while making paid Wordstat requests.
2. Enter the same serialization boundary used by every official registry
   writer. The boundary must cover: restore latest parent, restore its complete
   partition corpus, run the API-free coordinator, validate histories, and
   publish the child snapshot. A per-process mutex is insufficient for
   independent GitHub runners.
3. Record the exact `snapshot_id` returned by restore and pass it unchanged
   as `expected_parent_snapshot_id` to snapshot publication. Generate a new
   unique child snapshot ID; do not reuse an ID for different SQLite bytes.
4. Publish the isolated candidate only after the coordinator has finalized
   the run and all durable queue/task journals represented by that candidate
   have been replayed and verified. A failed publication must leave the task
   result and intent intact for restore-first retry.
5. If the parent changed, discard the stale candidate. Restore the new parent
   and complete corpus into a fresh isolated workspace, replay durable events,
   and re-apply the import using the same task CSV and provenance. Do not
   transplant selected tables from the stale candidate by ad-hoc SQL.
6. Only report task/batch success after the child registry snapshot has a
   verified commit marker and its readback succeeds. Coordinator success alone
   is not durable registry publication success.

If the production worker must continue mutating a separate active registry
while partition imports run, this single-writer protocol is insufficient:
the project needs an explicit merge/replay design for those mutations before
activation. No automatic merge is implied by the existing snapshot APIs.

### D58 conclusion

The safe near-term design is a serialized, isolated restore-modify-publish
transaction at the orchestration level, with durable task-result CSV and
task-intent provenance retained outside that disposable workspace. It avoids
clobbering the active worker database and avoids silently dropping concurrent
registry changes by rejecting a stale parent. It does not provide atomic
cross-resource CAS; official writers must share the same distributed
serialization mechanism.

D58 is a static audit and contract-document update only. No registry snapshot
was restored or published, no Release was read or written live, and no
Actions,
Wordstat API calls, tests, worker/workflow changes, production database
changes or cutover were performed.


## D59 audit — repository-wide registry writer serialization

The workflow inventory on this branch was reviewed statically. The official
workflow entry points that restore and/or publish the central registry use the
same workflow-level GitHub Actions concurrency group:

`metalliano-wordstat-collection`, with `cancel-in-progress: false` and
`queue: max`.

The group is present in:
- `semantic-expansion-apply.yml`
- `semantic-expansion-approved-enqueue.yml`
- `semantic-expansion-audit.yml`
- `semantic-expansion-candidate-reconciliation.yml`
- `semantic-expansion-collection.yml`
- `semantic-expansion-preview.yml`
- `semantic-expansion-approved-candidate-preparation.yml`
- `wordstat-collection.yml`

The two collection workflows restore the registry before invoking their
durable workers and publish a child registry snapshot afterward, passing the
restored `snapshot_id` as `--expected-parent-snapshot-id`. The apply and
approved-enqueue workflows use the same restore/expected-parent publication
pattern. Audit performs a restore and, in its apply-capable path, restores
again after resetting its checkout before the subsequent operation. The
preparation, reconciliation and preview workflows are serialized with these
writers as well, even though their inspected paths are read-only and do not
publish a snapshot. This is conservative but prevents a read-only workflow
from observing an in-progress official registry mutation if it shares the
same group.

The two test workflows inspected do not publish registry snapshots and do not
need to join the registry writer group for this specific reason. No workflow
file was modified in D59.

### Boundaries and remaining gaps

This establishes a common serialization boundary for the enumerated GitHub
Actions workflows in this repository branch; it does not establish a universal
distributed lock for every possible writer.

- A local CLI invocation, an external automation, a second repository, or a
  future workflow that omits this exact group can bypass the boundary.
- GitHub Actions concurrency is scoped to the repository and concurrency
  group; it does not coordinate arbitrary external writers.
- The optimistic parent check in `upload_registry_snapshot` remains a
  second line of defense, not a cross-resource atomic compare-and-swap.
- The isolated adapter-to-coordinator bridge must execute entirely inside the
  existing serialized workflow run, between its registry restore and final
  registry publication. It must not launch an independent workflow or
  publish the candidate from a separate process outside that run's protected
  lifecycle.
- Before enabling any new registry writer, require an explicit audit that it
  uses this same group, restores the current parent, and supplies that exact
  parent ID on publication.

### D59 conclusion

The repository already has a shared Actions-level serialization convention
for the official registry workflows inspected. This removes the need to
invent a second workflow concurrency group for the adapter bridge. It does
not remove the need for stale-parent rejection, durable-history verification,
or a documented prohibition on uncoordinated external writers.

D59 is a workflow/configuration static audit and contract-document update
only. No Actions were triggered, no workflow configuration was changed, no
Release was read or written live, and no Wordstat API, tests, production
database or worker cutover was performed.


## D60 audit — isolated runtime restore, SQLite sidecars and cleanup

Static review covered `partitioned_runtime_restore.py`,
`partition_corpus_restore.py` and the registry restore/snapshot helpers.

### Verified protections

- Registry snapshots are created through SQLite's backup API, so committed
  WAL pages are included in the consistent snapshot. The temporary snapshot
  is integrity-checked before atomic replacement; failed creation removes the
  temporary file.
- Registry restore downloads into a temporary directory, validates the
  SQLite database, snapshot identity, commit marker, durable histories and
  partition checkpoint, then copies to a unique same-directory temporary file,
  flushes/fsyncs it, integrity-checks it and atomically replaces the requested
  destination.
- Immediately before replacement, the registry restore rejects a symlinked
  destination and any existing `-wal`, `-shm` or `-journal` sidecar. It
  repeats this check after network operations, narrowing the local race window.
  The parent directory is fsynced after replacement.
- Partition corpus restore stages all downloaded partitions in a unique
  temporary directory beneath the destination parent. It validates manifests,
  provenance, hashes, row counts, full catalog and lineage, and rechecks the
  remote inventory and registry snapshot binding before publishing with
  `os.replace`.
- Existing corpus destinations are accepted only after full catalog and
  lineage verification. Partial or inconsistent destinations fail closed;
  they are not repaired in place.
- Staging directories are removed in `finally` on success or failure.
  A concurrent directory publication is accepted only if the winning
  destination independently passes the full verification gates.

### Critical caller-side isolation requirement

The restore primitives protect file replacement but do not themselves
allocate or enforce a disposable workspace. `restore_partitioned_runtime`
accepts arbitrary caller-supplied database and partition paths and delegates
to the lower-level restore functions. It does not prove that the database is
not the active worker registry, that the partition directory is disposable,
or that the two paths are disjoint.

Therefore the adapter bridge must create a unique per-invocation scratch root
inside the serialized workflow, place both the registry database and corpus
under that root, and never pass the active worker database path. The bridge
must also reject symlinked scratch roots/parents and reject path overlap
between the database file, its SQLite sidecars, and the partition directory.
Scratch cleanup must occur only after a verified child snapshot has been
published; on failure, retain the durable task-result CSV and task intent
outside scratch so restore-first retry remains possible. Scratch SQLite files
must not be treated as durable recovery state.

A failed corpus restore can leave its parent directory created, but its
unique staging directory is cleaned. If a target corpus directory already
exists but is partial or invalid, the correct recovery is to remove/quarantine
that disposable target and retry into a fresh path, not to patch it in place.
Do not recursively delete any caller-supplied or active directory.

### D60 conclusion

The underlying restore code has strong atomic-file, integrity, sidecar and
staging-cleanup defenses. The remaining gap is orchestration-level workspace
isolation and lifecycle ownership. This is a hard precondition for adapter
activation, not a reason to modify the low-level restore primitives blindly.

D60 is a static code audit and contract-document update only. No local
database was replaced, no scratch restore was executed, no remote Release
was read or written live, and no Actions, tests, Wordstat API, worker/workflow
changes, production database changes or cutover were performed.


## D61 — isolated runtime workspace primitive

Added `scripts/storage/partitioned_runtime_workspace.py` as a standalone
scratch-workspace owner. It does not invoke GitHub, restore SQLite, publish
snapshots, or integrate with a worker.

- `create_runtime_workspace(parent)` creates a unique `wordstat-runtime-*`
  directory beneath a caller-selected parent, rejects a symlinked parent,
  applies private directory/file permissions where supported, and creates a
  random ownership token in a private marker.
- It returns only fixed child paths: `registry.sqlite` and `partitions/`.
  The database path is guaranteed to be new at allocation time; callers do
  not supply an existing database path to this API.
- `validate_runtime_workspace()` checks the handle type, exact child layout,
  root and marker symlink state, marker contents/token, and child containment.
- `cleanup_runtime_workspace()` removes only a workspace whose ownership
  marker still matches the in-process handle. Successful cleanup requires a
  caller-supplied verified snapshot ID; failed scratch cleanup requires the
  explicit `discard_failed=True` decision. The helper never recursively
  deletes an arbitrary caller-supplied path.
- Durable task-result CSVs and task-intent records must remain outside the
  scratch root. The helper intentionally has no automatic context-manager
  cleanup, so callers cannot accidentally erase scratch before the durable
  publication decision.

### D61 limitations and activation gate

This primitive narrows accidental path reuse and cleanup hazards, but it is
not an OS sandbox, a cross-process lease, or a defense against a hostile
process with the same filesystem permissions. Callers must still run within
the existing serialized workflow lifecycle, keep the parent directory
trusted, and ensure the returned database/corpus paths are the only paths
passed to restore functions. A future bridge must call cleanup with a verified
child snapshot ID only after snapshot readback and task-success ordering are
complete. On failed attempts, it may explicitly discard scratch because the
durable task-result CSV and provenance remain outside it; it must never
recollect merely because scratch was discarded.

D61 changes only this new storage module and this contract document. No tests
were run, no Actions were triggered, no Release or Wordstat API was accessed,
and no worker/workflow, production database, or PR merge/cutover was changed.


## D62 — workspace identity and parent-path hardening

A static review of D61 found that a matching ownership marker alone did not
bind a workspace handle to the same filesystem directory across its lifetime.
The workspace handle now captures the root directory's device and inode at
creation. Validation and cleanup compare the current directory identity with
that captured identity and fail closed on mismatch.

The parent path is now required to exist before allocation. Its lexical path
components are checked for symlinks before the workspace is created, and the
resolved parent must match the normalized absolute path. This avoids creating
scratch content through a symlinked parent alias.

These checks reduce accidental path substitution and stale-handle cleanup
risks. They are not a complete defense against a hostile process running as
the same OS user: a narrow time-of-check/time-of-use race can remain between
the final identity check and recursive deletion. The parent must therefore
remain trusted and workspace permissions must remain private. Do not describe
this helper as a security sandbox or as safe against same-user adversarial
filesystem races.

No runtime restore or cleanup scenarios were executed. No tests were run;
no Actions, Releases, Wordstat API calls, worker/workflow changes, production
database operations, or PR merge/cutover occurred.


## D63 — verified runtime lifecycle bridge

Added `scripts/storage/partitioned_runtime_lifecycle.py` with
`import_task_result_and_publish_snapshot()`. This is an opt-in orchestration
primitive; it is not wired into the task adapter, worker, or any workflow.

Required caller inputs include an already-restored task-result CSV, its
provenance fields, a unique child snapshot ID, and the expected parent
snapshot ID. The function has no collector/API dependency and does not issue
Wordstat requests.

Lifecycle ordering:

1. Validate the durable CSV input and allocate a new owned scratch workspace.
2. Restore the latest marker-v2 registry and complete partition corpus into
   the workspace using `restore_partitioned_runtime()`.
3. Require the restored parent snapshot ID to equal the caller's expected
   parent; stale parent state aborts before import.
4. Open only the workspace registry, import the already-restored task CSV
   through `import_restored_task_result_csv()`, checkpoint/close SQLite.
5. Publish the child registry snapshot with the exact restored parent ID.
6. Require `commit_marker_verified=True`, then independently restore the
   latest registry snapshot into a separate readback file.
7. Require the readback snapshot ID to equal the requested child ID, require
   marker-v2 checkpoint verification, and compare the readback database SHA
   with the upload manifest SHA.
8. Only after all gates pass, remove the owned workspace using the verified
   child snapshot ID.

On any exception after workspace allocation, the function retains scratch and
raises an error containing its path. This is diagnostic scratch, not the
durable retry source: retry must restore the same task-result CSV and
provenance from the task-result store. A failure must never be interpreted as
permission to recollect. The caller remains responsible for task-level
success bookkeeping after this function returns successfully.

The bridge does not eliminate the known non-atomic cross-resource race between
GitHub Releases and Git refs, nor the optimistic parent check's lack of a
distributed CAS. It depends on the existing serialized official workflow
lifecycle. No worker/workflow activation was performed.

No tests were run. No Actions, live Release operations, Wordstat API calls,
production database operations, or PR merge/cutover occurred.


## D64 — retry after an already-published child snapshot

D63 exposed a crash window: the child registry Release can become committed
and the runner can disappear before the parent worker records task success.
On retry, restoring the latest registry then returns the child snapshot, not
the original expected parent. A strict parent equality check would reject
this valid recovery path.

The lifecycle bridge now distinguishes two cases:

- **Normal path:** restored head equals the caller's expected parent. Import
  the durable task CSV, require task run status `succeeded`, publish the
  requested child snapshot with that exact parent ID, then independently
  restore and verify the child.
- **Committed-child retry:** restored head already equals the requested child
  snapshot ID. Run the coordinator's existing succeeded-run verification
  path against the restored full corpus. It must report
  `status="succeeded"` and `idempotent_retry=True`; no new partition
  registration, payload rewrite, or registry snapshot upload is performed.
  The restored registry bytes are hashed and compared with an independent
  latest-snapshot readback before scratch cleanup.

The lifecycle now requires and validates both child and expected-parent
snapshot IDs before allocating scratch. The durable task-result CSV must be
outside the workspace parent, not merely different from the parent directory
path itself.

### Concurrency boundary

This change closes the retry-after-committed-child crash window; it does not
turn the registry publisher into a distributed compare-and-swap. Two
independent writers that start from the same parent and publish different
child IDs can still race between the final parent check and commit-marker
publication. The current protection is optimistic parent revalidation plus
the official workflows' shared GitHub Actions concurrency group. It does not
coordinate arbitrary external processes or other repositories. Such writers
must remain unsupported until a true cross-writer serialization/lease
mechanism is introduced. If a competing child becomes latest, the losing
lifecycle fails closed and retains scratch; it must not overwrite or delete
the winner.

No concurrency test was executed. No tests were run, no Actions or live
Releases were used, no Wordstat API calls were made, and no worker/workflow,
production database, payload-retirement, or merge/cutover change occurred.


## D65 — competing child publication: fail-closed boundary

The registry publisher was audited against a two-writer race. If writer A
publishes a child Release while writer B commits a different child from the
same parent, writer A's lifecycle can restore B as the latest snapshot. It
must not treat B as its own success, overwrite B, or silently retry its
original child publication.

The lifecycle now reports this condition explicitly, including expected
parent, observed latest snapshot, and requested child ID. It aborts before
importing against the wrong parent and retains its scratch workspace. The
durable task-result CSV and provenance remain the only retry source; this
conflict is never a reason to repeat the paid collection.

### Why automatic rebase is not enabled

The partition Release for A's task may already exist even though B's registry
snapshot does not include that partition. Current
`verify_partition_release_inventory()` intentionally requires exact parity
between remote partition Releases/refs and the restored central partition
catalog. Consequently, restoring B's registry and corpus can reject A's
partition Release as an orphan before the importer gets a chance to adopt it.

Relaxing that inventory check globally would weaken orphan detection and
could silently accept unrelated or corrupted remote assets. Reconciliation
therefore requires a separate, narrowly scoped protocol that proves the
orphan partition is exactly bound to the durable task intent (run ID, source
CSV SHA, region, collection timestamp, source filename, row count and
provenance), adopts it into a fresh child of the current latest registry,
then re-verifies exact inventory and lineage before publishing a new
snapshot. The original task CSV must be restored first; no paid collection
is involved.

Until that allowlisted orphan-adoption protocol exists, the safe behavior is
to stop and retain durable inputs, not to auto-rebase. The publisher's parent
check remains optimistic and is not a distributed CAS. The official workflow
concurrency group protects only participating workflows in this repository.

No live conflict was induced and no remote Release inventory was queried.
No tests were run, no Actions or Wordstat API calls occurred, and no workflow,
worker, production database, or merge/cutover changes were made.


## D66 — narrowly allowlisted orphan partition adoption

The runtime restore path now accepts an optional task-bound orphan proof.
The lifecycle bridge derives the source CSV SHA-256 from the already-restored
durable task-result file and passes the run ID plus canonical region,
collection timestamp, and source filename into the isolated runtime restore.

During corpus restore, the allowlist is effective only when that exact run's
Release tag exists and the run is absent from the restored registry catalog.
Before the inventory exception is applied, the restore downloads the actual
Release and validates:
- manifest schema v3 and exact run ID / filename;
- source CSV SHA-256 and canonical task provenance;
- non-negative row and skipped-row counts, including the empty-run rule;
- readable SQLite payload, `PRAGMA integrity_check = ok`, and exact row count.

The inventory checker still requires exact Release/tag-ref parity. It permits
no more than the one explicitly proven orphan; any second orphan, any missing
catalogued partition, malformed Release, or mismatched provenance blocks
restore. If the run is already catalogued, no exception is granted and normal
strict inventory verification applies.

After the corpus is restored, the existing coordinator restores/adopts that
same Release, verifies its bytes again, registers the partition and compact
observation index, then runs the ordinary exact inventory, full catalog, and
lineage checks. Only after these gates does it finalize the run. The lifecycle
then publishes a child snapshot from the current latest parent and performs
independent snapshot readback. The orphan allowlist is not persisted and is
not available to general consumers or normal runtime startup.

This path is restore-first and consumes the durable task-result CSV; it does
not call the collector or Wordstat API. It does not solve the separate
non-atomic two-writer race between final parent revalidation and commit-marker
publication. A competing writer can still win that narrow window; the losing
attempt remains fail-closed and retains scratch for a fresh retry against the
new latest parent.

D66 was statically inspected only. No tests, Actions, live Release operations,
Wordstat API calls, worker/workflow changes, production database changes, or
merge/cutover were performed.


### D66 implementation details and retry identity

The remote partition inventory now excludes the reserved registry snapshot and
task-result Release namespaces (`wordstat-REGISTRY-*` and
`wordstat-TASK-*`) from both Release and Git-ref partition sets. Without
this namespace separation, those independent durable stores could be
misclassified as observation partitions. Partition Release/ref parity remains
strict after the reserved namespaces are excluded.

When a verified orphan is found while a different child snapshot is latest,
the lifecycle rebases the task onto that actual latest registry. It derives a
stable rebase snapshot ID from the caller's requested snapshot ID, run ID and
restored CSV SHA-256. The same identity is reused on retry, so a crash after
the rebase child commits can be recognized as an already-published child
without creating another snapshot or repeating collection. The ordinary
parent-descendant guard is applied against the actual latest parent.

If the remote inventory contains no exact task-bound orphan, a stale-parent
conflict still fails closed. If a previous incomplete rebase left immutable
base assets under the derived ID with different bytes, upload also fails
closed; manual reconciliation is required rather than overwriting assets.


If the conflicting task has no partition Release yet, a successful complete
corpus restore with zero allowlisted orphans is also sufficient to rebase:
the coordinator builds the partition from the already-restored task-result
CSV and then performs the same strict registration and inventory checks.
The before/after orphan counts must match (zero or one); any other remote
inventory discrepancy prevents the lifecycle from reaching this decision.


## D67 — lifecycle task identity and crash-boundary audit

The lifecycle entry point now requires `task_id` and verifies that the
supplied `run_id` equals `task_collection_run_id(task_id)`. Before allocating
the runtime workspace or importing anything, it independently restores the
task CSV through `restore_task_result()` and the schema-v3 provenance through
`restore_task_provenance()`. The caller-provided CSV is accepted only when
its SHA-256 exactly matches the independently restored task-result asset;
region, collection timestamp and canonical source filename must exactly match
the durable intent. The independently restored CSV is the file passed to the
import coordinator.

This closes a trust gap in the previous bridge: an arbitrary local CSV and
caller-supplied provenance could otherwise be presented as if they belonged
to a durable task. The verification reads the task-result Releases and ledger;
it does not invoke the collector or Wordstat API. If the task intent exists but
the result is absent/incomplete, restore fails closed and the paid attempt is
not repeated automatically.

Crash-boundary behavior from static code inspection:

- Before task-result staging: the task intent and request ledger prevent
  automatic takeover; manual reconciliation is required.
- After task-result CSV/manifest/binding publication: restore verifies the
  exact asset inventory and provenance binding before import.
- During partition Release upload: existing assets are read back and must
  match byte-for-byte; partial matching assets can be resumed, differing
  immutable assets fail closed.
- After partition Release but before registry catalog/snapshot publication:
  the task-bound orphan proof can authorize exactly that one partition; the
  coordinator re-adopts it and reruns strict catalog/inventory/lineage gates.
- After registry child commit but before task batch acknowledgement: the
  stable child identity and coordinator's succeeded-run verification path
  prevent a second import or paid collection when that child is still latest.
- If a later writer has already superseded a previously committed rebase child,
  this bridge does not discover/merge historical snapshots by ID. A reused
  deterministic rebase ID may conflict with immutable assets if the candidate
  database now includes a newer parent. The operation fails closed and
  requires reconciliation; it must not overwrite those assets.

D67 remains a static audit and code hardening pass. No tests were run. The
workflow adapter still does not call this lifecycle bridge: production
`partitioned_import` remains disabled, and the old adapter callback still
routes to the legacy partition backend. No Actions, live Release operations,
Wordstat API calls, production DB changes, or merge/cutover were performed.


## D68 — parent-scoped rebase snapshot identity

A retry audit found that the D66 deterministic rebase snapshot ID was derived
from the requested snapshot ID, task run ID and task-result CSV digest, but
not from the restored parent. If that rebase child committed and was later
superseded, a retry against a newer registry could construct a different
database payload under the same immutable Release tag and fail on asset
byte mismatch.

The rebase identity now also includes the exact restored parent snapshot ID.
Consequences:

- Repeating the same task against the same parent derives the same child ID,
  preserving recognition of a committed-child retry.
- If a later writer has superseded that child, a retry against the newer
  latest parent derives a distinct child ID rather than attempting to reuse
  the old immutable Release assets.
- The coordinator still has to prove the task run is already succeeded or
  safely import the independently restored durable task-result CSV.
- The ordinary parent-descendant guard, strict partition inventory,
  catalog/lineage checks, commit-marker verification and independent
  snapshot readback remain mandatory.

This does not add historical snapshot discovery or distributed CAS. It
prevents one specific immutable-tag collision by making the deterministic
rebase identity a function of both task identity and the exact parent state.
A concurrent writer can still win the final publication race; the loser
must retry from durable task-result data against the newly restored latest
parent. No collection retry is implied.

D68 was statically inspected only. No tests, Actions, live Release operations,
Wordstat API calls, worker/workflow changes, production database changes,
or merge/cutover were performed.


## D69 — multi-writer historical snapshot recovery audit

A multi-writer scenario was traced through the current registry snapshot store,
task-result store and lifecycle bridge.

The registry store can enumerate committed registry Releases and select the
latest verified snapshot. The lifecycle bridge restores that latest snapshot,
but it does not expose a verified restore-by-snapshot-ID operation or a
historical task-to-snapshot index. Therefore it cannot currently prove that
an older committed snapshot contains a given task result after several later
writers have published.

It would be unsafe to infer task completion from any of the following alone:
- the existence of a task-result Release (proves durable CSV/provenance, not
  registry import);
- the existence of a partition Release (proves partition payload publication,
  not catalog registration or registry commit);
- the existence of a registry Release tag (does not prove a valid commit
  marker or that its database contains the target task);
- a historical snapshot's timestamp or Release ordering (does not prove task
  inclusion).

Current safe behavior is consequently bounded:
- If the task's committed child is still latest, the lifecycle can use its
  succeeded-run verification path.
- If latest has advanced, the lifecycle restores the latest registry and
  rebases from the independently restored durable task-result CSV, subject to
  the orphan allowlist and full inventory/catalog/lineage checks.
- If immutable assets conflict or any proof is incomplete, it fails closed.
  The durable task-result remains the recovery source; the paid collection
  must not be repeated solely because this import/rebase attempt failed.

Historical committed-snapshot discovery is not implemented in D69. A safe
future implementation needs an explicit restore-by-ID primitive that verifies
Release/tag identity, exact asset inventory, manifest, commit marker, database
SHA-256, SQLite integrity and catalog checkpoint, plus a bounded historical
scan policy. Even then, a historical inclusion result must not replace the
normal rebase onto latest, because doing so would discard later writers'
changes. It may only serve as evidence that the task was committed before;
the latest registry still needs a verified task-presence check or safe
idempotent replay from the durable task-result.

This is an audit finding, not a claim of multi-writer atomicity. The final
parent-check-to-marker race remains non-atomic. D69 was statically inspected
only; no tests, Actions, live Release operations, Wordstat API calls,
production worker/workflow changes, production database changes, or
merge/cutover were performed.


## D70 — verified historical registry restore and run-presence proof

Added two read-only recovery primitives to
`scripts/storage/registry_snapshot_store.py`:

- `restore_registry_snapshot_by_id(repo, snapshot_id, destination, runner=...)`
  restores one exact historical registry snapshot without selecting or
  changing the latest head. It requires a published non-draft Release, exact
  three-asset inventory, stable Release/tag identity, a schema-v2 commit
  marker, a partition-catalog checkpoint, durable-history verification,
  SQLite integrity, SHA-256 readback and a safe atomic local replacement.
  Legacy markerless and marker-v1 snapshots are deliberately rejected.
- `verify_historical_run_presence(database, run_id,
  expected_source_sha256=None)` opens the restored database read-only and
  requires a succeeded Wordstat run, a verified partition-first marker,
  matching source digest when supplied, exactly one catalog partition, and
  matching row count and partition digest.

The second helper is evidence of finalized run presence in that particular
snapshot; it is not proof that the latest registry contains the run and it
does not replace normal rebase/replay onto latest. Callers must independently
restore and verify the durable task-result CSV/provenance before comparing
its digest. Historical inspection must use a separate scratch database path,
never the active latest registry path.

D70 was statically inspected and read back from the staging branch. No tests
were run. No Actions, live Release operations, Wordstat API calls, production
worker/workflow changes, production database changes, or merge/cutover were
performed.

## D71 — multiple orphan partition recovery: batch proof is required

A static audit traced the current single-orphan exception through
`partition_corpus_restore.py`, `partitioned_runtime_restore.py` and
`partitioned_runtime_lifecycle.py`.

The current implementation is intentionally singular at every boundary:
`allowed_orphan` is one exact provenance dictionary; corpus restore downloads
and verifies at most that one run; inventory parity accepts only the resulting
single orphan tag; and the lifecycle independently restores exactly one
task-result CSV and schema-v3 provenance before entering runtime restore.
Changing the argument to a list, or allowing arbitrary extra tags in the
inventory checker, would not establish provenance for the additional runs.

The task-to-run identity is one-way: `task_collection_run_id(task_id)`
derives `WORDSTAT-TASK-<20 hex chars>` from the task ID. A partition Release
tag alone therefore cannot be reversed into a trusted task ID. The durable
task-result store is keyed by task ID and separately validates its schema-v3
intent, exact result asset inventory, CSV binding and request ledger. The
existing lifecycle does this verification for its one supplied task only.

### Required batch reconciliation protocol

A future multi-orphan implementation must perform all of the following
before relaxing the current one-orphan limit:

1. Obtain a complete, paginated inventory of partition Releases/refs and
   separately enumerate durable task-intent/result Releases. Inventory
   retrieval errors or malformed entries must abort; a truncated listing
   must never be treated as complete.
2. For each candidate orphan, derive its run ID from an independently
   enumerated task ID using `task_collection_run_id`. Require a one-to-one
   match between orphan run IDs and durable task IDs; do not infer task IDs
   from tag suffixes or accept caller-supplied provenance as proof.
3. Independently restore every matching task-result CSV and schema-v3
   provenance. Require a complete paid-attempt intent, complete result
   binding and request-ledger verification. Missing, partial, legacy or
   ambiguous task records remain blocked and must not trigger collection.
4. Download every orphan partition into isolated scratch and verify exact
   Release/ref identity, manifest-v3 fields, CSV source digest, canonical
   region, collection timestamp, canonical source filename, row count,
   skipped-row rules, SQLite integrity and payload digest.
5. Compare the complete remote orphan set with the complete independently
   proven task set. Any unknown, duplicate, missing, extra or mismatched
   item blocks the entire reconciliation. Do not publish a partially
   trusted allowlist.
6. Reconcile against the latest verified registry in a deterministic order,
   rechecking the remaining known-orphan set after each durable boundary.
   Each imported run must pass catalog, compact observation-index,
   provenance, full-inventory and lineage verification. A crash must resume
   from durable task results and already-published partition Releases,
   never from a new paid collection.
7. Publish a parent-scoped registry snapshot only after the chosen batch
   transaction boundary is fully verified; independently restore and verify
   the committed snapshot. The batch identity must bind the exact parent and
   the ordered task/run/source-digest set to avoid immutable-tag reuse with
   different database bytes.

### D71 decision and current safety boundary

No code change was made in D71. The current singular allowlist remains
fail-closed and must not be widened. The repository does not yet expose a
verified complete task-ID enumeration primitive, and the active lifecycle is
a one-task import/publish operation rather than a batch reconciler. Implementing
only a list-shaped allowlist would create a trust gap and could admit orphan
partition Releases without proving their durable task results.

Until the batch protocol is implemented and tested, multiple simultaneous
orphan partitions intentionally block runtime restore. Recovery remains
manual/serialized from independently verified task-result Releases; no
Wordstat recollection is authorized by this failure.

D71 was a static audit and contract update only. No tests were run. No Actions,
live Release operations, Wordstat API calls, production worker/workflow
changes, production database changes, payload retirement, or merge/cutover
were performed.

## D72 — durable task Release enumeration audit

The current partition restore inventory already uses GitHub's paginated Release
API and paginated tag-ref API. The task-result store, however, has no
repository-wide task enumerator: its restore functions require a caller-known
`task_id` and inspect only that task's Releases.

A read-only batch enumerator can be built from the two complete inventories,
but the audit found a naming collision that must be resolved first.

### D72.1 — task Release tag namespace collision

The current tag functions are:

- result: `wordstat-TASK-{task_id}`;
- paid-attempt intent: `wordstat-TASK-INTENT-{task_id}`.

The accepted task ID grammar permits the literal prefix `INTENT-`. Therefore
the result tag for task ID `INTENT-example` is exactly the same string as the
intent tag for task ID `example`:

`wordstat-TASK-INTENT-example`.

A repository-wide enumerator cannot unambiguously classify this Release as
one role or the other from its tag. Asset filenames may suggest a role, but
using them to guess identity is not a sound namespace contract, especially
when Releases may be partial or malformed. Any overlap must block enumeration;
it must not be resolved by precedence or heuristic parsing.

### D72.2 — required enumerator behavior after namespace repair

After a versioned, collision-free tag scheme is selected, the read-only
enumerator must:

1. Fetch every Release page and every matching Git tag-ref page using
   pagination; reject malformed pages/items, duplicate tags, drafts,
   prereleases, and Release/ref set mismatch.
2. Parse task IDs only from exact role-specific prefixes and validate each
   against the task ID grammar. Reject ambiguous or duplicate role mappings.
3. Return separate intent and result task-ID sets; never infer a result from
   an intent tag or vice versa.
4. Require every result task to have exactly one intent task. An intent without
   a result remains an explicitly incomplete/ambiguous paid attempt; it is not
   silently dropped or considered safe to recollect.
5. For each completed task, invoke the existing strict restore path:
   schema-v3 intent/provenance validation, exact result asset inventory,
   CSV manifest and result-binding verification, and complete request-ledger
   plus independent anchor verification.
6. Recheck the complete inventory after per-task restores. If any tag/ref
   changes during enumeration, abort the batch and restart from a fresh
   inventory; do not combine observations from different inventories.
7. Return only independently restored CSVs and verified provenance to the
   orphan reconciliation layer. The enumerator itself must not write Releases,
   call Wordstat, repair partial task state, or mutate the registry.

### D72 decision

No code change was made. A generic enumerator written against the current
prefixes would be unsafe because valid task IDs can collide with the intent
namespace. The current task-ID validator and existing Release tags are
unchanged; no migration or rename of durable Releases was attempted.

The next safe step is a backward-compatible namespace migration design:
introduce an unambiguous versioned tag prefix for new task intent/result
Releases, retain exact legacy lookup for known task IDs, and define a
fail-closed policy for legacy namespace collisions before implementing
repository-wide enumeration. Existing paid-attempt intents and task results
must remain recoverable; no tag may be renamed or deleted as part of automatic
recovery.

D72 was a static audit and documentation update only. No tests were run. No
Actions, live Release operations, Wordstat API calls, production worker or
workflow changes, production database changes, payload retirement, or
merge/cutover were performed.
