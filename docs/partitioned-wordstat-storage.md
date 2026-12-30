# Partitioned Wordstat storage

## Goal

Keep the operational registry small while storing the large, append-oriented
Wordstat observation history in independently verifiable SQLite files. Analytics
must be able to read all partitions as one logical observation set without
copying them into one ever-growing database.

## Initial implementation boundary

The first migration primitive is intentionally additive:

- `export_run_partition()` exports one `pipeline_runs.run_id` worth of
  `keyword_observations` into a standalone SQLite database.
- Each partition has its own schema, indexes, row count and SHA-256 checksum.
- `manifest.json` records the run ID, filename, row count, schema version and
  checksum.
- `connect_partitioned_observations()` opens each manifest partition one at a
  time in read-only mode, verifies it, and copies rows in bounded batches into
  a disk-backed TEMP `keyword_observations` table. It does not attach each
  partition. When passed `registry_db`, it attaches the canonical database
  read-only as `registry` and creates TEMP views for its other tables.
- Export never deletes or mutates the canonical registry.

The partition reader remains an additive migration primitive and is not wired
into production workflows. A compatibility context is now available in
`scripts/storage/partitioned_wordstat_compat.py`: callers keep their existing
registry connection and temporarily shadow only `keyword_observations` with
the verified partition-backed TEMP table. Other registry tables and writes
remain on the same connection. `tests/test_partitioned_wordstat_compat.py`
checks SQL result parity for representative queue/analyzer/audit query shapes,
registry writes, and TEMP-table cleanup. The five production consumers have
not yet been switched, and the compatibility path has not been benchmarked.

## Target architecture

1. The central registry retains keyword identity, collection/task state,
   provenance, lineage, and a catalog of partition files.
2. Observation payload rows are stored in immutable per-collection SQLite
   partitions.
3. A shared connection/query layer exposes the union of all partitions to
   analytics, audit and queue planners.
4. Collection workflows write a new partition, validate it, upload it to
   durable storage, and only then atomically mark the corresponding tasks as
   collected in the central registry.
5. Every workflow that mutates the registry restores the latest committed
   registry snapshot before work and persists a validated snapshot afterward.
6. Git tracks code, schema, and reports only; it must not track live SQLite
   databases or collection payloads.

## Referential-integrity migration proposal

The current schema has a foreign key from
`semantic_expansion_lineage.source_observation_id` to
`keyword_observations.observation_id`. The safest target is to retain a compact
identity/locator table in the central registry rather than keep full observation
payloads there:

- `observation_partitions`: one row per collection run, including run ID,
  filename, schema version, row count, SHA-256, durable-storage locator and
  verification timestamp.
- `observation_index`: one row per observation ID, with its run ID and
  partition key. Its primary key preserves the existing observation identity;
  its partition foreign key makes the location resolvable.
- Rebuild `semantic_expansion_lineage` so
  `source_observation_id` references `observation_index.observation_id`.
  Preserve all lineage rows and validate with `PRAGMA foreign_key_check`
  before swapping the migrated tables into place.
- Remove the full observation payload table only after the new index, catalog,
  partition files and all foreign-key checks have been verified.
- Use the compatibility context `use_partitioned_observations()` on the
  existing registry connection to expose verified partitions through a TEMP
  `keyword_observations` table. This preserves current SQL and keeps registry
  tables on the same connection; it is a transitional full-copy reader, not
  the final high-volume query engine.

This is a proposal for the migration design, not an implemented schema change.
Before cutover, inventory every SQL consumer of `keyword_observations` and
migrate/test it against the shared connection layer. The queue planner and
semantic audit are confirmed direct readers; the importer is a direct writer.

## Collection recovery and idempotency

The current importer deletes existing observations for a non-succeeded run
before re-importing. That behavior is unsafe after lineage has referenced those
observations and is incompatible with immutable partitions. The partitioned
writer must not delete or replace a committed run:

1. Persist the raw per-task CSV or a validated local staging partition before
   allowing a task to be considered complete.
2. Build the final run partition and verify SQLite integrity, row count and
   checksum.
3. Upload the partition and manifest to durable storage, then read them back
   and verify exact bytes.
4. In one registry transaction, register the partition and observation IDs,
   record the collection run, and mark only the corresponding tasks collected.
5. If registry commit fails after upload, recovery must reconcile the already
   durable partition; it must not call Yandex again.
6. If a run ID already has a committed partition, identical retries are
   idempotent and changed content must fail closed. Do not silently overwrite
   or delete referenced observations.

The legacy semantic-expansion worker CLI is disabled, and the production
workflow uses `semantic_expansion_durable_worker.py`, which no longer resets
queued tasks outside the queue journal. Task-level CSV staging, restore-first
recovery, deterministic child run IDs and journal-backed task outcomes are
integrated. The separate partitioned observation importer and reader are still
not integrated into production; the partitioned collector cutover remains
blocked on that migration and its parity/performance validation.

## Required invariants before production cutover

- Never mark a task collected before its partition is durable and checksum
  verified.
- A run ID maps to exactly one immutable partition; retries must be idempotent.
- Missing or corrupt partitions fail closed; analytics must not silently return
  partial data.
- Partition exports are additive until the cutover migration is approved.
- WAL databases must be read through SQLite connections or SQLite's backup
  mechanism; never snapshot only the main database file while WAL is active.
- A failed durable upload must leave the task eligible for safe recovery and
  must not cause a second Yandex request automatically.
- Preserve every observation ID and every lineage row through the migration.
- Several existing consumers issue SQL directly against
  `keyword_observations`. They must be migrated to a shared connection/query
  layer; changing only the collection worker is insufficient.

## Validation

Run:

```bash
python -m unittest tests.test_partitioned_wordstat_store tests.test_github_release_store -v
```

The current unit tests cover run isolation, union reads, source immutability,
registry joins, sanitized run-ID collision resistance, checksum validation,
and mocked GitHub Release upload/restore behavior. Additional integration and
fault-injection tests are required before changing any existing workflow.

## GitHub Releases backend (prototype)

`github_release_store.py` stores one partition and its JSON manifest as
assets in a release tagged `wordstat-<run_id>`. Upload reads the assets back
from GitHub and verifies the manifest, size and SHA-256 before returning.
Download verifies the same metadata before placing the file in the restore
directory. Repeating an upload with identical bytes is idempotent; different
bytes for an existing run ID are rejected.

This is **append-only by application policy, not immutable/WORM storage**:
GitHub repository users with sufficient permissions can delete a release or
its assets. Protect Releases through repository access controls and retain an
independent backup for critical data. Uploads for the same run ID must be
serialized; the helper does not provide a distributed lock. A partial asset
upload fails closed and requires operator inspection rather than silently
replacing assets.

The backend is covered by mocked CLI tests, but a real GitHub Release
upload/restore smoke test has not yet been performed. Production task-result,
request-ledger, anchor and queue-journal paths already use the shared Release
backend; the partitioned observation export/catalog path does not yet publish
observation partitions through it. Before enabling that path, verify the
Actions token has `contents: write` for upload and `contents: read` for
restore, then obtain separate approval for a disposable real Release smoke
test and confirm read-back and cleanup procedures.


## Additive observation catalog prototype

The branch now contains `scripts/storage/observation_catalog.py`, an isolated
schema/helper prototype for two compact registry tables:

- `observation_partitions` stores one immutable catalog record per run:
  partition ID, run ID, filename, schema version, row count, SHA-256,
  durable-storage locator and verification timestamp.
- `observation_index` stores each observation ID and its run/partition
  location. A composite foreign key prevents an index row from naming a
  mismatched run and partition.

`register_partition()` validates the manifest row count against the supplied
observation IDs, rejects duplicate IDs and invalid metadata, and registers the
catalog plus index rows under one SQLite savepoint. Exact retries are
idempotent; changed metadata or IDs fail closed. The global observation ID
primary key prevents one observation from appearing in two partitions.

The prototype tests lineage-style foreign-key references against
`observation_index`, invalid references, duplicate IDs, row-count mismatch,
cross-partition ID collisions with rollback, and exact retry behavior.

This remains an isolated prototype: it is not applied to
`data/registry/seo_pipeline.db`, does not rebuild the existing lineage table,
and does not change any collector, importer, planner, audit, or workflow.


## Direct SQL consumer inventory (branch scan)

A repository-wide scan of the Python files at this branch revision found these
direct observation-table consumers that must be migrated or deliberately kept
on the legacy path during cutover:

- Readers: `scripts/analyzers/semantic_expansion_audit.py`,
  `scripts/analyzers/semantic_analyzer.py`,
  `scripts/planners/semantic_expansion_enqueue_approved.py`,
  `scripts/planners/semantic_expansion_prepare_approved_candidates.py`,
  and `scripts/planners/semantic_expansion_queue.py`.
- Writer: `scripts/importers/wordstat_importer.py`. It currently deletes
  observations for a non-succeeded run before importing again; that behavior
  must be replaced before immutable partitions are used.
- Orchestration: `scripts/collectors/semantic_expansion_worker.py` invokes
  the importer and currently resets stale queued tasks to pending. It therefore
  participates in recovery/idempotency even though the direct observation SQL
  is in the importer.
- The enqueue and queue planners also write lineage rows whose source IDs
  currently reference the payload table. Their writes must be tested against
  the compact index after the lineage FK migration.

The scan covered all Python files in the branch tree, not only the storage
package. This inventory is a migration checklist, not evidence that these
consumers have already been adapted. The legacy schema and all existing
production call paths remain unchanged.


The catalog test suite also simulates the SQLite shadow-table cutover: it starts
with a legacy lineage foreign key to the payload table, creates the compact
index, disables foreign-key enforcement before the transaction, copies lineage
to a shadow table referencing the index, swaps tables, and drops the payload
table only inside the same transaction. It then reenables enforcement and
requires an empty `PRAGMA foreign_key_check`. This validates the SQLite
mechanics in an isolated in-memory fixture; it is not a production migration
script and does not establish that all application consumers are cutover-ready.


## Per-task result staging prototype and recovery boundary

The branch adds `scripts/storage/task_result_store.py`. Each task is stored
under its own release tag (`wordstat-TASK-{task_id}`) and a deterministic
asset filename (`wordstat-task-{task_id}.csv`). The underlying release helper
verifies the uploaded bytes by reading them back and checking the SHA-256
manifest. A retry with identical bytes is idempotent; different bytes for the
same task fail closed. Restore verifies the remote manifest and checksum
before placing the file in the local destination.

The task result store is integrated into the production durable Wordstat
worker through injected callbacks. The worker restores an existing result
before collection; if none exists, it reserves and journals each paid request,
collects the CSV, stages it, verifies it by restoring it, imports it under a
deterministic child run ID, and only then journals task success. A task with a
durable staged result is not sent to Wordstat again.

Important limitation: no client-side design can guarantee exactly-once external
API execution if the runner dies after Yandex has returned a response but
before the response bytes reach durable storage. Unless the API offers an
idempotency key or a server-side request lookup, that narrow response-to-stage
window remains inherently ambiguous. The proposed flow guarantees recovery
without a repeat once durable staging has completed; it minimizes, but cannot
mathematically eliminate, the pre-stage crash window. This must be explicit in
operational expectations and fault-injection tests.

The task-level recovery and queue-journal components are integrated into the
production semantic-expansion worker and workflow. The partitioned observation
exporter, reader and catalog remain additive prototypes; the production
importer and consumers still use the central observation table.


## Task recovery orchestration (integrated into production worker)

The branch adds `scripts/storage/task_recovery.py`, a dependency-injected
orchestrator. It restores a task result first; only when no durable result is
present does it collect. A newly collected file must be non-empty, is staged,
and is then independently restored before import. The task is marked collected
only after import succeeds.

Each task receives a deterministic pipeline run ID
(`WORDSTAT-TASK-{sha256(task_id)}`). The import callback is required to be
idempotent for that run ID: a retry after import but before task-status update
must be a no-op at the importer, not a second insertion. The production durable worker now uses this deterministic child run ID
for task imports and checks that the imported child run is succeeded before
recording queue success. The separate partitioned observation catalog and
lineage foreign-key migration remain outstanding; the existing importer still
writes payload rows to the central observation table.

Fault-injection tests cover:
- crash after durable staging but before import: next attempt restores and
  does not call the collector again;
- crash after import but before task status update: retry uses the same run ID;
- staging outage: import and status update are not reached;
- empty collector output: fail closed;
- ordering: stage, import, then mark;
- deterministic run ID and unsafe task ID rejection.

This recovery state machine is used by the production
`semantic_expansion_durable_worker.py` through `batch_orchestrator.py`.
The worker retains parent batch reporting while importing observations under
stable per-task child run IDs and recording task outcomes in the queue journal.
The unavoidable crash window between the external API response and durable
staging remains; once staging is complete, recovery must not call Wordstat
again.


The existing CSV importer was then exercised with the deterministic per-task run
ID in an isolated temporary SQLite database. The test confirms that the first
import inserts the observation and marks the pipeline run succeeded, while an
identical second call returns zero imported rows and leaves exactly one
observation. This validates the current importer's successful-run retry guard
for the proposed per-task ID scheme. It does not validate batch reporting,
pipeline event aggregation, or the full worker transition.


## Parent batch / stable child task run catalog

To preserve package-level reporting while giving every task a stable import
identity, the branch adds an additive registry helper:
`scripts/storage/task_run_catalog.py`.

The relationship is intentionally many-to-many over time:
- one package has one parent `pipeline_runs` row with stage
  `semantic_expansion_batch`;
- each task's imported observations use a deterministic child run ID derived
  from its task ID;
- `semantic_expansion_batch_tasks` records which child task run was included
  or recovered in each parent package.

A task can therefore be recovered by a later package without changing the
stable child run ID or losing the history of the original package. The catalog
refuses to link a child before its importer-created pipeline run exists, checks
foreign keys, and supports idempotent upsert for the same package/task pair.

The helper is used by the production durable worker. Its schema is created
additively in the restored registry at runtime; it remains separate from the
partition catalog, which has not yet been applied to the production registry.


## Compatibility API prototype

`scripts/storage/partitioned_wordstat_compat.py` adds
`use_partitioned_observations(connection, partition_dir)`. It populates the
verified partition union into a TEMP table on the caller's existing connection,
yields that same connection, and drops the TEMP table on exit. This permits
existing unqualified observation SQL to continue working while the main
registry connection retains its normal read/write behavior for all other
tables. Nested activation on the same connection is rejected.

The first compatibility tests compare representative filtering, grouping,
aggregation, ordering, and registry-join queries against the legacy central
table. They also verify that writes to another registry table persist and that
the TEMP shadow is removed after exceptional exit. These tests are committed
but have not been executed. No production consumer has been switched.

No workload indexes are added by the compatibility API yet. Index selection
must follow query-plan inspection and realistic cold-open / index-build /
query-latency benchmarks; the current full-corpus copy remains a known
scalability limitation.

### Queue journal partial-publication and corruption handling (2026-12-21)

Queue journal reads are fail-closed. For every published segment, the reader compares the complete Release asset inventory with the files actually downloaded; a missing, extra, or non-event asset blocks recovery. Each asset must decode as canonical UTF-8 JSON, match the exact event schema and checksum, occupy the filename/segment corresponding to its sequence, and participate in one continuous stream hash chain.

A malformed or truncated asset, checksum/hash-chain mismatch, sequence gap, or Release/tag inventory mismatch prevents both further appends and service replay. The service validates the remote journal before invoking the local SQLite event handler, so corrupt remote state cannot advance the local cursor or apply a queue mutation. Recovery is deliberately manual for a corrupt published asset; the implementation does not silently skip, rewrite, or repair it.

Regression coverage was added for an inventory-listed asset missing from download, truncated JSON blocking subsequent append, and a tampered event blocking service replay before local apply. These tests are committed but have not been executed.

### Queue journal operator repair and replay retry (2026-12-22)

A corrupt published queue asset is never skipped or automatically rewritten. After an operator restores the exact previously verified asset bytes, the next service attempt rereads and validates the complete remote stream before it appends or replays anything. A regression test covers a checksum-valid but broken second-event link: service replay is blocked with zero local handler calls; restoring the original bytes allows the pending operation to append at the next sequence and replay the complete stream.

The SQLite replay cursor and each event's domain mutation remain in one transaction. A transient handler failure therefore rolls back both; a later retry can replay from the unchanged cursor without duplicating a partially applied row. Added tests cover this rollback-and-retry path and successful replay after operator repair. Tests are committed but have not been executed.


### Queue journal cursor versus restored remote stream (2026-12-22)

SQLite replay is intentionally monotonic. Before applying any suffix, the
cursor sequence must not exceed the length of the fully verified remote event
stream, and the cursor hash must equal the event hash at that exact sequence
(or the zero hash at sequence zero). If a restored remote journal is an older
prefix than the local cursor, replay fails closed and preserves both the local
cursor and already-applied domain rows; it does not roll SQLite backward or
reapply prior tasks. A same-sequence hash mismatch also fails closed without
local mutation.

When the remote stream is a valid extension of the cursor's verified prefix,
only events after the cursor are applied. Each suffix event's domain mutation
and cursor advance remain atomic in one SQLite transaction. Regression tests
were added for an older remote prefix, a same-sequence hash mismatch, and
replay of only the unapplied suffix. These tests are committed but have not
been executed. No GitHub Actions, real Releases, Wordstat API calls, or
production database operations were performed.

### Rate-limit history recovery includes completed tasks (2026-12-22)

- Worker preflight now restores durable API request events for tasks in
  pending, queued, failed, and collected states, both before journal
  replay and after replay reconstructs the registry state.
- Completed tasks are included because a registry snapshot can contain task
  completion state while the local rate-limit log is stale or incomplete.
  Their durable request ledgers remain the source for rebuilding limiter
  history; restoring them does not recollect the task or repeat paid requests.
- Added a worker regression test asserting that a collected task outside the
  selected batch is included in preflight.
- Test is committed but not executed. No GitHub Actions, real Releases,
  Wordstat API calls, or production database operations were performed.


### Zero-result and finalized-retry importer semantics (2026-12-22)

- The concrete partitioned-import callback accepts a valid header-only Wordstat
  CSV as an explicit zero-observation result. A file with skipped/malformed
  data and no valid observations is still rejected; `allow_empty` does not
  turn malformed input into success.
- A retry of an already-succeeded import now reports `status="succeeded"`
  from `prepare_registry_import`, matching the persisted pipeline run rather
  than reporting a misleading transient `running` status. Existing rows,
  source metadata, and timestamps remain verified and unchanged.
- Regression tests cover the full callback pipeline for a zero-result CSV and
  the returned status of a finalized exact retry. Tests are committed but
  have not been executed.



### Exact retry preserves original import provenance (2026-12-22)

- The first registry import now stores its original `collected_at` timestamp
  in the run's import marker, alongside the source-file path.
- An exact retry verifies that every persisted observation still carries that
  original timestamp and source-file path. It does not rewrite either value.
- A digest-identical CSV is therefore insufficient to bless a registry whose
  persisted observation provenance was modified between attempts; the retry
  fails closed before partition export or publication.
- Regression coverage mutates the original timestamp and source-file path
  independently and asserts that both retries are rejected.
- Tests are committed but have not been executed. No GitHub Actions, real
  Releases, Wordstat API calls, or production database operations were
  performed.



### Serialized registry-to-partition catalog registration (2026-12-22)

- Partition registration now acquires SQLite `BEGIN IMMEDIATE` before reading
  central-registry observations. The exact registry/partition row comparison,
  existing catalog identity check, and catalog/index write therefore share one
  serialized write transaction.
- A concurrent registry writer must commit before registration obtains its
  reservation; registration then compares against the committed state and
  rejects a stale exported partition instead of registering it.
- Added a threaded regression scenario: one connection holds the write
  reservation and changes an observation after partition export; registration
  waits, observes the changed row, rejects the stale partition, and leaves no
  catalog entry.
- SQLite serializes writers only within the same database file. This is not a
  distributed lock across separate registry copies, GitHub Releases, or
  external writers that bypass this database.
- Tests are committed but have not been executed. No Actions, Releases,
  Wordstat API calls, or production database operations were performed.


### Finalization snapshot and partition recheck (2026-12-22)

- Catalog verification now reads catalog metadata, compact observation index,
  and registry provenance from one SQLite read transaction rather than
  potentially mixing independently committed snapshots.
- The finalizer already serialized registry writers with `BEGIN IMMEDIATE`;
  its exact value/provenance checks remain inside that reservation. It now
  hashes the partition again after reading and comparing all partition and
  registry rows, immediately before changing the run to `succeeded`.
- Added regression scenarios for a registry writer that commits while the
  finalizer waits for its write reservation, and for partition bytes changed
  after the initial digest check. Both must leave the run in `running`.
- The filesystem is not transactionally locked by SQLite: a hostile external
  process could still mutate the partition in the tiny interval after the
  final digest check. The operational invariant remains that published
  partitions are immutable and writers use atomic publication. This hardening
  narrows and detects the verification race; it is not a cross-resource
  atomic transaction.
- Tests are committed but have not been executed. No Actions, Releases,
  Wordstat API calls, or production database operations were performed.


### Cross-process partition manifest serialization (2026-12-22)

- Exporters targeting the same partition directory now acquire a SQLite
  `BEGIN IMMEDIATE` lock in a dedicated sidecar database for the complete
  export and manifest publication.
- The lock covers manifest read/modify/write and the immutable per-run file
  check. Concurrent exports of different runs can no longer overwrite each
  other's manifest entries with stale snapshots. The lock is cross-process,
  not merely a Python thread mutex.
- Added a concurrent two-run regression test that verifies both manifest
  entries survive and the unified reader sees the full row set.
- The sidecar lock database is coordination metadata, not a partition asset;
  it is not included in the manifest or uploaded to Releases. The lock
  serializes processes that use this exporter and shared directory. It does
  not coordinate independent copies of the directory or external tools that
  bypass the lock.
- Tests are committed but have not been executed.

### Registry snapshot rollback versus independently published partitions (2026-12-23)

A restored central-registry snapshot and the partition Release inventory are two
independent durable histories. The current snapshot publisher records the SQLite
file, its manifest and a commit marker, but it does not record a complete,
content-bound checkpoint of the partition Release inventory. Therefore neither
Release creation timestamps nor snapshot tag ordering proves that a registry
snapshot contains every partition published before or after it.

A partition that exists remotely while the restored registry snapshot predates
its registration is not, by itself, proof that the corresponding collection run
completed. The partition file contains observation payload and compact
observation provenance, but it does not carry the full central-registry state:
the `pipeline_runs` lifecycle/configuration row, the source-import marker and
digest, queue/task journal state, task-request anchor state, and semantic
lineage/task relationships. Reconstructing those from observation rows alone
could incorrectly resurrect a paid task, mark an incomplete run successful, or
make a stale queue state appear current.

The existing `reconcile_partition_catalog()` primitive is narrower: it verifies
manifest-listed local partition bytes and can register catalog/index identities.
It is not a registry rollback recovery procedure. In particular, it does not
recreate a missing `pipeline_runs` row or establish that a task was durably
reserved and collected exactly once. The partitioned importer finalizer also
requires the prepared run marker, matching legacy observation rows, catalog
metadata and exact row parity; it must not be bypassed during recovery.

**Safe recovery classification**

- **Complete:** the restored registry already contains the run lifecycle row,
  source-import marker, exact observation payload, catalog row and compact index;
  all metadata, row values, provenance and checksums match the verified remote
  partition. Queue/task/anchor histories must independently pass their own
  replay and hash-chain verification.
- **Rebuildable (catalog only):** the run lifecycle row and source-import marker
  are present, the complete legacy observation payload matches the verified
  partition byte-for-byte at the row-value level, and the keyword parents exist;
  only catalog/index registration is absent. In this narrow case the existing
  catalog reconciliation can rebuild the derived catalog/index, followed by
  the normal catalog verification and finalizer. This is not authorization to
  change a run status or replay a paid request.
- **Blocked:** the run row or source-import marker is missing/invalid; source
  digest or task/anchor evidence cannot be tied to the run; payload rows or
  keyword parents are missing; any row/provenance/checksum/catalog identity
  conflicts; or queue/lineage dependencies cannot be proven. Do not synthesize
  a successful run or re-enqueue/recollect the task. Preserve the restored
  snapshot and partition Releases for manual, evidence-based repair.

**Required ordering for any future automated reconciliation**

1. Restore the selected committed registry snapshot through the strict snapshot
   restore path. Separately enumerate and restore partition Releases through
   the strict Release inventory/checksum path; do not infer one inventory from
   the other.
2. Build a read-only reconciliation report. For each manifest entry, verify
   the exact partition schema, SQLite integrity, row count, run identity,
   checksum, full observation tuples and registry/catalog parity. Also inspect
   `pipeline_runs`, source-import marker/digest, keyword parents, task request
   anchors, queue journal cursor/hash chain, and lineage dependencies.
3. Permit only the narrow catalog/index-only repair described above. Make no
   automatic changes for missing run/task/queue/anchor evidence. Do not infer
   success from a partition's existence or its Release timestamp.
4. After any permitted derived-index repair, rerun the complete read-only
   verification. Keep the payload table and production worker cutover unchanged
   until a separate, explicitly approved migration proves all consumers and
   recovery paths work without it.

**Current limitation:** there is not yet a cross-store checkpoint tying a
registry snapshot to a specific committed partition-inventory generation.
Consequently a general automatic rollback/reconciliation algorithm is not
implemented. The conservative behavior is to stop on missing lifecycle or
payment/idempotency evidence rather than risk duplicate paid collection or
false success. This section documents the audit result; it does not perform
reconciliation or modify production data.

### Registry-to-partition inventory checkpoint design (2026-12-23)

The next recovery primitive should bind each committed registry snapshot to the
exact partition catalog state contained in that SQLite snapshot. This is a
content checkpoint, not a timestamp or a claim that every remote Release still
exists.

**Checkpoint payload (version 1 proposal)**

Build the checkpoint from the consistent SQLite backup file, not from a live
connection to the mutable source database. Read
`observation_partitions` in deterministic `run_id` order and serialize each
row as the exact tuple:

`partition_id, run_id, file_name, schema_version, row_count, sha256, storage_locator`.

The canonical JSON representation must use UTF-8, sorted object keys, compact
separators, no NaN/Infinity, and a fixed schema version. Compute SHA-256 over
those canonical bytes. Store the digest, row count, distinct run count, and
checkpoint schema version in the registry snapshot commit marker. The marker
continues to bind the snapshot ID, SQLite filename, byte size and SQLite SHA-256.

If the catalog table is absent, malformed, contains duplicate run identities,
invalid digests, or rows that violate the expected types, checkpoint creation
must fail closed. An empty catalog is valid only when the table exists and is
well-formed; it must not be confused with a pre-catalog legacy database.

**Restore verification**

After downloading and integrity-checking the SQLite snapshot, recompute the
checkpoint from the downloaded database and compare every checkpoint field
with the committed marker before replacing the destination. A mismatch means
the marker and database do not describe the same catalog state; preserve the
current destination and fail closed. Existing schema-version-1 markers remain
readable under their existing checks, but they must be reported as
`checkpoint_status=legacy_unbound`, never silently upgraded or described as
having inventory binding.

**Reconciliation use**

The checkpoint gives the exact expected catalog inventory of that snapshot.
After restoring partition Releases, compare each expected catalog row with the
remote Release manifest identity and the restored local bytes. Report at least:
- expected catalog runs missing remotely;
- remote partition runs absent from the snapshot catalog;
- run/file/schema/row-count/SHA-256/storage-locator mismatches;
- catalog entries whose local partition is absent, corrupt or has incomplete
  observation provenance.

A snapshot's checkpoint does not itself authenticate a remote partition asset.
The strict Release inventory, manifest, checksum and SQLite integrity checks
remain mandatory. The checkpoint also cannot recreate queue, task, anchor,
lineage or source-import state; those remain separately verified dependencies.

**Generation and concurrency semantics**

The digest is a content identity, not a monotonically increasing generation.
Two snapshots with identical catalog rows intentionally have the same
checkpoint digest even if created at different times. A changed catalog has a
different digest. No wall-clock ordering is used to infer parentage. If a
future monotonic generation is needed, it must be allocated transactionally in
the central registry and included in the snapshot; it must not be synthesized
from GitHub Release timestamps or runner IDs.

**Publication protocol**

1. Create the consistent SQLite backup.
2. Compute the catalog checkpoint from that backup and validate its structure.
3. Upload and read-back verify the SQLite database and ordinary manifest.
4. Publish the commit marker containing both the SQLite identity and catalog
   checkpoint; read it back and verify the exact Release asset inventory.
5. On restore, verify the downloaded database against both identities before
   atomic replacement.
6. Only then run the separate remote-partition reconciliation report. Never
   mutate queue/task/anchor state as a side effect of inventory comparison.

This checkpoint is now implemented in
`scripts/storage/registry_snapshot_store.py`.

New registry commit markers use schema version 2 and include
`partition_checkpoint`. The checkpoint is computed from the consistent
SQLite backup that is uploaded, not from the mutable source connection. Its
canonical payload contains the seven catalog identity fields in deterministic
`run_id` order; its marker summary contains the checkpoint schema version,
SHA-256, partition count and distinct run count. Duplicate run/partition
identities, invalid text fields, invalid integer values and malformed SHA-256
digests fail closed. An existing but malformed catalog table is never treated
as empty.

A well-formed empty catalog produces a real, non-null checkpoint with zero
counts. A database with no `observation_partitions` table is explicitly
unbound: new schema-v2 markers record `partition_checkpoint: null`, and
restore reports `checkpoint_status=legacy_unbound`. Existing schema-v1
commit markers remain readable under the original SQLite file identity checks
and also report `legacy_unbound`; they are not silently upgraded. A schema-v2
marker with a non-null checkpoint is recomputed from the downloaded database
and compared exactly before the destination is atomically replaced.

Markerless legacy two-asset snapshots are also classified as
`legacy_unbound`; merely finding a catalog table in an old snapshot does not
retroactively make it checkpoint-bound.

Publication now performs a final remote read-back after the commit marker is
uploaded and verified. It downloads the Release's complete stable inventory,
validates the SQLite/manifest pair again, and compares the downloaded database
size and SHA-256 with the exact local snapshot bound by the marker. This catches
a concurrent delete/re-upload or replacement of a base asset between the
initial upload verification and marker publication. It is still not an atomic
GitHub transaction: a remote asset could theoretically be changed after the
last read-back, so restore independently repeats inventory, manifest, checksum,
marker and Release/tag identity checks before replacing the local registry.

Regression tests cover deterministic ordering, empty versus absent catalog,
duplicate identities, malformed digests, schema-v2 marker contents and
post-marker base-asset mutation. The
existing tampered-marker and destination-preservation tests continue to cover
the restore failure boundary. Tests are committed but have not been executed.
No GitHub Actions, real Releases, Wordstat API calls or production database
operations were performed.

This checkpoint still does not authenticate remote partition assets or prove
queue/task/anchor/lineage completeness. Strict Release inventory, manifest,
checksum and SQLite integrity checks remain mandatory, as do the independent
recovery checks described above. It is an expected-inventory identity, not an
automatic repair mechanism.


### Registry snapshot publisher race audit (2026-12-23)
- Same snapshot_id with different SQLite bytes is rejected by the shared Release uploader: an already-present asset is downloaded and compared by size and SHA-256 before resume. The existing commit marker is then checked against the exact manifest/checkpoint payload; a competing marker cannot be accepted as the caller\u0027s own.
- Same snapshot_id with identical bytes remains an exact retry. Different snapshot IDs use separate Release tags and are independent at the asset namespace level.
- A simultaneous first-time Release creation is not transparently retried: the losing gh release create may receive an "already exists" conflict and stops fail-closed. A subsequent retry discovers the existing Release, verifies any assets already present, and resumes. An empty Release left by the race is incomplete and is not restorable.
- This is collision detection and safe retry, not a distributed lock or atomic compare-and-swap. Writers racing on the same ID can cause one or both attempts to fail and require retry; no automatic deletion or repair is attempted. Different IDs can still contend on GitHub API/rate limits.
- Added synthetic regression tests for conflicting payload reuse, first-create conflict followed by safe retry, and independent snapshot IDs. Tests have not been run; no GitHub Actions, real Releases, Wordstat API calls or production database operations were performed.

### Registry restore cross-checks independent durable histories (2026-12-23)

A registry SQLite snapshot is not, by itself, proof that its independently
published queue journal and per-task request ledgers are present or consistent.
The restore path now runs a read-only durable-history guard against the
downloaded snapshot before the atomic local replacement:

- For every region represented by `semantic_expansion_tasks`, it reads and
  validates the complete segmented queue Release stream and verifies that the
  restored SQLite cursor is an exact prefix of that stream. A cursor ahead of
  the stream or with a different hash blocks restore. A cursor behind the
  remote stream is allowed and reported as requiring replay; restore does not
  apply queue events or mutate the downloaded registry.
- For every task in `semantic_expansion_tasks`, it validates the complete
  task request ledger and verifies the independent anchor chain against the
  ledger head. Missing, extra, malformed, truncated or divergent anchors block
  restore. This check is read-only and does not perform anchor repair.
- Any failure occurs before `os.replace`, so the current destination database
  remains untouched. Successful restore reports task count, queue stream count,
  and how many streams still require replay in `durable_history`.

A snapshot without the semantic task table is explicitly reported as
`durable_history.status=unavailable` for legacy compatibility; it is not
misrepresented as verified. The guard can only enumerate task IDs and region
streams represented in the restored registry. It cannot discover an orphaned
remote anchor or queue stream whose corresponding task/region has been deleted
from the snapshot, nor can it prove that a task's paid-attempt intent/result
state should be replayed into the task status. Those remain separate recovery
checks. Queue replay is still a subsequent explicit service operation.

Regression tests cover a valid but lagging cursor, a cursor ahead of the remote
stream, a divergent cursor hash, and a legacy database without task schema.
Tests are committed but have not been executed. No GitHub Actions, real
Releases, Wordstat API calls or production database operations were performed.


### Task result restore now verifies request ledger and anchor (2026-12-25)

The task-result restore API now validates the complete append-only request
ledger and reconciles/verifies its independent anchor chain itself, after
validating the paid-attempt intent and before returning a durable CSV to its
caller. As in the existing worker preflight, a verified ledger-ahead crash can
complete missing anchor entries; malformed, divergent or anchor-ahead history
fails closed. The same cross-check runs when an intent exists but the result is
absent, before reporting the attempt as ambiguous and requiring manual
reconciliation.

This closes a boundary gap where the production worker already performed
ledger/anchor preflight, but a direct caller of `restore_task_result()` could
otherwise receive a checksum-valid CSV without that function proving the
corresponding request history was intact. The worker's separate preflight is
retained because it restores rate-limiter history for the complete task set
before any new paid request; the result-store check is an additional local
invariant, not a replacement for batch preflight.

A regression test stages a valid result, tampers with a ledger checkpoint,
and verifies that result restoration fails closed. Tests have not been run.
No GitHub Actions, real Releases, Wordstat API calls or production database
operations were performed.


### Reconcile journaled task success against a rolled-back registry (2026-12-25)

The semantic-expansion worker previously skipped durable CSV restoration whenever
the restored registry already contained the deterministic child run with
`status='succeeded'`. The legacy CSV importer also returned immediately for
such a run without comparing its observation rows to the durable CSV. A stale
or partially damaged registry could therefore preserve a success status while
missing or conflicting payload rows.

The recovery path now restores the durable task CSV for every task whose
regional queue journal records a successful outcome, even when a succeeded
child-run row already exists. The importer treats that path as verification:
it recomputes deterministic observation identities and compares the complete
expected observation set (keyword ID, base phrase, region, impressions and
source row) with the existing run rows, and verifies each referenced keyword's
normalized identity. Exact matches remain idempotent; missing, extra or
conflicting observations and missing/mismatched keyword provenance fail
closed. The importer does not silently repair a partially corrupted succeeded
run by inserting or overwriting rows.

For a registry snapshot that predates the child import, the deterministic child
run and observations are rebuilt from the already durable CSV before the
success event is replayed. For a snapshot that claims success but has incomplete
or conflicting observations, recovery stops before queue replay and before any
new paid request. This protects task status and lineage from being advanced on
the strength of a status flag alone.

Synthetic tests cover exact succeeded retry, missing observations and
conflicting observation values. Tests have not been run. No GitHub Actions,
real Releases, Wordstat API calls or production database operations were
performed.


### Reconcile successful task lineage against the complete enqueue journal (2026-12-25)

Queue replay is cursor-based: it applies only events after the registry's stored
cursor. A rolled-back or partially damaged SQLite snapshot can therefore retain
a cursor beyond an enqueue event while losing one or more
`semantic_expansion_lineage` rows. Replaying the stream from that cursor does
not recreate the missing rows, and a foreign-key check alone cannot detect a
lineage row that has simply disappeared.

After queue replay, the durable worker now validates every task with a
journaled successful outcome against the complete regional event stream,
including enqueue events before the local cursor. For each such task it
requires exact set equality between the enqueue event's lineage tuples and
the restored `semantic_expansion_lineage` rows; it also checks task region,
source observation identity/provenance (using the legacy payload table when
present, otherwise the compact observation index), and lineage foreign-key
integrity. Multiple enqueue records for a task are accumulated rather than
silently replacing earlier lineage links; repeated links are compared as a set
against the table's composite identity. The verifier detects the active
`source_observation_id` foreign-key target from SQLite schema metadata:
legacy databases are checked against `keyword_observations`, while migrated
databases are checked against `observation_index` and, while retained, the
legacy payload table as an additional parity source. It opens the registry in
SQLite read-only/query-only mode and rejects symlinked database paths. Missing,
extra, conflicting or dangling lineage blocks the worker before batch
reconciliation, new task selection, or any new paid request. The guard does not
invent or repair lineage.

Regression tests cover intact lineage, a missing lineage row despite an
already-advanced queue cursor, conflicting lineage values, and missing source
observation provenance. Tests are committed but have not been executed. No
GitHub Actions, real Releases, Wordstat API calls or production database
operations were performed.


## Atomic lineage verification at task and batch success (2026-12-25)

The successful-task lineage guard now has two entry points:

- The worker's read-only preflight verifies the complete durable enqueue/outcome
  stream against task identity, lineage rows, source observation provenance,
  and foreign keys before normal recovery proceeds.
- The queue replay path performs the same verification again on the active
  SQLite connection immediately before applying a successful task outcome or
  a batch-finalization event whose resulting status is `succeeded`.

The second check runs after `BEGIN IMMEDIATE` and after validating the current
queue cursor, but before the success handler and cursor advancement. It uses
the same connection and transaction as the outcome/status update. SQLite's
write reservation therefore prevents another SQLite writer from changing
lineage or its source provenance between verification and commit. If the
check fails, the task/batch status update and queue cursor advancement both
roll back; the durable remote journal event remains available for diagnosis
and a later safe retry after repair.

This guard is deliberately limited to success transitions; failed, pending,
and partial batch outcomes do not require a successful-lineage assertion.
The callback receives the full verified event stream, not only the unapplied
suffix, so a rolled-back registry with an advanced cursor is still checked
against the complete enqueue history.

Tests cover the guard executing while a competing `BEGIN IMMEDIATE` writer is
blocked, rollback on guard failure, rejection of a task-success transition
after lineage deletion, and rejection of successful batch finalization after
lineage deletion. These tests are committed but have not been executed in
GitHub Actions or locally. The protection coordinates SQLite writers against
the same database file; it is not a distributed lock across independent
registry copies, and it does not protect against direct filesystem replacement
of the database while a process is running.


### Legacy semantic-expansion state-mutator shutdown (2026-12-25)
- A cross-path audit found that the legacy `scripts/collectors/semantic_expansion_worker.py` CLI was disabled, but its importable `process_pending_tasks()` still performed direct task-status writes and collection outside the queue journal.
- Replaced that legacy implementation with a fail-closed compatibility stub. Calls now raise before database access, collection callbacks, or task-state mutation; production collection remains on `semantic_expansion_durable_worker`.
- Replaced the former legacy behavior tests with a regression test asserting the call fails closed, does not invoke the collector, and leaves task status and pipeline-run count unchanged.
- Static audit of the durable worker, batch orchestrator, task-run catalog, queue enqueue/replay handlers, and semantic-expansion planner found success/task/batch transitions routed through append-before-apply queue journal replay. The importer/partitioned backend may mark a Wordstat child run succeeded only after validating its imported payload/partition; that is distinct from marking a semantic-expansion task successful, which remains journal-guarded.
- Tests were committed but not executed. No GitHub Actions, paid Wordstat calls, real Releases, production database changes, or PR merge were performed.


### Task-scoped importer entry-point hardening (2026-12-25)
- The legacy `wordstat_importer.py` CLI could write child `pipeline_runs` and observation rows directly, bypassing the durable result restore gate. It did not itself change semantic-expansion task status, but could create conflicting child-run state and obstruct/reorder recovery.
- Disabled the direct importer CLI. The reusable `import_csv()` function remains available to the durable worker callback.
- Reserved the deterministic `WORDSTAT-TASK-<digest>` run-ID namespace: imports using this namespace now require explicit `durable_task=True`; the production adapter sets it only in its restore-first import callback. Other manual CSV run IDs retain legacy import behavior.
- Added regression coverage for rejecting unauthorized task-scoped imports and accepting the durable callback path; updated adapter tests to assert the authorization flag is passed.
- This is an application-level guard, not a security boundary against arbitrary Python code with direct filesystem/database access. SQLite remains writable by trusted local code; operational access to the registry must remain restricted.
- Tests committed but not executed. No GitHub Actions, paid Wordstat calls, real Releases, production database changes, or PR merge were performed.


### Multi-topic durable importer authorization parity (2026-12-25)
- A follow-up call-graph audit found that the separate restore-first multi-topic worker called the same task-scoped importer without the required `durable_task=True` keyword. The semantic-expansion adapter already supplied it, so the two durable entry points were inconsistent and the multi-topic path would fail at import after successful collection or restore.
- Updated the multi-topic worker to pass the authorization flag only after its existing restore-first/result-validation path, and strengthened its injected importer test double to assert the flag for both newly staged and restored results, including an explicit empty-result case.
- The flag remains an application-level caller assertion, not a security boundary against arbitrary Python code. Tests were committed but not executed; no Actions, paid Wordstat calls, real Releases, production database changes, or PR merge were performed.


### Production callback trust-boundary and workflow-input audit (2026-12-25)
- Traced the production CLI path for semantic expansion: the workflow invokes `semantic_expansion_durable_worker.py`; its CLI calls `process_pending_tasks_durable()` without supplying a custom `callbacks_factory`, and the default factory builds the repository's standard restore, intent, request-ledger, staging and importer callbacks. The multi-topic CLI likewise uses the default collector/importer/Release functions. Callback injection remains available to trusted in-process callers and tests; it is not exposed as a workflow input. This is not a security boundary against arbitrary code running on the trusted runner.
- The workflow audit found direct interpolation of user-controlled `workflow_dispatch` strings into shell scripts in semantic-expansion collection, audit, candidate reconciliation, approved-candidate preparation and approved enqueue. These values are now passed through step environment variables and referenced as quoted shell variables. A repository-wide workflow scan found remaining input expressions only in step `env` assignments or non-shell metadata/expressions; the approved-enqueue mode expression selects only a fixed `--apply` literal or an empty string.
- Read-back confirmed the workflow edits and environment bindings. No workflow was dispatched, no Actions minutes consumed, and no Yandex API calls or Releases were made. Tests were not run.


### Production branch guard for registry writers (2026-12-25)
- Static audit found that GitHub `workflow_dispatch` can select a branch. Shared concurrency serializes runs but does not guarantee that the checked-out code/schema is current; a dispatch from an old feature branch could restore the newest shared registry snapshot, execute stale writer logic, and publish a newer snapshot containing stale or incompatible state.
- Added a job-level guard requiring `github.ref == 'refs/heads/main'` to the four workflows that publish registry snapshots or mutate shared queue/collection state: semantic expansion apply, approved enqueue, semantic expansion collection, and Wordstat collection. Dispatches from non-main branches are skipped before checkout or any database/Release/API operation.
- Read-only preview/reconciliation workflows remain available on their selected branch. The semantic audit already restricts report persistence to main and does not publish registry snapshots.
- This closes the stale-branch workflow path, not arbitrary local/manual CLI writes or independent external processes. Shared concurrency is still not a distributed lock. No workflow was run, no Actions minutes consumed, and no Releases, Wordstat API calls, production databases, or main-branch files were touched.

### Optimistic parent check before registry snapshot publication (2026-12-25)

Registry snapshot publication now requires an expected parent snapshot ID. The
workflow captures the ID returned by its restore step and passes it to the
publisher. Bootstrap publication passes an empty parent only when restore found
no committed registry snapshot.

Immediately before creating the new snapshot, the publisher independently
restores and verifies the current latest committed registry snapshot into a
temporary directory. Publication fails closed when that head differs from the
expected parent. A retry using the same snapshot ID is allowed; immutable
Release asset verification still requires the retry payload to match the
already-published bytes. This also rejects a bootstrap writer when a committed
snapshot already exists.

This is an optimistic sequential stale-writer guard, not an atomic distributed
compare-and-swap. Two independent publishers can both observe the same parent
before either publishes. The official registry writers remain serialized by
the shared GitHub Actions concurrency group; direct CLI or external writers
must not be run concurrently with them. A caller that deliberately supplies a
false expected parent can still bypass ancestry intent, so the trusted
restore-then-publish workflow remains the supported production path. GitHub
Releases do not provide an atomic transaction spanning head discovery and
asset publication. No workflow, API collection, Release, or production
database operation is performed by this guard itself beyond the normal
read-only Release verification performed during publication preflight.

### Candidate snapshot consistency gate (2026-12-25)

- A parent snapshot ID and a healthy SQLite integrity_check do not prove that the candidate registry has consumed the full durable queue journal. Restore intentionally permits a cursor behind the remote journal and reports queue_replay_required, because replay is a recoverable restore step.
- Snapshot publication now performs a separate read-only verification against the candidate SQLite after parent validation and before creating/uploading the snapshot. It requires the durable-history verifier to be available and requires every regional queue cursor represented by the candidate's tasks to equal the verified remote journal head. A lagging cursor blocks publication; the restore path remains permissive and continues to report replay work.
- Before that check, the publisher compares the candidate database to the restored parent: append-only keyword, lineage, observation, partition and pipeline-event rows must be preserved; existing task identities, pipeline-run identities, batch-task links and queue cursors cannot be removed or regressed. Mutable task status/attempt fields and batch outcomes may advance. The comparison is read-only and fails closed on incompatible schema changes.
- After the base SQLite/manifest assets have been uploaded and read-back verified, the publisher restores the current head a second time immediately before publishing the commit marker. If another writer completed a newer snapshot during the base upload, the marker is withheld and the partial Release remains uncommitted. This narrows the race window but is not atomic CAS: two truly simultaneous writers can still both pass the final read before either marker becomes visible; the official workflow concurrency group remains mandatory.
- For each represented region, publication verification also checks successful task lineage and source-observation provenance against the full enqueue journal; task status, batch-task outcome/link/timestamp, successful child-run status and batch finalization status must agree with the latest durable queue events. The parent comparison also prevents task attempt counters from decreasing. This catches candidates that retain a valid cursor but regress mutable task/batch state or lose successful-task lineage.
- The verifier remains read-only. It does not replay events, repair lineage, or modify task state; the durable worker must complete replay and recovery before publication.
- Scope limitation: regional streams are discovered from regions represented in semantic_expansion_tasks. This check cannot discover a remote queue stream whose every task has been deleted from the candidate database. Independent/manual publishers also remain outside the GitHub Actions concurrency group; GitHub Releases do not provide an atomic compare-and-swap for parent selection. The parent check is therefore still optimistic, not a distributed lock.
- Added regression tests for publication blocking on lagging cursors, missing lineage, task-status rollback, and for ensuring the publication gate runs before asset upload. Tests are committed but not executed. No GitHub Actions, paid Wordstat calls, real Releases, production database changes, or PR merge were performed.

### Compatibility audit: batch journal parity (2026-12-25)

- The publication verifier now checks the full batch lifecycle in each represented regional queue stream, not only task outcome events.
- Every durable `batch_created` event is compared with the exact `semantic_expansion_batch_tasks` membership in the candidate registry. Pending tasks are included; task identities must exist and their region must match the journal stream. This closes the gap where a pending task's batch association could disappear without an outcome event.
- Enqueue events establish initial task statuses, and `task_outcome_recorded` events advance them only when `update_task_status` is true. The verifier checks the resulting status against `semantic_expansion_tasks`, so a candidate cannot regress a task from `queued` to `pending` or lose a later `collected`/`failed` transition. Every task outcome is also compared with its batch association, child run and recorded timestamp.
- Every `batch_finalized` event is checked against the parent pipeline-run status and a recomputed batch summary: outcome counts, total, derived status and SHA-256 fingerprint of the ordered batch-task rows. A registry whose batch rows changed after finalization is rejected.
- The verifier remains read-only. Restore compatibility is preserved: a lagging cursor can still be restored and reported for replay; only publication requires a fully replayed stream. Historical snapshots without the semantic task schema remain classified as unavailable by the restore guard, while the publisher fails closed until the schema is initialized.
- Static compatibility review confirmed that the shared schema initializes `semantic_expansion_tasks` for both Wordstat and semantic-expansion workflows; legacy observations are inserted idempotently and successful-run retries compare against the durable CSV before returning. Existing append-only parent comparisons are consistent with the importer’s `INSERT OR IGNORE` behavior; retries that would change an existing run's observation payload are rejected by importer parity checks.
- Parent-to-candidate comparison also preserves schema migration history and every API rate-limit reservation identity (`request_id`, `service`, `requested_at`) while allowing request outcome/HTTP metadata to be filled in later. Separately, publication verification requires every reservation in each represented task's verified durable ledger to exist identically in the candidate `api_request_log`; missing or conflicting reservations block publication. This prevents a snapshot rollback from silently weakening the global Wordstat request budget.
- Durable-history verification now discovers all published `wordstat-TASK-INTENT-` Releases and cross-checks their Git tag refs, in addition to task IDs present in `semantic_expansion_tasks`. This includes standalone Wordstat workflow tasks, whose deterministic child `pipeline_runs` IDs do not expose the original task ID. Their request ledgers, independent anchors and rate-limit reservations are therefore included in the publication gate. An orphaned anchor Release whose intent Release has itself been deleted remains undiscoverable because the anchor tag contains only a one-way task-ID hash.
- Added regression tests for pending-only batch membership loss, enqueue-derived task status rollback, batch-finalization fingerprint mismatch, standalone intent discovery/tag mismatch, missing global rate-limit reservations, and preservation of API reservation identities while allowing outcome updates. Tests are committed but remain unexecuted; no Actions, paid API calls, Release operations, production DB writes or merge were performed.

### Crash-durable local restore publication (2026-12-25)

- `download_partition()` no longer writes a verified remote asset directly to its final local path. It streams into a uniquely named temporary file in the destination directory, flushes and `fsync()`s the file, verifies exact size/SHA-256, then publishes with `os.replace()`. It also `fsync()`s the destination directory and rechecks the published bytes.
- If the runner stops during download/copy or before atomic replacement, the final path remains absent (or remains the previously verified file); a retry can safely download again. Temporary files are cleaned on ordinary exceptions. A hard process kill can leave an orphan temporary file, but it is never mistaken for the final asset.
- Registry snapshot restore uses the same durability boundary: the staged SQLite copy is streamed and fsynced, integrity-checked, then atomically replaced only after the final remote Release/tag identity and local WAL/SHM/rollback-journal checks. The destination directory is fsynced after replacement.
- Added regression coverage for interruption immediately before local partition publication and immediately before registry database replacement. The tests assert that the destination remains untouched and that a subsequent partition restore succeeds.
- These are local filesystem crash-safety tests only. They do not prove power-loss durability on every filesystem or make GitHub Releases transactional. Tests are committed but have not been executed; no Actions, Release writes, Wordstat API calls, production DB writes or merge were performed.
### D1 — recovery of a request-event published without its checkpoint (2026-12-26)

- The task request ledger reader now recognizes one narrowly defined interrupted publication: all sequence-numbered request events are present and hash-chain-valid, all earlier checkpoints are present and valid, and only the checkpoint for the final schema-v2 `request-event-NNNNNNNN.json` is missing.
- In this exact state, the reader reconstructs the checkpoint from the immutable event payload, publishes it with read-back verification, and then the existing anchor reconciliation repairs the independent anchor before returning request history to the caller.
- This is safe with the current callback ordering: the reservation callback does not return to the Wordstat collector until request event, checkpoint and independent anchor are all durably published and verified. Therefore the specific crash window after event upload but before checkpoint upload is before the HTTP request can begin.
- The repair is deliberately not generalized. Legacy-named events without checkpoints, missing middle events/checkpoints, multiple missing checkpoints, checkpoint-without-event, malformed payloads, checksum/hash-chain mismatches, and anchor-ahead/divergent states remain fail-closed. A missing event cannot be reconstructed from a checkpoint alone.
- Added synthetic tests for recovery of one uncheckpointed tail event and rejection of multiple missing tail checkpoints. Existing legacy uncheckpointed-event rejection remains in place.
- This is a static code change plus committed tests; tests have not been executed. No Actions, real Release writes, Wordstat API calls, production DB writes or merge were performed.


### D2 — distinguish pre-dispatch intent from an uncertain paid request (2026-12-26)

- The collector's production callback order is: reserve the local rate-limit row, publish/verify the task intent, publish/verify the task request event and checkpoint, publish/verify the independent anchor, then return to the collector, which calls `session.post()`.
- A crash after the task intent marker but before the first durable request reservation is therefore before HTTP dispatch. Restore now treats a valid intent with an empty, fully verified request ledger and an empty matching anchor chain as safely resumable; the existing intent marker is reused rather than creating a second attempt marker.
- Once any durable request reservation exists, the request may have reached Yandex. A missing result remains an ambiguous in-progress attempt and automatic recollection is blocked. Corrupt/missing ledger or anchor data still fails closed.
- This inference depends on the trusted production collector preserving the callback order. It is not a guarantee for arbitrary custom collectors or code that bypasses the durable callbacks; those remain outside the supported production path.
- Added synthetic tests for safe resume of intent-only state and continued blocking after a durable request reservation. Tests have not been executed. No Actions, real Release writes, Wordstat API calls, production DB writes or merge were performed.


### D3 — atomic cleanup after a failed CSV import (2026-12-26)

- Static review found that `import_csv()` caught an insertion/validation exception, marked the pipeline run `failed`, and committed the transaction without removing observations already inserted earlier in the same CSV. A failed run could therefore leave a partial observation set in the registry until a later retry.
- The importer now deletes all observations for that stable run ID before committing the `failed` status. This removes rows from the current attempt and residue from earlier failed attempts; the failure record remains available for diagnosis.
- The exact-success retry path remains read-only and requires full row/keyword parity with the durable CSV. Successful imports retain their existing deterministic observation IDs and idempotent retry behavior.
- Added a synthetic SQLite-trigger test that forces an insert failure after a valid first row and asserts that no observations remain while the run is marked failed.
- Tests have not been executed. No Actions, paid Wordstat calls, real Release writes, production database changes or PR merge were performed.


### D4 — queue ownership, replay and concurrent worker audit (2026-12-26)

- Re-audited the complete semantic-expansion batch lifecycle: task selection, preflight request-history restore, batch-created append/replay, task result restore/collect/import, task outcome append/replay, child-run reconciliation, batch finalization and recovery of completed GitHub workflow attempts.
- Distinct batch IDs cannot claim the same task while the first batch is running. The check is repeated inside the journal event application transaction, not only in the caller's preliminary read; a competing claim fails without creating a second batch. Finalization releases the claim, after which a later batch may perform restore-first recovery.
- Repeating creation of the same batch ID with the exact same task set is an intentional recovery path. Its deterministic journal event ID and exact membership checks make the operation idempotent. Reusing the ID with a different task set or after finalization is rejected. Added a regression test asserting that retrying same-batch creation does not append another event or duplicate membership.
- Task outcome changes use previous-outcome/timestamp preconditions and deterministic event IDs. Replay applies each domain transition and advances its cursor in one `BEGIN IMMEDIATE` transaction. A competing transition that no longer matches the expected previous state fails closed. Successful task and batch transitions also recheck lineage while holding the SQLite write reservation.
- Crash boundaries are covered by existing recovery paths: a published outcome/finalization event is replayed on retry; a succeeded child import with a still-pending batch association is reconciled from the durable CSV; a completed GitHub workflow attempt releases its still-running batch claim; incomplete task results remain pending/blocked rather than being marked collected.
- Scope limitation: the batch claim prevents a second *different batch ID* from claiming a task. It is not a distributed mutex between two independent processes deliberately executing the *same batch ID* at the same time. Production relies on the single worker invocation in the collection workflow plus the shared Actions concurrency group; manual or external duplicate invocations against separate registry copies are outside that serialization boundary. The registry/queue journal do not provide a lease/CAS for same-ID worker ownership. Do not run independent manual workers concurrently with the production writer.
- Tests have been added/previously committed but have not been executed. No Actions, Wordstat API calls, Release writes, production DB writes or PR merge were performed.


### D5 — reject unpublished Release containers (2026-12-26)

- Static review found that the shared Release inventory helper queried only asset names. If a tag already referred to a Draft or Prerelease, partition uploads and task-anchor operations could accept it and read back assets even though normal registry discovery deliberately excludes unpublished Releases.
- The shared inventory helper now requests and validates both `isDraft` and `isPrerelease`; either state causes a fail-closed error before an upload, read, or recovery can treat the Release as durable storage. This applies to partition Releases and per-task request-anchor Releases, as well as other callers of the common inventory helper.
- The helper also rejects missing or wrongly typed publication-state fields instead of assuming a Release is published.
- Added synthetic tests for refusing an existing Draft during upload and a Prerelease during restore. The FakeGh fixture now supplies the publication-state fields required by the real CLI contract.
- Release immutability remains policy-based, not WORM: a sufficiently privileged actor can delete/recreate a Release or tag. Snapshot restore checks Release ID and Git tag-object identity during a single restore, and registry marker/checkpoint plus ledger/anchor hashes detect content divergence where a trusted reference exists. GitHub does not provide an atomic transaction or immutable retention guarantee.
- Tests have not been executed. No real Release writes, Actions, Wordstat API calls, production DB writes or merge were performed.


### D83 — fail-closed batch restore for V2 task results

- Added `restore_v2_task_results(repo, task_ids, destination_dir, runner=None)` as a batch wrapper around the individually verified D82 restore API. Task IDs are validated, duplicates rejected, and processing order is deterministic.
- The function performs a complete read-only recovery inspection for every requested task before publishing any local file. It also checks the destination path and rejects symlinks or conflicting pre-existing bytes. If any task is blocked, the batch publishes no files and reports the verified and blocked preflight items.
- Before and after preflight, the function compares the complete task Release inventory. Each actual file restore then re-runs the D82 inspection, payload/binding checks, ledger/anchor reconciliation, per-task Release checks and inventory checks. A final complete inventory comparison is performed after the batch.
- Per-task outcomes are reported as `restored`, `already_present`, or `blocked`. The report also includes verified size/SHA-256, completed and remaining counts, and tasks not attempted after a mid-batch failure. A different existing local file is never overwritten.
- Batch publication is deliberately not a multi-file atomic transaction. If a later restore fails, earlier verified files remain and are explicitly reported; the caller can safely retry the same batch. If a same-byte target appears concurrently after preflight, D82's no-clobber publication accepts it; the batch labels it based on whether the target existed at preflight, so `restored` means absent at preflight and successfully verified at completion, not proof that this process alone created the directory entry.
- This is a static implementation/readback only. No tests were run, no GitHub Actions were started, and no Releases, Wordstat API calls, production databases or PR merge were performed.


### D84 — exhaustive batch restore outcomes and failure reporting

- Hardened `restore_v2_task_results()` so its report retains exactly one item per requested task throughout preflight and publication; successful preflight entries are updated in place rather than discarded.
- If any task fails preflight, every otherwise verified task is explicitly marked `blocked_batch_preflight`; no local result files are published. If an exception interrupts preflight, already inspected-but-not-published tasks become `blocked_preflight_error`, and tasks not reached become `not_checked`.
- If an individual restore fails after publication has begun, the failing task is marked `blocked`, already completed tasks retain their verified outcomes, and every later task is marked `not_attempted`. The report no longer loses the original task identity or leaves silent gaps.
- Rechecked the namespace and inventory gates. The resolver intentionally blocks all task restores when the complete repository inventory is globally classified as blocked (including unrelated incomplete/ambiguous task records). This conservative behavior is retained; D84 does not weaken the global integrity gate or infer that an unrelated partial paid attempt is harmless.
- Reports remain non-transactional across files. A final inventory drift/check error is reported separately after per-task files have been verified; it does not roll back already published local files.
- Static code/readback review only. No tests, Actions, live Release operations, Wordstat API calls, production DB writes or PR merge were performed.


### D85 — exact retry classification for V2 batch restores

- Refined the D82 implementation behind the unchanged public `restore_v2_task_result(...)` API. A private implementation now returns both the verified CSV path and whether this invocation actually created the destination directory entry through `os.link`.
- The batch restore consumes that publication outcome directly. It reports `restored` only when this invocation successfully created the no-clobber link; it reports `already_present` when an identical target existed before publication or appeared concurrently and won the no-clobber race.
- Every successful outcome still requires the exact inspected byte size and SHA-256 at the final path. A different target, symlink, changed Release inventory, altered result binding, or changed ledger/anchor state blocks the restore. No existing file is replaced.
- Repeating the same batch after a partial failure is idempotent at the file level: previously restored identical CSVs are revalidated and reported as `already_present`; unfinished tasks are retried only after the entire batch preflight succeeds again. A changed or incomplete global Release inventory continues to block the batch rather than being interpreted as permission to recollect.
- This remains a per-file no-clobber workflow, not a multi-file atomic transaction. A completed file remains available if a later task fails; the next invocation verifies it against the then-current authoritative Release payload before accepting it.
- Static code/readback review only. No tests, Actions, live Release operations, Wordstat API calls, production DB writes or PR merge were performed.


### D86 — pinned-directory V2 restore publication

- Hardened the V2 task-result publication critical section against destination-path replacement races. The restore opens the destination directory with directory/no-follow flags, pins its device/inode identity, and performs temporary-file creation, target inspection, no-clobber linking, cleanup and directory fsync relative to that open directory descriptor.
- The staged CSV is created with exclusive/no-follow semantics and restrictive permissions, then fsynced and re-read through the pinned directory descriptor before publication. The final target is opened without following symlinks, required to be a regular file, and checked against the exact expected byte length and SHA-256.
- Publication continues to use atomic no-clobber linking. A concurrently created identical target is accepted but not reported as created by this invocation; a symlink, non-regular file or different byte sequence is rejected.
- The destination pathname is checked against the pinned directory inode before returning. If the directory is renamed or replaced during publication, the operation fails closed rather than returning a path that may now resolve elsewhere. A file already linked into the pinned directory may remain there after such a failure; the report must not imply rollback.
- This hardens the single-task publication primitive used by the batch restore. Batch preflight remains a separate best-effort filesystem observation, not an atomic multi-file transaction.
- Static code/readback review only. No tests, Actions, live Release operations, Wordstat API calls, production DB writes or PR merge were performed.


### D87 — repair of pinned-directory restore and batch setup failures

- Static review of D86 found two defects in the newly added local publication path: the staged-file regular-file predicate referenced a nonexistent `os.path.stat.S_ISREG` attribute instead of the imported `stat.S_ISREG`, and the directory-descriptor cleanup line contained an invalid trailing token. Both were corrected; the descriptor is now closed by the `finally` block.
- The batch restore's destination-directory creation and pre-publication recheck are now inside an exception boundary. Permission errors, missing/unavailable parents, path replacement and other setup failures produce a structured `preflight_error` report; every previously preflight-verified task is marked `blocked_preflight_error`, no task CSV publication is attempted, and `remaining` stays equal to the requested batch size.
- Read-back of the updated source confirmed the invalid predicate and malformed cleanup token are absent, the correct regular-file predicate is present, and the destination setup failure is explicitly reported.
- This is a static source/read-back correction only. Tests and compilation were not run; GitHub Actions, live Releases, Wordstat API calls, production DB writes and PR merge were not performed.


### D88 — explicit final inventory verification state for batch restore

- The V2 batch restore report now initializes `final_inventory_verified` to `null` while the final repository-wide inventory check has not yet completed.
- A successful exact comparison against the preflight inventory sets the field to `true`. Inventory drift or an exception during the final inventory read sets it to `false` and retains the distinct terminal statuses `completed_with_inventory_drift` or `completed_with_inventory_check_error`.
- The existing `completed` count continues to mean locally restored and byte-verified task files; it does not imply the final remote inventory gate passed. Consumers can now distinguish local file completion from repository-wide verification without inferring from an error string.
- After a process crash, the in-memory report is not durable. A retry reconstructs the result by re-running full preflight against authoritative task Releases and comparing each existing local CSV by exact size/SHA-256; identical files are classified `already_present`, changed files or source inventory fail closed. No paid recollection is authorized by this restore API.
- Static source/read-back review only. Tests and compilation were not run; no Actions, live Releases, Wordstat API calls, production DB writes or PR merge were performed.


### D89 — bind task inventory snapshots to Release and Git tag identities

- The complete task inventory now retains an identity tuple for every task namespace tag: tag name, published GitHub Release numeric ID, Git tag reference object SHA and object type.
- Paginated Git ref responses are preserved as structured entries rather than reduced to ref-name strings. Malformed or missing tag-object identity is rejected. The pure classifier retains compatibility with callers supplying name-only refs, but those entries explicitly carry null object identity; the live fetch path always supplies and validates the GitHub object metadata.
- Inventory equality checks in V2 inspection, single restore and batch restore now detect deletion/recreation of a Release under the same tag (Release ID changes) and retargeting/recreation of the Git tag under the same name (tag object SHA/type changes). Existing per-Release exact asset inventory, manifest, CSV digest, result binding, intent provenance and ledger/anchor validation remain required; identity tuples do not replace payload validation.
- The identity snapshot is still observational, not an atomic GitHub transaction or CAS. A privileged actor may mutate a Release or tag in the narrow interval after the last read; repeated inventory checks reduce and detect many races but cannot eliminate that distributed race.
- Static source/read-back review only. Tests and compilation were not run; no Actions, live Release operations, Wordstat API calls, production DB writes or PR merge were performed.


### D90 — bind task inventory snapshots to Release asset identities

- The complete paginated task Release inventory now retains the asset identity list for every task namespace Release, not only the Release ID and Git tag object identity.
- Each asset snapshot records numeric asset ID, exact filename, byte size, GitHub-reported SHA-256 digest when available, upload state and update timestamp when available. Asset names and IDs must be unique within a Release; malformed or missing asset inventory, invalid IDs/sizes/states, malformed digests and duplicate identities fail closed.
- The task inventory schema is now version 3. Because V2 inspection, single restore and batch restore compare complete inventory reports before/after their payload operations, these gates now detect same-filename asset replacement (new asset ID), changed size/digest/state/update timestamp, and Release asset addition/removal. Existing downloaded-byte SHA-256, manifest, result-binding, provenance and ledger/anchor checks remain independently required.
- GitHub's asset digest and update timestamp may be absent on older assets; the snapshot preserves null rather than fabricating metadata. In those cases the strict downloaded-byte and task result-binding checks remain the content-integrity authority. The snapshot is observational, not a transactional lock or CAS; mutation after the final inventory read remains a theoretical race.
- Static source/read-back review only. Tests and compilation were not run; no Actions, live Release operations, Wordstat API calls, production DB writes or PR merge were performed.


### D91 — pin V2 task recovery downloads to exact GitHub asset IDs

- Added `download_release_asset_by_id()` to the Release storage layer. It requests the exact numeric GitHub Release asset ID through the API with the binary-content Accept header, captures raw bytes, creates the local file exclusively with no-follow semantics and restrictive permissions, fsyncs it, and checks exact inventory size plus GitHub SHA-256 digest when available.
- Extended `download_partition()` with an opt-in pinned-asset mode. V2 task recovery supplies the CSV and manifest asset identity records from the complete D90 inventory snapshot; the helper downloads those exact IDs rather than resolving by filename. The downloaded subset must match the pinned names, and the complete Release name inventory must remain stable during that operation. Manifest schema, run ID, file name, size and SHA-256 validation still run unchanged.
- V2 intent marker and result-binding downloads are also pinned to their exact inventory asset IDs. Their existing schema-v4 provenance and result-binding validation remains mandatory. The single-task restore repeats the same pinned downloads from its own fresh inventory snapshot after the independent inspection pass.
- This closes the filename-replacement ambiguity between inventory and download: a replacement asset under the same filename has a different ID, while a request for the old ID cannot silently resolve to the replacement. The final complete inventory comparison still detects repository changes during the recovery operation.
- The API response is handled as raw bytes (not text or shell redirection). Missing/invalid raw-byte output, wrong size, wrong GitHub digest, unsafe target or mismatched asset selection fails closed.
- The endpoint is addressed by asset ID, but this remains a sequence of remote reads, not an atomic GitHub snapshot or distributed CAS. A privileged actor can still mutate repository state after the final inventory read. No recollection authorization is introduced.
- Static source/read-back review only. Tests and compilation were not run; no Actions, live Release operations, Wordstat API calls, production DB writes or PR merge were performed.


### D92 — clean failure semantics for asset-ID downloads

- Hardened `download_release_asset_by_id()` so the destination basename must equal the inspected asset filename.
- After exclusive creation, the helper pins the created file's device/inode identity. It verifies that the path still names that regular file before accepting size and SHA-256 checks.
- If writing or post-write validation fails, cleanup removes the destination only when it still names the exact inode created by this invocation. A replaced path, symlink or unrelated file is not unlinked. This prevents a failed/partial binary response or disk-write/verification error from leaving an unverified download that could be mistaken for a completed asset on retry.
- The V2 recovery path remains restore-only: missing/replaced assets, malformed payloads, byte mismatches, ledger/anchor drift and inventory drift block recovery. No code path in D81-D92 authorizes a new paid Wordstat request; `recollection_authorized` remains false.
- Static source/read-back review only. Tests and compilation were not run; no Actions, live Releases, Wordstat API calls, production DB writes or PR merge were performed.



### D93 — public recovery entry points enforce namespace selection

- Closed a legacy-entry-point bypass: the durable worker called `restore_task_result()`, which previously inspected only legacy tags. A task with a V2 intent/result but no legacy tags could therefore look absent to that legacy-only function and fall through toward a new collection attempt.
- `restore_task_result()` now first fetches the complete Release/tag inventory and resolves the task namespace. A uniquely selected V2 task is routed to `restore_v2_task_result()`; a legacy task or truly absent task retains the legacy path. Ambiguous legacy tags, dual namespaces, incomplete/invalid global inventory, duplicate roles and incomplete V2 attempts raise a blocking error rather than returning `None`.
- `restore_task_request_events()` now performs the same namespace selection. V2 request history is returned only after full V2 recovery inspection proves the result, intent, request ledger and independent anchors; legacy history retains its existing verified-chain/anchor path. This prevents a V2 task from being silently treated as having no legacy request history.
- The worker and adapter already treat restore errors as infrastructure failures and stop before collection. Thus a V2 intent without a verified result, or any namespace conflict, cannot fall through to a fresh paid Wordstat request through these public entry points.
- Static readback only. No tests/compilation, Actions, live Releases, Wordstat API calls, production DB writes or PR merge were performed.


### D94 — namespace gate around paid-attempt intent publication
- `mark_task_attempt_started()` now resolves the task against the complete paginated Release/tag-ref inventory before creating a new legacy intent. It proceeds only when the task is absent from the complete inventory; existing V2, legacy, ambiguous, incomplete or blocked namespaces stop before collection.
- After uploading the intent, it fetches and resolves the complete inventory again, requires the task to resolve only as a legacy namespace, and reads back the marker to compare the complete payload including the unique owner token with the publisher's own payload. A concurrent namespace change or a marker owned by another publisher fails closed before the caller can continue to the paid request.
- This is a pre/post publication conflict detector, not a distributed lock or cross-resource CAS. A competing writer can still publish after the final inventory/readback and before the HTTP request; official workflow concurrency reduces overlap for those workflows but does not coordinate arbitrary external writers. No claim of exactly-once paid API execution is made.
- No worker/workflow wiring, live Release mutation, Wordstat request, Actions run, test execution or production change was performed.


### D95 — paid HTTP request ordering audit
- Static audit of `scripts/collectors/wordstat_collector.py` confirmed the per-topic sequence: local rate-limit reservation via `reserve_api_request()`; durable task intent callback; lookup of the reservation timestamp; append and verification of the remote hash-chained request event, checkpoint and independent anchor; only then `session.post()` to Wordstat.
- If either pre-request durable callback fails, the collector marks the local reservation failed and raises before the HTTP call. Transport errors, timeouts and malformed responses are treated as ambiguous; automatic retry is disabled. A process crash after remote request-event publication but before HTTP can conservatively leave a false-positive ambiguous reservation, but cannot silently authorize a retry through the durable worker.
- This ordering is intentionally at-most-once-biased rather than exactly-once: a crash after the provider receives a request but before local completion is recorded can leave the task requiring manual reconciliation. The local SQLite request log alone is not the authority; the task Release ledger and independent anchor are written before HTTP.
- No code change was required by this audit. Static source inspection only; no tests/compilation, Actions, live Release operations or Wordstat API calls were performed.


### D96 — request-ledger concurrency and duplicate-reservation fail-closed behavior
- Static audit found that `record_task_request_event()` returned success when the same `request_id` and timestamp were already present. Because the caller invokes this function immediately before HTTP, a repeated callback with the same reservation could receive success and authorize a second HTTP call even though the original process may already have reached Yandex.
- Changed the existing-identical-event branch to raise instead of returning success. A previously published request event is now strictly a one-way reservation: it can be inspected/restored for recovery, but cannot authorize a second call through the write API. Different payload under the same request ID remains a conflict.
- Ledger append ordering remains event → checkpoint → independent anchor → HTTP. A crash after event publication but before checkpoint is repairable only for the single final schema-v2 sequence event; the anchor reconciliation is append-only and verifies the complete chain. A failed/ambiguous append blocks before HTTP.
- There is still no distributed per-task ledger lock. Concurrent distinct reservations can race for the same next sequence; immutable sequence-named asset publication and full chain/checkpoint/anchor validation make conflicts fail closed, but this is not a transactional CAS guarantee. Official workflow concurrency helps serialize the supported workflow path; arbitrary external writers remain outside that coordination.
- This change deliberately prefers a false-positive blocked reservation over a possible duplicate paid request. No Actions, live Release operations, Wordstat API calls, production changes or tests were run.


### D97 — partial request-ledger publication and anchor-prefix guard
- Audited crash recovery across the three durable request records: sequence-named event, checkpoint and independent anchor. The normal pre-HTTP order remains event → checkpoint → anchor; the collector calls the provider only after the durable callback returns.
- Found that the legacy reader could synthesize a missing final checkpoint before checking whether the independent anchor chain was compatible. If the anchor chain were already ahead of, or divergent from, the incomplete ledger, this could perform a repair write before ultimately failing reconciliation.
- Hardened the checkpoint-repair path: before publishing the missing checkpoint, it now reads and validates the complete independent anchor chain, rejects anchors ahead of the event sequence, and requires every existing anchor to match the corresponding event hash. Only an exact anchor prefix (including an empty prefix after a crash immediately following event publication) permits repair.
- Existing safeguards remain: only one missing checkpoint at the final sequence-named schema-v2 event is repairable; event sequence/hash-chain and request-ID uniqueness are validated; checkpoint publication is read back byte-for-byte; subsequent anchor reconciliation remains append-only and must verify the complete head before the callback returns.
- This is still not an atomic GitHub transaction or distributed lock. A privileged external mutation after the prefix check remains a race; no exactly-once provider guarantee is claimed. Conflicting/ambiguous state fails closed and may require manual reconciliation.
- Static source/read-back review only. Tests and compilation were not run; no Actions, live Release operations, Wordstat API calls, production DB writes or PR merge were performed.


## Batch restore/import lifecycle (staging implementation)

`scripts/storage/partitioned_runtime_lifecycle.py` now exposes
`import_task_batch_and_publish_snapshot()` for a batch whose task results have
already been durably staged in the task-result Releases.

The function performs a complete read-only task preflight, restores each
byte-verified task CSV, restores one isolated registry database and complete
partition corpus, imports every task through the partition-first coordinator,
checkpoints the registry once, publishes one child registry snapshot, and
independently restores that snapshot to verify its marker and database digest.
The coordinator receives the complete preflight orphan set and filters out
entries as they become catalogued, so later orphan partitions do not make an
earlier task's full-inventory check fail.

The function is restore/import-only: it does not collect tasks, authorize
recollection, or call Wordstat. A task without a fully verified durable result
blocks this batch-import entry point. On failure, durable task-result Releases
remain the retry source; an allocated runtime workspace is retained for
diagnosis and must not be discarded manually without inspecting its ownership
marker and recovery state.

This staging implementation is not yet wired into
`batch_orchestrator.py`, either production worker, or any workflow. It does
not establish an atomic transaction across GitHub Releases and registry
snapshots; snapshot publication remains optimistic and relies on serialized
official writers. Tests and compilation have not yet been run.


### Two-phase batch preparation (D113)

`prepare_partitioned_task_batch_results()` in
`scripts/storage/batch_orchestrator.py` adds a restore-first preparation phase
for a selected task batch. It restores all API request histories before any
collection, restores each task result first, and only when the namespace-gated
restore reports no durable result does it invoke the collector. Newly collected
CSV files are schema-validated, staged to the task-result store, and independently
restored before the task is reported as prepared.

This phase deliberately does not import partitions and does not journal task
success. It leaves the batch associations pending. Its successful result is only
`ready_for_partition_import`; a caller must still invoke the partition-first
batch lifecycle, verify the published snapshot, restore that snapshot and its
partition corpus into the worker's active registry paths, and only then record
task success and finalize the batch.

The preparation helper is not yet wired into either production worker. The
current lifecycle helper creates its own scratch registry, so direct callback
wiring would leave the worker's active SQLite and queue success journal out of
sync. Production activation remains blocked until snapshot handoff and worker
registry replacement are implemented as one verified sequence.


### Active registry handoff and batch success gate (D114)

Two explicit helpers now close the previously missing local handoff:

- `activate_published_batch_snapshot()` restores the latest registry snapshot
  and its complete partition corpus into the caller's active paths, requires
  the exact expected snapshot ID, then verifies every task's deterministic
  collection run is `wordstat_collection/succeeded` and has a catalog row.
- `activate_and_finalize_partitioned_task_batch()` requires a fully prepared
  batch and a batch-import result with independent snapshot readback. It
  requires the batch journal database to be the same path as the active
  restored registry, calls the activation gate, then records each task's
  restored/collected success outcome and finalizes the batch.

This ordering prevents queue success from being journaled before the active
registry and partition corpus have been restored and checked. If journaling
fails partway through, already appended queue events are replayable and the
per-task success transition is idempotent; the caller must resume reconciliation
rather than recollect.

Important persistence boundary: task outcome/finalization journal events are
appended after the batch-import snapshot. The workflow's subsequent registry
snapshot persistence step is still required to checkpoint those replayed local
queue states into the central registry. This code has not been wired into the
production worker/workflow, and it does not itself publish that final post-journal
snapshot. No workflow files or production flags were changed.


D115 audit correction: the handoff must also prove that the published child
snapshot contains the running `semantic_expansion_batch` row for the exact
`batch_run_id`. The current isolated batch-import lifecycle restores its
workspace from the latest published parent snapshot; it does not yet copy the
worker's newly-created batch journal rows into that workspace. Therefore a
successful partition import snapshot is not, by itself, a safe replacement for
the worker registry. The activation helper now restores the candidate snapshot
to a disposable probe path and checks the exact batch row before replacing
active paths. With the current lifecycle contract this check is expected to
refuse activation unless a future integration explicitly carries the batch
journal into the child snapshot. This is intentional fail-closed behavior:
D114 is a guarded handoff API, not an end-to-end usable worker integration yet.


### D116 — replay batch journal into the partition snapshot

The isolated batch lifecycle now accepts the exact `batch_run_id`. After
restoring the verified parent registry/corpus and before importing any task
partition, it reads the authoritative regional queue Release stream and replays
events from the restored SQLite cursor into the isolated registry. Replay uses
the existing event handlers and lineage transaction guard; it does not invent
or copy queue state directly.

Before import continues, the lifecycle verifies that the replayed registry
contains the exact `semantic_expansion_batch` row in `running` state and that
its `semantic_expansion_batch_tasks` associations equal the requested task ID
set. The resulting child snapshot therefore carries the batch claim and its
queue cursor along with imported child runs and partition catalog entries.
The lifecycle returns `batch_run_id` and replay metadata. The final activation
gate independently checks the same batch row before replacing active paths;
the batch orchestrator additionally requires the import result's batch ID to
match its own.

This closes the previously identified missing-state transfer at the lifecycle
boundary. It remains a library-level implementation: the production worker and
workflow are not wired to call the new preparation/import/activation sequence.
No Actions, paid collection, production database or workflow changes were made.


### D117 — batch journal pre-import state gate

A static replay audit confirmed that `replay_queue_events()` validates the
complete hash-chained stream and the local cursor, then applies each new event
and advances its cursor in the same SQLite transaction. Its lineage guard runs
inside that transaction for each event; a failed handler or guard rolls back
both the domain mutation and that event's cursor advancement. Earlier events
in the suffix may already have committed, so replay is intentionally resumable
per event rather than all-or-nothing for the complete stream.

The batch import lifecycle now performs a read-only target-batch journal check
before replay. It requires exactly one matching `batch_created` event with the
exact requested task list and rejects any already-published
`task_outcome_recorded` or `batch_finalized` event for that batch. Those later
transitions require successful child-run lineage to be present in the restored
registry; attempting to replay them before the partition import would fail
closed after potentially replaying earlier events. The new gate detects this
state before changing the isolated SQLite cursor or applying any event.

This is a deliberate scope boundary, not a recovery implementation for a batch
whose success/finalization events were already journaled. Such a batch must be
reconciled from its durable task CSVs and matching child partition lineage; it
must not be recollected or silently reopened as a new running batch. The queue
journal and GitHub Release/tag inventory still do not provide a cross-resource
atomic transaction or distributed lock.

Static source/read-back review only. No tests or compilation were run; no
Actions, live Release operations, Wordstat API calls, production writes,
workflow wiring or PR merge were performed.


### Journal-bound recovery of previously successful batch tasks (D118)
- Hardened the durable worker's pre-replay recovery scan: every successful `task_outcome_recorded` event must reference a preceding, unique `batch_created` event, and its task must belong to that batch's exact task set.
- Batch creation payloads are validated for non-empty unique string task IDs. Duplicate batch creation identities, malformed outcome payloads, outcomes without a preceding batch claim, and outcomes for tasks outside the claimed set fail closed before any task-result restore/import.
- Deterministic task-to-child-run identity remains mandatory. Only after the journal binding checks does recovery restore the durable task CSV and re-import/verify the child result; queue success replay remains downstream of this recovery step.
- This is a static code hardening change. Tests and compilation were not run; GitHub Actions, live Releases, Wordstat API, and production workflows were not invoked. The new partitioned batch lifecycle is still not wired into the production worker.


### D120 — preflight completeness for historical batch journal recovery

A follow-up static audit compared the D118 worker pre-scan with the authoritative
queue replay handlers. The normal replay path rejects task outcome events after
a batch has been finalized, because the parent batch must still be running.
However, the D118 pre-scan currently validates successful outcome-to-batch
membership without modelling the complete per-batch lifecycle (including
finalization order and repeated outcome transitions). It can therefore begin
restoring/importing a durable CSV before a later replay event exposes an
invalid lifecycle sequence. This does not authorize recollection or a paid
request, but it can cause avoidable local registry mutation before fail-closed
replay stops.

The next code change should make the recovery pre-scan a read-only lifecycle
validator over the complete verified stream: track each batch's creation,
exact task set, current per-task outcome/recorded_at precondition, and terminal
finalization; reject outcomes after finalization, duplicate finalization, and
invalid transition preconditions before invoking any restore/import callback.
It must continue to allow the same task in distinct sequential batches, while
rejecting overlapping active claims. The existing replay handlers remain the
authoritative transactional enforcement; the pre-scan is an earlier safety
gate, not a replacement for replay.

The D118 GitHub Actions run (52764017494) completed with failure. The
connector's job-log download returned 404 BlobNotFound and the job-step query
returned no steps, so the failure cause is unknown and no test result can be
inferred. No rerun was requested. This D120 entry records a static audit only;
no code, tests, production data, Releases, paid Wordstat calls, workflow wiring,
or PR state were changed.



### D121 — paused preparation cannot currently resume into partition import

A focused audit compared `prepare_partitioned_task_batch_results()`,
`create_batch_run()`, the task-outcome journal handler, and the D117 lifecycle
gate.

The preparation helper creates the parent batch and, if a task cannot be
prepared, records a journaled `pending` outcome before returning
`status="paused"`. The parent remains `running`; `create_batch_run()`
permits reuse of that same batch ID when its task set is unchanged. On a later
attempt, a task that remains `pending` can be prepared successfully (the
same-outcome helper is idempotent and need not append another event), and the
preparation helper can return `ready_for_partition_import`.

However, `import_task_batch_and_publish_snapshot()` currently rejects every
target-batch `task_outcome_recorded` event before replay, without
distinguishing a harmless prior `pending` transition from a successful/failed
outcome that requires child lineage or from a terminal finalization. Therefore
a batch that was paused after recording `pending` cannot pass the current
partition-import gate even after all durable task CSVs are available. This is
a real resumability mismatch between D113 preparation and D117/D116 import,
not permission to recollect. The durable CSVs remain the recovery source.

The next design change must resolve the state-transfer order, not simply
weaken the gate. A safe approach is a read-only journal lifecycle preflight
that validates the complete target-batch history, then replays the batch
creation and permitted pending transitions into the isolated registry. It
must prove that every task association is in the expected pre-import state,
that no success/failed transition or finalization has occurred, and that
outcome preconditions form one valid chain. Only then may partition imports
proceed. Existing replay handlers and transaction guards remain authoritative.
A separate design decision is needed for how a paused preparation is resumed
without mutating or duplicating its durable event history.

This is static source review only. No code, tests, compilation, Actions,
Release operations, paid Wordstat calls, production data, workflow wiring, or
PR state were changed. Actions quota remains exhausted; the D118 failure cause
is still unknown.



### D122 — distinguish resumable pending journal events from pre-import outcomes

A deeper comparison of the authoritative handlers refines the D121 finding.
The D113 preparation helper does not finalize a paused batch: it records a
`pending` outcome with `update_task_status=false` and returns while the parent
batch remains `running`. `create_batch_run()` allows the same batch ID only
while it is running and only for the exact same task set. Repeating an already
recorded `pending` outcome is idempotent and does not append another event.
This confirms that a paused preparation is intended to be resumable at the
batch-catalog level.

The D116 import gate is nevertheless too broad: it rejects every target-batch
`task_outcome_recorded` event. That includes the narrowly safe preparation
transition just described. It should not be relaxed to accept arbitrary
outcomes. The only target-batch transition that can be replayed before partition
import is a validated preparation-state `pending` event with
`task_run_id=null` and `update_task_status=false`; successful outcomes require
the imported child run and lineage, while failed outcomes and finalization
represent a different terminal/worker lifecycle and must not be silently
reinterpreted as a prepared batch.

The D122 design is therefore a two-layer gate:

1. A read-only validator scans the complete verified queue stream and checks
   each batch's unique creation, exact ordered task set, stream/region
   binding, event payload shape, per-task previous-outcome/previous-recorded_at
   chain, deterministic child-run identity for success events, and terminal
   finalization rules. It permits the same task in distinct sequential batches
   but rejects overlapping active claims. It rejects duplicate finalization,
   events after finalization, outcomes without a preceding batch creation,
   and invalid preconditions before any restore/import callback.
2. For the target batch, only the preparation-safe pending transitions may
   precede partition import. Replay must apply those events through the existing
   handlers to the isolated registry, then verify exact batch/task associations,
   all expected outcomes pending, null child links, and parent status running.
   No success, failure, or finalization transition for that target batch is
   permitted at this stage. Existing transaction guards remain authoritative
   for all replayed events.

Important boundary: the full-stream validator cannot independently prove
successful child lineage from journal fields alone. The existing durable-result
recovery must restore/import and verify those child runs before successful
outcome events can be replayed. The validator is an early semantic rejection
gate, not a replacement for task-result recovery or transactional replay.
Likewise, because Releases and registry snapshots do not share an atomic
transaction/CAS, a final inventory recheck narrows but does not eliminate
cross-resource races.

This supersedes the overly broad D121 wording that treated all prior outcome
events as equally unsafe. The concrete blocker remains: D116 currently rejects
the valid pending-only preparation history, so a paused D113 batch cannot
complete the D112 partition import path without a carefully scoped replay
change. No code, tests, compilation, Actions, Releases, paid Wordstat calls,
production data, workflow wiring, or PR state were changed.


## D123 — exact pending-transition behavior in batch preparation

A source-level recheck corrects the D121 concern that a paused
`prepare_partitioned_task_batch_results()` necessarily appends a
`task_outcome_recorded(pending)` event and therefore cannot resume through the
D117/D116 pre-import gate.

The actual state transition is:

- `create_batch_run()` publishes/replays `batch_created`; its handler inserts
  every batch association with `outcome='pending'` and
  `recorded_at=batch_created.recorded_at`.
- On a preparation error, D113 calls
  `update_batch_task_outcome(..., "pending")`.
- That wrapper calls `_record_task_outcome()` with
  `update_task_status=False`.
- `_record_task_outcome()` returns early when the association already has the
  requested outcome and `update_task_status` is false, except for the special
  successful-child-link verification path. For an initially pending
  association, no queue event is appended.
- A retry with the same still-running batch ID and exact task set therefore
  sees the same pending associations and can proceed without a pending outcome
  event. The D117/D116 gate's rejection of all target-batch outcome events does
  not, by itself, block this ordinary D113 pause/resume path.

Accordingly, the D121 statement that paused D113 preparation leaves a
pending-outcome journal event is incorrect and is superseded by this audit.
The D122 concern about permitting arbitrary pending events should not be used
as the justification for changing the current gate.

The broad fail-closed gate remains safe and should not be weakened on the basis
of the D121 assumption. A future read-only journal lifecycle validator may
still be useful for diagnosing malformed histories and proving batch creation,
task-set, transition-precondition, and finalization order before replay; however,
it must be grounded in the actual event-emission semantics, not assume that
every call to `update_batch_task_outcome(..., "pending")` emits an event.
In particular, it must distinguish a no-op pending update from a real
transition whose previous association outcome was different.

This was a static source audit only. No code, tests, compilation, GitHub Actions,
Release assets, paid Wordstat requests, production registry, worker wiring, or
PR state were changed.


## D124 — recovery dead-end after a durable successful batch outcome

A further source audit found a distinct recovery gap in the D116/D117
pre-import journal gate. The gate is correctly conservative, but its current
ordering can make a partially completed partitioned batch unrecoverable
through the existing lifecycle:

1. `import_task_batch_and_publish_snapshot()` restores the parent registry
   snapshot and verifies all durable task CSVs.
2. It reads the full queue stream and rejects the target batch if it contains
   any `task_outcome_recorded` or `batch_finalized` event.
3. Only after that gate does it replay the queue stream and import the task
   CSVs into partition files and the isolated registry.
4. A separate activation step restores the published child snapshot into the
   active worker registry. Only after activation does the caller journal
   successful task outcomes and finalize the batch.

The intended happy path is safe, but consider a crash after activation and
after one or more successful task-outcome events have been durably appended,
before the batch is finalized or the worker completes its handoff. On retry,
the latest published registry snapshot may still be the child snapshot from
before those outcome events. Its durable queue Release stream is now ahead of
the registry cursor. The lifecycle sees the success event and rejects the
batch before it can restore/import the task CSVs that would recreate the child
lineage required by the success-event handler.

This is not permission to recollect: durable task CSVs remain the recovery
source. It is a control-flow dead-end in the current partitioned lifecycle.
The generic `process_task_batch()` and D113 preparation path do not solve it:
the former is still the production worker path, while the latter is a
preparation-only phase and cannot import/activate an already partially
completed batch.

Required repair before production wiring:

- Add a dedicated, read-only recovery classifier for an existing batch that
  distinguishes (a) batch-created only, (b) pending-only transitions,
  (c) successful outcome events, (d) failed outcomes, and (e) finalization.
- For successful outcomes, validate exact task membership, deterministic
  child run IDs, durable task-result provenance and the full event
  precondition chain before any mutation.
- Rebuild/import the verified durable CSV partitions into an isolated child
  registry first, then replay the relevant queue event suffix transactionally
  against that registry so successful outcome handlers can verify their
  child-run lineage.
- If a finalization event exists, replay it only after every preceding outcome
  is proven and the event's fingerprint/counts/status match the rebuilt rows.
- Independently verify the resulting snapshot and activation before declaring
  the batch complete. Never fall back to paid collection because reconciliation
  failed.
- Preserve the existing strict rejection for malformed histories, unknown
  events, conflicting task sets, invalid preconditions, or incomplete durable
  results. Do not solve this by simply removing the D117/D116 gate.

Important ordering constraint: the queue cursor and domain changes are committed
atomically per event by `replay_queue_events()`, but this is not a
cross-resource transaction with GitHub Releases or the registry snapshot.
The recovery design must therefore be idempotent across crashes between
partition import, queue replay, snapshot publication, activation and final
batch reconciliation.

This was a static source audit and documentation change only. No code,
tests, compilation, GitHub Actions, Release assets, paid Wordstat requests,
production registry, worker wiring, or PR state were changed.


## D125 — distinguish verified task results from orphan partitions; snapshot retry identity

A recheck of `restore_partitioned_runtime_with_task_preflight()` corrects a
hypothesis raised during the D125 audit: the batch lifecycle's
`len(preflight["allowed_orphans"]) == len(task_ids)` condition does not mean
that every run must still be absent from the partition catalog.
`inspect_task_batch_recovery()` returns the complete set of independently
verified durable task-result descriptors in `allowed_orphans`; despite the
historical field name, these descriptors are not yet filtered to physical
partition orphans. The runtime restore helper separately checks each
descriptor against `observation_partitions`, verifies exact task provenance
for already-catalogued runs, and passes only genuinely uncatalogued runs to
the partition-corpus orphan restore. Therefore a fully catalogued batch can
still satisfy the lifecycle's descriptor-count check. The earlier D125
suggestion that this count necessarily blocks retry after publication was
incorrect and is superseded here.

The D124 journal-recovery gap remains real, but a second, independent retry
problem is now clear from the exact snapshot code:

- The batch lifecycle restores the latest registry and records its
  `parent_snapshot_id`.
- If that ID already equals the requested `snapshot_id`, it assumes the
  requested child snapshot was already published and skips upload, computing
  `expected_database_sha256` from the newly reconstructed local database.
- It then restores the latest remote snapshot and requires its database SHA
  to equal that local digest.
- This is safe only when the reconstructed local database is byte-identical
  to the already-published snapshot. If queue replay or recovery reconciliation
  has advanced the cursor/domain state since that snapshot was published, the
  local database differs. The remote snapshot is immutable under the existing
  Release asset policy, so the readback check correctly fails; it cannot
  update the old snapshot tag with changed bytes.

Consequently, a future recovery path for durable success events cannot merely
remove the D116 gate and replay the suffix. It must publish a *new deterministic
child snapshot identity* for the reconciled registry state, with the restored
snapshot as its expected parent. The identity must be derived from stable,
verified recovery inputs (for example parent snapshot ID, stream ID, terminal
event hash and exact task-result descriptors), not wall-clock time or a random
value. On retry after that recovery child has already been published, the
implementation must prove that the local reconstructed database and all
recovery inputs exactly match the existing child before treating it as an
idempotent success. If the latest head has advanced to an unrelated snapshot,
fail closed; no force overwrite, tag mutation or recollection.

A robust recovery sequence therefore needs explicit states/checkpoints:
verified task results; parent snapshot and full partition corpus restored;
task partitions imported or verified idempotently; target queue suffix replayed
transactionally; candidate snapshot content digest computed; deterministic
recovery snapshot published with parent guard; independent latest readback;
active registry/corpus activation; and final batch completion verification.
Each restart must infer progress from durable evidence and exact hashes, not
from a boolean "snapshot exists" shortcut.

The current `upload_registry_snapshot()` uses optimistic parent checks and
Release assets are not a cross-resource atomic CAS. The deterministic child
identity narrows retry ambiguity but does not eliminate races with external
writers. The production workflow remains on the legacy worker path and this
partitioned batch lifecycle is not wired into it.

This entry supersedes the D125 hypothesis about the `allowed_orphans` count
and refines D124: the successful-outcome journal gate is one blocker; immutable
snapshot identity reuse is an additional blocker if recovery replays events
after the requested child snapshot already exists.

Static source audit and documentation change only. No code, tests,
compilation, GitHub Actions, Release assets, paid Wordstat requests,
production registry, worker wiring, or PR state were changed.


## D126 — activation/finalization crash semantics and terminal retry

A static audit of `activate_published_batch_snapshot()`,
`activate_and_finalize_partitioned_task_batch()`,
`_record_task_outcome()`, `finalize_batch_run()` and
`append_and_replay_queue_event()` distinguishes recoverable interruption
points from a missing terminal-retry path.

### What is transactionally recoverable

- `replay_queue_events()` validates the remote event chain and local cursor,
  then applies each event and advances its cursor in one `BEGIN IMMEDIATE`
  transaction. An exception rolls back both the domain mutation and cursor
  advancement for that event. Earlier events remain committed, so recovery is
  prefix-based rather than all-or-nothing for the whole stream.
- `append_and_replay_queue_event()` first validates the local cursor against
  the durable remote stream. It reuses the original `recorded_at` when the
  event ID already exists, ensures the event is present remotely, then replays
  any unapplied suffix. Thus a crash after durable append but before local
  replay can be repaired from the same event identity and precondition.
- `_record_task_outcome()` derives the event ID from batch/task, previous
  association outcome and timestamp, target outcome, and
  `update_task_status`. It reuses an existing matching event's original
  payload and rejects a conflicting event with the same ID. When a success
  transition is already reflected in both the association and task status, a
  repeated call returns without appending another transition.
- `_apply_batch_finalized_event()` verifies the exact outcome rows, counts,
  status, total, fingerprint, event precondition, regional stream and running
  parent before updating the batch and inserting its finish event.

These properties make the normal interruption points recoverable when the
active database is still at the corresponding journal prefix and the durable
queue stream remains available. They do not make a whole batch replay atomic:
a crash can leave a valid applied prefix, and recovery must continue from its
cursor.

### Activation behavior and remaining gap

`activate_published_batch_snapshot()` first restores the latest snapshot to a
disposable probe and requires the exact requested snapshot ID plus a
`semantic_expansion_batch` parent row in status `running`. Only after that
probe does it restore the runtime into the active database and partition
directory, then verify every deterministic task run is `wordstat_collection /
succeeded` and has a catalog row.

This protects the active paths from a wrong or unverified snapshot. Repeating
activation against the same still-latest running child snapshot is a viable
recovery path: the remote child remains authoritative and can be restored
again before task outcome journaling resumes.

However, the probe rejects any snapshot in which the batch is already
finalized, even if its status and finish event are a valid terminal result of
the exact same batch. This creates a missing idempotent terminal path if a
later workflow step has published a finalized registry snapshot and a retry
re-enters `activate_and_finalize_partitioned_task_batch()`. The function
currently cannot distinguish "already completed exactly as requested" from
"unexpected finalized or conflicting batch"; it simply fails the
`status == running` check.

A future terminal branch must not merely accept `status='succeeded'`. It
should independently verify:
- exact batch ID and exact task association set;
- every association has the expected restored/collected outcome and
  deterministic child run ID;
- each child run is succeeded and has a catalogued partition whose bytes and
  manifest provenance pass the normal corpus verifier;
- the batch finish row and counts agree with the associations;
- the durable queue stream contains exactly one matching success transition
  per task and one matching finalization event, with valid chain, preconditions,
  outcome fingerprint and cursor coverage;
- the latest snapshot ID and database digest match the terminal state being
  verified.

Only then may the function return an explicit already-finalized/verified
success without rewriting active state or appending events. A finalized batch
with pending associations, mismatched outcomes, missing partition data,
unreplayed journal suffix, or unrelated latest snapshot must remain blocked.

### Another boundary: activation is not a transaction across two paths

The probe happens before active restoration, but database and partition corpus
restoration are separate filesystem operations. A process failure during
active restoration can leave one active path updated before the other is
complete. The next attempt can restore both again from the same verified
snapshot, but callers must treat the active runtime as unavailable until the
whole function returns `active_runtime_verified`; they must not begin task
success journaling or collection in the middle of a failed handoff.

### Required next design

Add a read-only terminal batch verifier and make activation a three-way
decision: exact running child (restore and verify), exact already-finalized
child (verify and return terminal success), or anything else (fail closed).
Keep per-event cursor/domain transactions and immutable snapshot readback.
Do not add a recollection fallback. The batch lifecycle and production worker
are still separate; no claim is made that this recovery path is wired into the
worker.

Static source audit and documentation change only. No code, tests,
compilation, GitHub Actions, Release assets, paid Wordstat requests,
production registry, worker wiring, or PR state were changed.


## D127 — terminal journal replay can complete the batch before the retry reaches finalize

A further exact-path audit refines the D126 terminal-retry gap. It is not limited to a later workflow publishing a finalized registry snapshot.

append_and_replay_queue_event() reads the complete durable stream after appending (or finding) an existing event, then calls replay_queue_events() with that complete stream. Replay applies every event after the local cursor, not only the event whose API-level operation initiated the call.

Consider a crash after the durable batch_finalized event has been appended and committed to the queue Release, but before activate_and_finalize_partitioned_task_batch() returns:

1. The latest registry snapshot may still be the published child snapshot whose batch parent is running and whose cursor precedes the success events. Activation therefore passes its current running-snapshot probe.
2. On retry, the first record_batch_task_success() finds/reuses its existing deterministic success event. Its append-and-replay call reads the whole stream suffix and replays all remaining task outcomes followed by the already-durable batch_finalized event.
3. Per-event transactions correctly leave the active SQLite registry with every outcome applied, the cursor at the finalization event, and the batch parent terminal.
4. The retry then continues through the remaining prepared items (already successful transitions are idempotent) and unconditionally calls finalize_batch_run().
5. finalize_batch_run() rejects the now-terminal parent with 'cannot finalize an already finalized batch'.

Thus the durable journal and active registry can represent a fully completed batch even though the orchestration function reports failure. This is a false-negative terminal retry, not permission to recollect or to append a second finalization event. The per-event replay itself remains correct and idempotent.

The terminal verifier required by D126 must therefore be used not only by activation but also after outcome replay and before the unconditional finalizer. The orchestrator needs a three-way terminal decision:
- all outcomes and finalization are already replayed and independently verified: return explicit already-completed success without another finalization append;
- outcomes are replayed but no finalization event exists: validate the exact association rows and append the one deterministic finalization;
- any incomplete, conflicting, duplicated, or unverifiable journal/domain state: fail closed and retain durable task results.

The verifier must compare the terminal queue event chain and cursor with the exact task association set, deterministic child run IDs, outcome rows, counts/status/fingerprint, and finish event. It must not infer completion from parent status alone. This is a static finding; no code was changed.

Static source audit and documentation change only. No tests, compilation, GitHub Actions, Release assets, paid Wordstat requests, production registry, worker wiring, or PR state were changed.


## D128 — terminal verifier must cover both orchestration and reconciliation callers

The D127 false-negative retry is not isolated to `activate_and_finalize_partitioned_task_batch()`. A second caller has the same unconditional-finalization shape: `reconcile_pending_batch_links()`.

The reconciliation helper first finds pending task associations with deterministic succeeded child runs, then calls `record_batch_task_success()` for each. That call appends or reuses the success event and invokes `append_and_replay_queue_event()`, which reads and replays the complete remaining regional stream. If the durable suffix already contains the matching `batch_finalized` event, replay can apply it in the same call. The reconciliation helper subsequently queries running batches with no pending associations and calls `finalize_batch_run()` unconditionally. The parent is now terminal, so finalization raises `cannot finalize an already finalized batch`.

This means a terminal verifier is a shared domain operation, not a local workaround in the partitioned batch orchestrator. Both `activate_and_finalize_partitioned_task_batch()` and `reconcile_pending_batch_links()` must use the same verified terminal decision before attempting to append finalization. Any other caller of `finalize_batch_run()` should be reviewed for the same replay-whole-suffix behavior.

### Read-only verifier contract

The verifier should accept the registry path, exact batch ID and expected task manifest/outcomes, plus the independently read durable regional queue stream (or a trusted validated stream result). It must not append events, advance the cursor, repair associations, import partitions, or mutate the registry. It should return a structured classification such as `not_finalized_ready`, `already_finalized_verified`, or `blocked`, with explicit reasons.

At minimum it must verify:

- Exactly one batch parent row exists with stage `semantic_expansion_batch`; the association task IDs equal the expected unique task manifest exactly, with no extras or omissions.
- Every successful association has the deterministic `task_collection_run_id(task_id)` and a succeeded `wordstat_collection` child. For the partitioned lifecycle, the corresponding catalog row and restored partition/manifest provenance must also be independently verified before terminal success is accepted.
- Every association outcome and `recorded_at` value is consistent with the durable task outcome event sequence and its exact previous-outcome preconditions. Duplicate, conflicting, out-of-batch, or post-finalization transitions block verification.
- There is at most one matching `batch_finalized` event for the batch, in the correct region stream, with exact payload keys, counts, status, total, outcome fingerprint and fingerprint precondition computed from the canonical sorted association rows.
- If a finalization event exists, the registry parent status/finished timestamp and exactly one `semantic_expansion_batch_finished` pipeline event agree with that journal event. A terminal parent without the matching journal event, or a journal event without matching terminal registry state, is blocked rather than silently repaired by the read-only verifier.
- The local queue cursor is a valid prefix of the verified full stream. `already_finalized_verified` additionally requires the cursor to cover the matching finalization event (and no conflicting later batch transition); a valid but lagging cursor is not terminally complete.
- For a not-yet-finalized batch, all task associations must be in terminal outcomes and the parent must still be running. Only this classification may authorize the caller to invoke the existing deterministic finalizer.

The verifier must not infer completion from `pipeline_runs.status` alone, and must not treat a matching finalization event alone as proof that the local registry has applied it. Because the stream can contain events for multiple batches in one region, validation must preserve and verify global sequence/hash-chain continuity while evaluating only the exact target batch's domain transitions.

### Caller behavior

- Main partitioned orchestration: after any success-event append/replay, run the verifier. Return explicit already-completed success when verified; call `finalize_batch_run()` only for `not_finalized_ready`; otherwise stop fail-closed.
- `reconcile_pending_batch_links()`: use the same classification for every candidate batch after its success-event replay. Do not unconditionally finalize a batch that the replay has already finalized.
- `finalize_batch_run()` itself should remain strict against overwriting a terminal parent. The fix belongs in read-only classification and caller control flow, not in weakening `_apply_batch_finalized_event()` or allowing a second finalization event.

This is a static source audit and documentation change only. No code, tests, compilation, GitHub Actions, Release assets, paid Wordstat requests, production registry, worker wiring, or PR state were changed.


## D129 — concrete read-only verifier API and schema boundary

The existing schema is sufficient for a read-only verifier without adding a migration. `semantic_expansion_batch_tasks` has the exact per-task state needed for canonical fingerprinting: `(batch_run_id, task_id, task_run_id, outcome, recorded_at)` and a primary key on `(batch_run_id, task_id)`. The parent state is in `pipeline_runs`; the registry-side terminal event is `pipeline_events` with event type `semantic_expansion_batch_finished`; the local journal prefix is in `semantic_expansion_queue_journal_cursors`. The remote stream reader already validates segment inventory, event decoding, sequence continuity and the global hash chain.

### Proposed API

Add a pure/read-only helper in `scripts/storage/task_run_catalog.py` (or a small adjacent `batch_terminal_verifier.py` module to avoid coupling orchestration to private event handlers):

`inspect_batch_terminal_state(db_path, batch_run_id, expected_task_ids, events, *, expected_outcomes=None) -> dict`

Inputs are explicit: `events` is the complete, independently read regional stream returned by `read_queue_events()`; `expected_task_ids` is the exact normalized batch manifest; `expected_outcomes`, when supplied by the caller, maps each task ID to its required terminal outcome (`restored`, `collected`, or `failed`). The helper must use a read-only SQLite connection/transaction and must never call schema-creation helpers that mutate the DB. Callers must ensure the relevant tables already exist; missing schema is `blocked`, not auto-migrated.

The helper should:

1. Validate argument types, unique nonempty task IDs, and that exactly one matching `batch_created` event exists in `events`, with exact payload and expected task list. Derive and verify the single region stream from the registered task rows.
2. Call the existing pure `verify_queue_event_chain(events, stream_id=...)`; identify the batch's outcome/finalization events without dropping or reordering unrelated events. Replay the target batch's event precondition chain in a small in-memory state machine initialized from the `batch_created` task set. For each outcome event, require exact payload keys/types, membership in the batch, correct stream, allowed previous outcome/recorded_at pair, valid `update_task_status` semantics, and no event after finalization. Reject duplicate/conflicting transitions and any outcome that cannot be explained by the prior state. This avoids mutating SQLite merely to discover that a later event is invalid.
3. Compare the simulated terminal association rows (including each event's recorded_at) to the actual sorted `semantic_expansion_batch_tasks` rows. Compare the simulated final parent status and finish-event expectation to actual `pipeline_runs` and `pipeline_events` rows. A journal finalization event must be unique for the target batch and its counts/status/total/fingerprint/precondition must be recomputed from the simulated canonical rows exactly as `_apply_batch_finalized_event()` does.
4. Check child links for successful outcomes: task run ID equals `task_collection_run_id(task_id)` and the corresponding pipeline row is `wordstat_collection/succeeded`. Partitioned callers additionally pass or invoke a separate read-only partition verification callback; do not make the generic queue verifier depend on Release/partition internals.
5. Validate the local cursor with `validate_queue_cursor()` only after the remote chain is verified. For `already_finalized_verified`, cursor sequence must be at least the target finalization event sequence; the cursor hash must already match the corresponding full-stream prefix (the existing validator checks the hash at its exact sequence). For `not_finalized_ready`, the cursor must cover all target outcome events, but no target finalization event may exist. A lagging cursor is `blocked` until the caller explicitly replays the suffix and reruns the verifier.
6. Return only `not_finalized_ready`, `already_finalized_verified`, or `blocked`, plus diagnostic facts (target event sequences, cursor sequence, counts, fingerprint, reason codes). Exceptions from malformed or unavailable remote state should be converted to blocked by the caller boundary, preserving the underlying diagnostic; never turn unavailable evidence into success.

The verifier must not use `ensure_batch_task_schema()`, `connect()` in write mode, `replay_queue_events()`, append APIs, repair helpers, or `finalize_batch_run()`. It should open SQLite with the project's read-only connection mode (confirm exact `connect` support before implementation) and avoid `PRAGMA`/DDL that writes. The existing `validate_queue_cursor()` calls `get_cursor()`, which calls `ensure_cursor_schema()`; therefore it is not safe to call unchanged from a strictly read-only verifier when the cursor table may be absent. Implementation must instead query the already-existing cursor table directly in read-only mode, treating a missing table as blocked, and compare its sequence/hash against the fully validated `events` list.

### Crash/retry test matrix (mocked, no Release or paid API)

- Running snapshot + all success events present, no finalization event: replay suffix, verifier returns `not_finalized_ready`, one finalizer appends exactly one event.
- Running snapshot + all success events and finalization already present, cursor behind: verifier returns `blocked`; after normal replay, returns `already_finalized_verified`.
- Finalization event present + parent still running + finish row absent: blocked until replay applies the finalization transaction; after replay, verified success.
- Parent terminal + no matching finalization event: blocked (never infer success from status).
- Finalization event + parent terminal but counts/fingerprint/finish timestamp/details mismatch: blocked.
- Duplicate finalization events, duplicate task outcome transitions, wrong previous-outcome precondition, task outside manifest, event after finalization, wrong region stream, or malformed payload: blocked.
- All task associations terminal but one child run missing/not succeeded: blocked.
- Successful child exists but partition catalog/manifest/bytes fail verification: generic verifier may report journal/domain terminal state, but partitioned caller must remain blocked and must not report batch success.
- Reconciliation replay applies an existing finalization event: verifier returns `already_finalized_verified`; reconciliation must skip `finalize_batch_run()`.
- No finalization event and one or more pending associations: blocked/not-ready; do not synthesize outcomes or authorize recollection.

### Important implementation caveat

A complete remote stream can contain events for many batches in the same region. The verifier's state machine must validate global chain integrity (already provided by `verify_queue_event_chain`) and target-batch semantics while preserving sequence ordering. It must not demand that unrelated batches have the same task manifest, nor mistake unrelated finalizations for this batch's finalization. Also, because `validate_queue_cursor()` may create schema through `ensure_cursor_schema()`, a new verifier should not reuse it until a genuinely read-only cursor accessor exists.

Static source/schema audit and design documentation only. No code, tests, compilation, GitHub Actions, Release assets, paid Wordstat requests, production registry, worker wiring, or PR state were changed.


## D130 — read-only SQLite access and terminal verifier implementation constraints

The D130 source audit confirms that the generic database helper cannot be used by a read-only verifier. `common.database.connect()` calls `Path.parent.mkdir(...)`, opens `sqlite3.connect(path)` in read/write-create mode, enables foreign keys, and executes `PRAGMA journal_mode=WAL`. `initialize_database()` is more invasive: it executes the full schema, inserts migration rows, and ensures catalog schema. A verifier that calls either helper is not read-only even if its own SQL statements are SELECT-only.

### Safe connection boundary

The verifier must use a dedicated connection local to its module:

- Require `Path(db_path).is_file()` before opening; do not create parent directories or an empty database.
- Open SQLite using a URI with `mode=ro` and `uri=True` (properly URI-encode the absolute filesystem path); do not use `common.database.connect()`.
- Set `row_factory=sqlite3.Row` only. Do not execute `journal_mode`, DDL, migration helpers, or cursor-schema ensure functions.
- Query `sqlite_master` first and treat absent required tables as `blocked`; do not create missing tables.
- Use a read transaction if a consistent view across parent, association, child, finish-event and cursor rows is required. End it without writes.
- A read-only URI prevents accidental schema/data writes, but it does not make the external Release read atomic with the SQLite snapshot. The caller must pass the complete stream read independently and rerun verification after replay.

### Verified schema facts

`docs/schema.sql` defines `pipeline_events` with integer `event_id` primary key, nullable `run_id`, `event_type`, `message`, `details_json`, and `created_at`; the ordinary index is `idx_events_run`. There is no unique constraint on `(run_id,event_type)`, so the verifier must count matching `semantic_expansion_batch_finished` rows and require exactly one for a finalized batch, rather than relying on a uniqueness guarantee. The batch association table has primary key `(batch_run_id,task_id)` and checks successful outcomes have a child run while failed/pending outcomes have none. The parent pipeline row carries `status`, `finished_at`, and `error_summary`.

The queue event-chain validator validates every event in the regional stream from sequence 1, including canonical event validation, exact stream ID, contiguous sequence, previous hash and recomputed event hash. `read_queue_events()` additionally verifies segmented Release inventory, asset names, segment placement, canonical bytes and full chain. Thus the terminal verifier should accept the already-read complete event list and invoke the pure chain validator; it must not download Releases itself or append events.

### Corrected verifier design

The prior D129 proposal to call `validate_queue_cursor()` directly inside a read-only verifier is explicitly withdrawn: that helper calls `get_cursor()`, which calls `ensure_cursor_schema()` and can create the cursor table. D130 instead requires direct `SELECT` from `semantic_expansion_queue_journal_cursors` on the read-only connection. Missing cursor table or row is represented as sequence 0 / zero hash only if the schema contract explicitly permits an absent cursor row; a missing table is blocked. Validate sequence is within `[0, len(events)]` and the stored hash equals the event hash at that exact prefix. For `already_finalized_verified`, cursor must cover the finalization event. For `not_finalized_ready`, cursor must cover all target outcome events and the finalization event must be absent.

The terminal-event reducer must mirror actual handler behavior, not assume all outcomes are one-shot. `_record_task_outcome()` permits a sequence of outcomes when the caller's previous-outcome/previous-recorded_at precondition matches; a pending update with `update_task_status=False` can be a no-op and therefore may have no event at all. The reducer must process actual target events in stream order, update the simulated association state after each valid event, and reject any target outcome after target finalization. It must not infer unjournaled pending updates.

For the finish event, recompute the canonical sorted association rows, summary counts/status/total, SHA-256 fingerprint over `json.dumps(rows, sort_keys=True, separators=(',', ':'))`, exact payload keys and precondition. The registry-side `pipeline_events` record must match the handler's deterministic message, `details_json=json.dumps(counts, sort_keys=True)`, and `created_at=finalization.recorded_at`; require one row only. Parent `status` and `finished_at` must agree with the computed status and finalization timestamp. Any terminal parent without a matching queue finalization event, or queue finalization event without the corresponding registry-side finish row and terminal parent, is blocked.

### D130 implementation gate

A correct implementation requires executable SQLite fixture tests for: URI paths with spaces/special characters; missing file/schema; database opened read-only (attempted write must fail); cursor table absent vs cursor row absent; cursor hash/sequence mismatch; multiple finish rows; status/finished_at/details/message mismatch; repeated valid outcome transitions; no-op pending update; wrong precondition; unrelated batches interleaved in the same stream; duplicate target finalization; and all crash/retry states from D129. It also needs tests proving the verifier leaves the database byte-for-byte unchanged (or at minimum leaves all table contents, schema, WAL/journal mode and cursor unchanged).

The GitHub connector can inspect and edit repository content but does not provide a local Python/SQLite execution environment. This session therefore stops short of adding an unexecuted verifier implementation that could falsely classify a terminal batch or mutate a production-style registry. D130 is a source-backed design correction and implementation gate, not a claim that the verifier exists. No code, tests, compilation, Actions, Releases, paid Wordstat calls, production registry, worker wiring, or PR state were changed.


## D131 — first read-only batch terminal verifier implementation

D131 adds `scripts/storage/batch_terminal_verifier.py` with the public entry point
`inspect_batch_terminal_state(db_path, batch_run_id, expected_task_ids, events, *, expected_outcomes=None)`.
The implementation follows the D130 boundary: it requires an existing registry file, opens SQLite through a percent-encoded `file:` URI with `mode=ro`, enables connection-local `query_only`, begins a read transaction, checks the required tables through `sqlite_master`, and performs only SELECT operations. It does not import the general `common.database.connect()` helper, initialize schema, create a cursor, replay events, repair rows, or append Releases.

The verifier:
- validates the complete supplied regional event chain using the pure `verify_queue_event_chain()` function;
- requires one exact `batch_created` event and exact task manifest, and derives the one expected region from registry task rows;
- reduces target task outcome events in stream order, checking membership, exact payload fields, previous-outcome/previous-recorded-at preconditions, deterministic child run IDs, transition ordering and duplicate event IDs;
- rejects unknown target-batch transition types, transitions before creation, duplicate finalization and any task outcome after finalization;
- compares simulated association rows to the registry and requires successful child runs to exist as `wordstat_collection/succeeded`;
- recomputes summary counts/status/total and SHA-256 outcome fingerprint, then compares the finalization payload/precondition, parent status/finished_at/error_summary and exactly one registry finish event's message/details/time;
- reads the existing cursor table directly, accepts an absent cursor row as sequence zero with the zero hash, verifies the cursor is an exact prefix of the full event stream, and distinguishes `not_finalized_ready` from `already_finalized_verified`.

The generic verifier deliberately does not verify Release partition bytes, catalog provenance or task-result CSV bindings. A partitioned caller must independently verify those before treating the batch as operationally complete. The verifier is not yet wired into `activate_and_finalize_partitioned_task_batch()`, `reconcile_pending_batch_links()`, or the production worker. No recovery/finalization caller behavior has changed.

A focused SQLite fixture suite was added at `tests/test_batch_terminal_verifier.py`. It covers a running batch with replayed outcome, verified finalization, lagging cursor, missing/unsuccessful child, wrong outcome precondition, missing registry file/schema, URI-special characters in paths, and byte-for-byte unchanged database contents for a read-only verification.

### D131 execution result and limitation

The push-triggered `Semantic analyzer tests` workflow created run `52782625389` for commit `9c6d5803fede563331590296216b49912e9532db`; it failed in approximately eight seconds before exposing any step records. One retry of the failed job (run attempt 2) also failed before step records were available. GitHub returned no decoded job logs (`BlobNotFound`), so the failure cannot be attributed to the new tests or code. This is **not** a test result: Python compilation and the unit suite remain unverified. The Actions quota/runner issue must be resolved before treating CI as executable evidence.

D131 is an initial implementation, not production readiness. It remains untested in an executable Python/SQLite environment, does not yet include all D129/D130 crash matrix cases, and must undergo code review and test expansion before caller integration. No GitHub Release assets, paid Wordstat requests, production registry, worker cutover, `main`, or PR #6 were changed.


D131 test coverage was then extended with explicit fail-closed cases for a missing cursor table (the verifier must not create it) and duplicate batch-finalization events. These additional cases are present in the staging test file; they have not been executed because the available Actions attempts ended before any step records or logs were available.
