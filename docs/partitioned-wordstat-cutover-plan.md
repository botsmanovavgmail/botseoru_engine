# Partitioned Wordstat storage: production cutover plan

Status: design and dependency inventory only. This document does not enable the cutover or dispatch workflows.

## Confirmed current state

- `scripts/importers/wordstat_importer.py` still inserts every observation payload into the central `keyword_observations` table.
- `scripts/storage/partitioned_wordstat.py` exports a run to a separate SQLite file. Its current reader opens partition files one at a time in read-only mode and copies verified rows into a disk-backed TEMP table; it does not attach every partition. The reader is still an additive migration primitive; production readers and writers are not switched.
- `scripts/storage/observation_catalog.py` provides partition metadata and observation identity indexing, but registration is not called by the production importer.
- The durable task workers restore and stage task CSV results, then invoke the importer. Thus task-level crash recovery and partitioned observation storage are separate capabilities at this point.

## Consumer inventory

The following Python consumers still query `keyword_observations` directly and must be adapted before payload rows can be removed from the registry:

| Consumer | Current dependency |
|---|---|
| `scripts/planners/semantic_expansion_queue.py` | Selects observations by region, impression threshold and optional source run; joins keyword display/normalized query; sorts and limits candidates. |
| `scripts/analyzers/semantic_analyzer.py` | Loads target keywords and observation-derived data for a collection run. |
| `scripts/analyzers/semantic_expansion_audit.py` | Joins successful pipeline runs to observations by run ID. |
| `scripts/planners/semantic_expansion_enqueue_approved.py` | Reads observation payloads while preparing approved queue additions. |
| `scripts/planners/semantic_expansion_prepare_approved_candidates.py` | Reads observations to prepare candidate records. |

The lineage schema also references `keyword_observations(observation_id)`. The existing catalog module documents a shadow-table migration for that foreign key, but this must be verified against the actual migration path and all lineage writers before payload removal.

## Current reader behavior and scalability boundary

The current reader does not attach every partition. It opens each partition
separately in read-only mode, validates its checksum, SQLite integrity, schema,
row count and run identity, then copies rows in bounded batches into one
disk-backed TEMP table. Only the optional central registry is attached
read-only. The existing 15-partition fixture therefore exercises more than the
usual SQLite ATTACH limit without consuming one attachment per partition.

This avoids the ATTACH ceiling and bounds Python-side batch memory, but it is
not yet a scalable production query engine: every reader open verifies and
copies the entire corpus, and the TEMP table requires disk space comparable to
the complete observation dataset. Repeated short queries pay this full startup
cost. Disk-backed TEMP storage prevents an in-memory corpus, but does not make
the I/O cost disappear. The current TEMP table has only its observation-ID
primary-key index; the common `run_id`, `region_id`, and `keyword_id`
filters/joins have no dedicated indexes. The compatibility reader therefore
also risks full scans and sorts for common analytics queries.

The next reader milestone must measure cold-open time, bytes read/written,
temporary disk peak, index-build cost and query latency at realistic partition
counts and data volumes. Evaluate indexes against the actual consumer query
plans rather than adding every possible index blindly. Keep the current compatibility reader for parity testing, but do not
treat it as the final high-volume analytics path. Evaluate a persistent,
verified local cache or partition-pruning/query-planning layer before cutover;
any cache must be keyed by manifest identity and invalidate safely when the
manifest or partition checksums change. Preserve the consumers' filtering,
grouping, ordering and limit semantics, and keep registry access read-only.

## Safe migration sequence

1. **Compatibility API prototype (implemented, tests pending).** The `use_partitioned_observations()` context preserves an existing registry connection while shadowing only `keyword_observations`. The compatibility and reader parity fixtures now cover analyzer grouping/MAX/LIMIT, audit run/config filters and pipeline joins, queue region/impression/source-run filters and ordering, approved-candidate preparation, approved enqueue observation-ID lookup, and related registry lookups. Cleanup on consumer exceptions, partition-load failures, and rejected nested activation is covered by tests. These tests have not been executed. This is a transitional full-copy reader, not the final high-volume query engine.
2. **Shadow parity.** Keep the central payload table intact. For each fixture/run, export a partition, register it in the catalog, and compare every reader result from the partition store with the legacy SQL result (including duplicate handling, empty runs, ordering ties, and source-run filters).
3. **Durable importer.** Change import to write a temporary run partition, validate it (headers, row count, IDs, integrity, checksum), upload and read-back verify the partition asset, then register metadata and observation IDs in the central registry. Mark the pipeline run successful only after the durable partition and registry catalog agree. Exact retries must be idempotent; conflicting retries must fail closed.
4. **Lineage migration.** Move the lineage foreign key to the compact observation identity index using a tested shadow-table migration. Verify foreign_key_check and all lineage insertion paths. Keep IDs stable.
5. **Consumer cutover.** Switch the five consumers to the reader API one by one. Run parity tests locally; only one consolidated CI run after all local checks pass.
6. **Legacy payload retirement.** Only after parity and rollback rehearsals, remove migrated payload rows from the central table (or replace it with a compatibility view where feasible). Never delete source partition Releases during this migration.
7. **Operational rehearsal.** Use synthetic fixtures first. A real GitHub Release write and any paid Wordstat request require separate explicit approval.

## Queue-journal replay dependency on observation payloads

A cross-layer review found that durable enqueue replay is not yet compatible with retiring the central observation payload table:

- `scripts/storage/queue_journal_enqueue.py::apply_task_enqueue_event` validates every lineage link by querying `keyword_observations` for `observation_id`, `keyword_id`, `region_id`, and `run_id`.
- The compact `observation_index` currently stores only `observation_id`, `run_id`, and `partition_id`; it does not preserve the candidate keyword or region identity needed for the same provenance check.
- Consequently, after the planned lineage-FK migration and payload retirement, replaying an already durable `tasks_enqueued` or `approved_tasks_enqueued` event against a restored registry would fail even though its queue event and partition catalog are intact.
- This is not a current production regression: payload retirement and production partition cutover have not occurred. The current legacy table remains present and is still the authoritative source for enqueue validation.
- Do not retire `keyword_observations` or enable production partition cutover until the compact identity/provenance model and replay handler are migrated together. The migration must validate the source observation's keyword, region, and run identity from durable catalog/partition metadata, preserve foreign-key integrity, and include crash-replay tests after the payload table is absent.

The existing enqueue journal payload contains lineage observation IDs and source run IDs, but that alone is not sufficient to prove that an observation belongs to the task's candidate keyword and region once the payload table is gone.

## Production integration blocker

The production collection path is still not wired to the partition store:
`durable_wordstat_collection_worker.process_wordstat_collection()` restores
the task CSV and calls `wordstat_importer.import_csv()`, which writes
`keyword_observations` into the central SQLite registry. The worker does not
call `export_run_partition()`, `upload_partition()`, or
`reconcile_partition_catalog()`. The semantic-expansion durable worker also
imports child results through its callback without a partition export/catalog
step. Therefore the partition writer, GitHub Release backend, and identity
catalog are separate primitives, not one end-to-end durable observation
pipeline.

Do not mark a collection run successful for the partitioned architecture until
the per-run partition has been exported, integrity/checksum-verified, uploaded
and read back, and its metadata plus observation IDs have been registered in
the central registry. A failed partition publication or catalog registration
must be recoverable from the already-staged task result without a new Wordstat
request. The existing importer idempotency guard is keyed by deterministic
`run_id`; task-result Release immutability prevents a different CSV from being
staged under the same task ID.

## Durable importer transaction and retry protocol (design refinement)

The current schema constrains `pipeline_runs.status` to
`queued/running/succeeded/partial/failed/cancelled`; adding a new
`partition_pending` status would require a table-rebuild migration and could
break consumers that assume the existing enum. The first implementation
should therefore use the existing `running` state as the explicit
not-yet-published state. A run must remain `running` until partition upload,
remote read-back verification, and catalog registration have all completed.
Existing durable-worker recovery checks require a child run to be
`succeeded`, so a merely imported-but-not-published run cannot be mistaken
for a completed task.

The importer protocol should be split into three idempotent phases:

1. **Prepare registry rows.** Parse and validate the already-restored CSV,
   compute its full SHA-256, and import keyword metadata plus observation
   rows while leaving the pipeline run `running`. Persist the source digest
   in `pipeline_runs.config_json`. A retry for the same run ID and same
   digest must preserve the already-imported rows and their original
   `collected_at`/source metadata; it must not delete and recreate them.
   A different digest for the same run ID is a hard conflict. Before reusing
   rows, verify their deterministic observation IDs and semantic row values
   against the CSV. This makes partition bytes stable across a retry after
   remote upload but before catalog registration.
2. **Publish and register.** Export the run partition from the prepared
   registry rows, validate the manifest, SQLite integrity, row count and
   checksum, upload it to the per-run Release, and require remote read-back
   verification. Then register the exact partition metadata and observation
   IDs in the central catalog. The storage locator must be deterministic
   (repository, Release tag and asset identity), so an exact retry does not
   conflict merely because a local directory or verification timestamp
   changed.
3. **Finalize.** In a registry transaction, re-read the partition catalog
   row and observation-index count, verify they match the expected run,
   digest/partition identity and row count, and only then transition
   `pipeline_runs.status` from `running` to `succeeded`. If the process
   stops after registration but before this transition, the next attempt
   repeats publication/registration idempotently and completes finalization.

A retry must distinguish a run prepared by this protocol from a legacy
already-succeeded run. Historical `succeeded` rows without the partitioned
source marker are rejected and must be backfilled through a separate
migration/reconciliation state; their historical status alone is not proof
of partition durability. A run carrying this protocol's marker may be retried
after finalization only when the source digest and existing observation rows
match exactly; the retry must still re-export/read back/verify the partition
and catalog before the finalizer returns success idempotently. New
partition-aware imports enter `running` before row import and transition to
`succeeded` only through the finalization phase above.
Any inconsistent state (different source digest, changed row values,
unexpected catalog identity, or missing/corrupt partition assets) fails
closed and requires reconciliation rather than a new paid request.

The first helper should accept an already-restored CSV and inject the
Release upload/download runner for tests. Its synthetic tests must cover:
successful publication; exact retry; upload failure and retry; crash after
remote upload; crash after catalog registration; zero-observation runs;
same-run/different-CSV rejection; and proof that `succeeded` is never
written before verified catalog registration. Do not wire this helper into
either production worker until these tests pass locally. Real Release writes,
Actions, and Wordstat requests remain outside this implementation stage.

### Durable importer coordinator prototype (2026-12-20)

Implemented on the feature branch:
- `scripts/importers/partitioned_wordstat_importer.py` provides an injected
  callback coordinator for the required ordering: prepare registry rows,
  export and locally hash-check the partition, upload, read back and verify,
  register catalog identities, independently verify catalog state, and only
  then finalize the run.
- The coordinator computes the complete source CSV SHA-256 and passes it to
  the prepare callback. The production prepare callback must persist and
  enforce that digest for the run ID; a different digest for the same run
  must fail closed.
- The coordinator validates run identity, safe partition filename, row count,
  schema version, local partition SHA-256 and the remote manifest identity.
  It does not claim that a callback performed its promised verification:
  those callbacks remain mandatory injected dependencies.
- `tests/test_partitioned_wordstat_importer.py` covers callback ordering,
  upload failure, read-back failure, failure after remote upload but before
  catalog registration, catalog verification failure, exact retry delegation,
  remote manifest mismatch, and missing local partition files.

Concrete backend implementation (2026-12-20):
- `scripts/importers/partitioned_wordstat_backend.py` now implements the
  SQLite prepare, partition registration, catalog verification and finalizer
  operations. The source CSV SHA-256, region and expected row count are stored
  in `pipeline_runs.config_json`; the run remains `running` during prepare.
- Prepare imports observations in one SQLite transaction. Exact retries
  compare deterministic observation IDs and semantic row values without
  deleting/reinserting rows or changing original `collected_at` and
  `source_file`. A different digest, legacy succeeded run, or inconsistent
  existing rows fails closed. Duplicate logical rows preserve the legacy
  importer's first-row-wins behavior.
- Partition registration verifies SQLite integrity, SHA-256, run identity,
  row count and exact equality of every exported observation column against
  the registry before writing catalog metadata and observation IDs.
- The concrete callback factory wires the coordinator to
  `export_run_partition`, `upload_partition` and
  `download_partition`. The remote download is re-hashed, checked with
  SQLite `integrity_check`, schema, row count and run identity, and compared
  byte-for-byte with the local partition before catalog registration. Partition
  Releases fail closed unless their asset inventory is exactly one SQLite
  file plus its manifest.
- Finalization checks the source marker, partition catalog metadata, row
  counts, exact observation-ID parity, partition SHA-256/integrity, and the
  complete observation-row values against the local partition inside the
  final SQLite write transaction before changing `running` to `succeeded`.
  A retry of an already-finalized partition-aware run is idempotent only when
  the marker and all durable identities still verify.
- This remains a staging backend: it deliberately keeps the legacy
  `keyword_observations` rows in the central registry so the exporter and
  parity guard have a canonical source. It does **not** yet implement the
  final payload-removal/lineage migration that leaves only the compact
  observation index in the registry.

Validation status:
- `tests/test_partitioned_wordstat_backend.py` adds synthetic SQLite coverage
  for initial prepare/export/register/finalize, preservation on exact retry,
  different-source rejection, missing-catalog refusal, empty partitions,
  legacy succeeded-run rejection, post-finalization retry, duplicate rows,
  registry drift detection, the full callback pipeline with a fake Release
  backend, and recovery after simulated crashes immediately after remote
  partition publication and after catalog registration but before finalization.
- Tests have **not** been executed. No production worker is wired to this
  backend. No real Release upload/download, GitHub Actions, or Wordstat API
  calls were made. Do not wire into production workers until local tests pass
  and a separate production-integration review is complete.

## Required invariants

- A run is visible as successful only if its partition is durable, checksum-verified, catalogued, and readable.
- The central registry contains keyword metadata, queue/rate-limit/task state, partition metadata, and observation identity mappings—not the full growing observation payload.
- Every observation ID remains globally unique and linked to its original run.
- A failed partition upload or registry registration must not cause another paid API request on retry.
- The reader returns the same logical rows and ordering as the legacy implementation.
- No production reader depends on attaching an unbounded number of databases.
- GitHub Releases are versioned storage, not immutable/WORM storage; retention must not delete active partition assets.

## Resource-conscious validation

- Prefer local unit tests and synthetic SQLite fixtures for all reader and migration work.
- Do not dispatch GitHub Actions for each incremental change.
- After the full reader/importer/lineage migration is locally green, run one targeted storage workflow. Run broader semantic CI only if the changed interfaces affect classifier/analyzer behavior.
- Keep the fallback test target `botseoru` available if the organization's Actions minutes are exhausted; validate repository access, secrets, permissions and workflow configuration before moving any workflow.


## Compatibility API progress (2026-12-20)

Implemented on the feature branch:
- `use_partitioned_observations(connection, partition_dir)` in
  `scripts/storage/partitioned_wordstat_compat.py`.
- Reuses the caller's existing SQLite connection, so registry tables remain
  accessible and writes to non-observation registry tables still target the
  main database.
- Creates the TEMP observation shadow only for the context lifetime and
  removes it on normal or exceptional exit.
- Rejects nested activation on the same connection.
- Compatibility-context parity tests now include the exact SQL shapes for
  analyzer grouping/MAX/LIMIT, audit run/config filters, queue region/impression/
  source-run filters and ordering, approved-candidate preparation, and approved
  enqueue observation-ID lookup. The separate reader parity suite also covers
  all five consumers' observation queries plus their related registry lookups.
- Compatibility tests check registry writes and TEMP-table cleanup on exception.

Not yet verified:
- The new tests have not been run.
- Full exact-query coverage for all five consumers is not complete.
- No production consumer has been switched.
- No realistic performance benchmark or index evaluation has been run.
- The full-corpus copy and TEMP disk requirement remain unchanged.


Cross-layer audit correction (2026-12-20):
- The partition Release store's strict two-asset inventory initially conflicted
  with the task-intent Release, which intentionally co-locates the intent
  marker/manifest and append-only request events/checkpoints.
  New request-event assets are named by ledger sequence, so concurrent writers for the same next sequence contend on one non-clobbering asset rather than publishing two differently named events for one sequence. The reader remains backward-compatible with earlier request-ID-based asset names.
- `download_partition` now remains strict by default and has an explicit
  `allow_additional_assets` mode. Only task-intent verification opts into
  that mode; the complete ledger reader independently validates every
  additional asset name, sequence, checkpoint, checksum and hash chain.
- Added a regression test proving ordinary partition restores still reject
  extra assets, while the explicit intent path can read its verified marker
  from a Release containing ledger assets.
- This is a static/code-level correction. The test has not been executed.


Cross-layer recovery audit findings (2026-12-20):
- The production semantic-expansion workflow restores the latest registry
  snapshot before starting the durable worker and attempts a new snapshot
  after the worker even when the worker fails, provided restore succeeded.
  Queue-journal events are published before SQLite mutations; the worker
  replays the verified regional stream before deciding the queue is empty.
- Paid Wordstat requests remain guarded by a durable task intent, request
  event + checkpoint, independent anchor, and read-back verification before
  the collector callback can proceed to HTTP. An intent without a task result
  blocks automatic recollection. This is deliberately fail-closed; the
  external API response-to-result-publication crash window still requires
  manual reconciliation.
- Durable task results are staged and verified before registry import; queue
  success is journaled only after the deterministic child run is imported and
  marked succeeded. The registry snapshot can therefore lag without authorizing
  a blind paid retry: task result Releases and queue journal remain recovery
  sources.
- **Registry snapshot publication gap addressed in code (2026-12-20):**
  registry snapshots now use a third asset,
  `registry-snapshot.commit.json`, as the publication commit marker. The
  ordinary Release may exist while its SQLite file or manifest is only partly
  uploaded, but restore discovery skips every registry Release without the
  marker and selects the newest marker-bearing Release. Before replacing the
  local registry, restore verifies the exact three-asset inventory, the
  partition manifest/SHA-256, SQLite integrity, and marker contents against
  the downloaded database. The marker is uploaded only after the two base
  assets have passed remote read-back verification; its own bytes are then
  read back and checked. If the runner stops after marker upload but before
  the writer verifies it, restore independently verifies it before use.
  Backward compatibility is preserved: a pre-marker snapshot with exactly
  the SQLite file and manifest remains eligible, but restore independently
  verifies its remote bytes, manifest SHA-256 and SQLite integrity. A
  markerless Release with only one base asset is skipped; a marker-bearing
  Release must have the exact three-asset inventory and every asset must be
  uploaded. Once the marker exists, inventory/state inconsistency is corruption:
  restore fails closed instead of silently falling back to an older snapshot.
  Discovery also rejects duplicate asset names. Destination replacement refuses
  symlinked databases and WAL/SHM/rollback-journal sidecars, and uses a unique
  same-directory temporary file before atomic `os.replace`.
- Generic partition upload now resumes an interrupted partial two-asset
  Release: it verifies each already-present asset, uploads only missing
  assets, then reads both back and verifies them. Unexpected assets or
  different bytes still fail closed.
- Synthetic coverage added for partial base-asset retry, crash after commit
  marker upload, exact snapshot retry, refusal to write a marker after failed
  base read-back, fallback past a markerless incomplete newer Release, fail-closed
  handling of committed Releases with incomplete inventory or non-uploaded
  assets, duplicate asset names, legacy two-asset restore, symlinked destination
  refusal, and preservation of the current registry when the commit marker is
  tampered with. These tests have not been executed.
- Cross-store compatibility audit found that task-result staging rejected a
  partial Release before the shared retry-capable uploader could resume it.
  The pre-stage inventory check now permits only a subset of the two expected
  assets; the uploader verifies any existing bytes, adds only the missing
  asset, and the post-stage/restore check still requires the exact pair.
  Task-intent publication now also resumes a partial base pair only when the
  independent request-anchor stream is empty and no extra ledger assets are
  present. A completed intent still blocks automatic re-use. Synthetic tests
  cover both task-result and task-intent partial-upload recovery; not run.
- The same general non-atomic Release-creation window exists for partition
  and task-result Releases. Their callers fail closed on incomplete assets;
  this protects against blind re-collection but may require manual repair.
- The request ledger currently supports at most 499 reserved requests per
  task because each request consumes an event and checkpoint asset plus the
  intent marker in a 1,000-asset Release. The capacity guard runs before the
  next paid HTTP request. This is a hard per-task ceiling, not a global cap.
- GitHub Releases are append-only by application policy, not immutable/WORM
  storage. Deletion or administrative edits are detected by the inventory,
  checksum, chain and tag checks where applicable, but GitHub administrators
  can still alter the underlying objects.

Audit validation boundary:
- This was a static source/workflow audit. No test suite was executed; the
  organization Actions quota remains exhausted. No manual Actions, real
  Releases, or paid Wordstat calls were made.
- The partitioned importer backend is still not wired into either production
  worker. Production task imports continue through the legacy importer until
  a separately reviewed cutover. The backend currently retains the central
  observation payload; payload removal and consumer migration remain future
  work.


### Compact provenance index implementation (2026-12-20)

Implemented on the feature branch as a staging-compatible additive change:

- observation_index now includes keyword_id and region_id alongside observation_id, run_id, and partition_id.
- ensure_catalog_schema() adds the two provenance columns to an older three-column catalog without dropping or rewriting existing index rows. Historical rows remain NULL until a verified partition reconciliation backfills their provenance; NULL values are never accepted as proof during payload-free replay.
- New registrations can provide exact (observation_id, keyword_id, region_id) tuples. Exact retry compares every tuple, not just observation IDs. The partition reconciliation reader and concrete partition importer extract these identities from checksum- and integrity-verified partition rows.
- Enqueue replay continues to use the legacy payload table while it exists. If that table has been retired, it validates lineage against observation_index; a missing catalog or mismatched/NULL provenance fails closed.
- Synthetic tests were added for provenance storage, changed-provenance rejection, and enqueue replay after dropping keyword_observations, including a mismatched-keyword rejection.

Migration boundary:
- Existing three-column catalog rows are preserved but are not automatically trusted. They must be backfilled from their exact verified partition files before payload retirement.
- This is not a production cutover. The importer backend still verifies against the legacy payload table and production workers are not wired to it.
- Tests have not been executed. No Actions, Release writes, or Wordstat API calls were made.


### Consumer and foreign-key cutover audit (2026-12-20)

Static inventory of the current Python consumers found the following direct legacy-table dependencies:

- `scripts/analyzers/semantic_analyzer.py`: analyzer observation query.
- `scripts/analyzers/semantic_expansion_audit.py`: joins observations to pipeline runs.
- `scripts/planners/semantic_expansion_queue.py`: regional run discovery and observation aggregation.
- `scripts/planners/semantic_expansion_prepare_approved_candidates.py`: approved-candidate source query.
- `scripts/planners/semantic_expansion_enqueue_approved.py`: candidate-to-observation lineage selection and enqueue preparation.
- `scripts/storage/observation_catalog.py` and `scripts/importers/partitioned_wordstat_backend.py`: intentionally use the legacy table as staging/import parity source today.

`partitioned_wordstat_compat.use_partitioned_observations()` exists, but this audit found no call sites in the listed production consumers. Its TEMP-table shadowing therefore does not automatically make those consumers partition-aware. In addition, the audit/audit-preparation scripts open their own read-only SQLite connections, so they cannot inherit a TEMP view installed on another connection. Each consumer needs an explicit, same-connection activation (or a query API built directly on the partition reader) before payload retirement.

Foreign-key finding:
- `docs/schema.sql` defines `semantic_expansion_lineage.source_observation_id` as a foreign key to `keyword_observations(observation_id)`. This is the only direct schema-level FK reference to the payload table found in the schema audit.
- Deleting `keyword_observations` before migrating this FK is not a valid cutover. Keeping the same FK while merely adding provenance columns to `observation_index` does not solve the dependency.

Required staged migration (not yet implemented):
1. Keep production payload storage enabled. For every run represented in lineage, export and remotely verify its partition; register a complete compact index containing observation ID, keyword ID, region ID, run ID and partition ID.
2. Verify exact lineage-source parity against the compact index, including all non-NULL source observation IDs. Verify every index row has non-NULL keyword/region provenance and a valid registered partition.
3. Rebuild `semantic_expansion_lineage` in a controlled SQLite migration so `source_observation_id` references `observation_index(observation_id)` rather than `keyword_observations`. Preserve all lineage rows, indexes, composite primary key and the other foreign keys. Run `PRAGMA foreign_key_check` before committing the migration. The catalog schema must be present before the rebuilt FK is used; schema initialization order must be made explicit.
4. Integrate every direct consumer above with a verified partition reader on the same connection. For legacy SQL requiring `keyword_observations`, activate the TEMP compatibility table per connection only after catalog/partition verification; otherwise move the query to a dedicated reader API. Read-only scripts must explicitly open and populate that compatibility scope themselves.
5. Run parity tests for analyzer, queue selection, candidate preparation, enqueue lineage, and audit queries with payload rows absent. Include fresh DB, upgraded DB, partial catalog, missing partition, and FK-check failure cases.
6. Only after all consumers, lineage FK, registry recovery and rollback paths pass may the legacy payload table be retired. This remains blocked; no table drop or production cutover is authorized by this audit.

The current work remains staging-only. Tests have not been executed; no Actions, real Releases, Wordstat API calls, payload-table drops, or production worker changes were performed.


### Lineage observation-FK migration mechanism (2026-12-20)

Implemented on the feature branch as a guarded schema migration:

- Fresh databases define `observation_partitions` and `observation_index` before `semantic_expansion_lineage` in `docs/schema.sql`, so the fresh-schema FK points directly to `observation_index`. Initialization creates/upgrades the catalog and records schema version 3 only when that FK is already present.
- Existing databases retain their legacy FK during ordinary initialization. This is intentional: initialization must remain usable while verified partition backfill is still in progress. After the catalog is complete, the explicit `migrate_lineage_observation_foreign_key()` operation performs the legacy table rebuild; it refuses to run inside a caller-owned transaction.
- `migrate_lineage_observation_foreign_key()` rebuilds `semantic_expansion_lineage` with the same seven columns, composite primary key, CHECK constraint, and the task/keyword/root/run foreign keys. Only `source_observation_id` changes its target from `keyword_observations` to `observation_index`. The parent-key index is recreated.
- Before rebuilding, it requires a clean existing `foreign_key_check`, complete non-NULL compact provenance for every catalog row, exact registered-partition row counts, no orphan index rows, every non-NULL lineage observation ID present in the compact index, and matching lineage source-run IDs.
- The migration temporarily disables SQLite FK enforcement only outside the rebuild transaction, performs the table copy/drop/rename in one `BEGIN IMMEDIATE` transaction, runs a full `foreign_key_check` before commit, and restores FK enforcement in a `finally` block. The version-3 migration marker is written in the same transaction as the rebuild.
- The legacy `keyword_observations` payload table is deliberately retained. This migration changes only the lineage FK; it does not authorize payload deletion or production cutover.
- `tests/test_lineage_fk_migration.py` adds synthetic coverage for fresh initialization, legacy-schema upgrade and row/PK/index/FK preservation, missing compact observations, incomplete provenance, NULL lineage sources, and rollback when the replacement table's constraints reject copied data.

Validation boundary:
- Tests have **not** been executed. No GitHub Actions, Releases, Wordstat API calls, payload-table deletion, consumer cutover, or production worker changes were performed.
- Existing databases with lineage rows cannot pass initialization until their verified partitions have been registered into a complete compact catalog. This is intentional fail-closed behavior; it prevents silently switching the FK to an incomplete index.


### Lineage-aware compact-index backfill (2026-12-20)

- Added `backfill_lineage_observation_index()` as an explicit pre-migration operation. It requires a restored partition directory and refuses to run inside an active SQLite transaction.
- Before registration it compares every non-NULL lineage source run with the available partition manifest. A missing required run stops before any catalog write.
- It then delegates to `reconcile_partition_catalog()`, which independently checks each local partition's manifest SHA-256, SQLite integrity, exact schema, row count, run identity and non-empty observation/keyword/region provenance before idempotent registration.
- Added read-only `verify_lineage_observation_index()`: every non-NULL lineage source must match the compact observation ID, parent keyword, task region, optional source run and registered partition identity. FK existence alone is not treated as sufficient provenance.
- The explicit FK migration now invokes this semantic provenance gate in addition to its catalog inventory and foreign-key checks.
- Added tests using generated SQLite partition fixtures for successful backfill, missing source run before writes, keyword mismatch, region mismatch, and transaction-boundary refusal.
- Operational boundary: callers must first restore the required Release partition assets through the strict remote restore path. The backfill helper verifies the restored local bytes against the manifest; it does not itself fetch Releases or authenticate a caller-provided locator. All manifest partitions are reconciled, so a migration still refuses if any pre-existing catalog row remains incomplete.
- Tests remain unexecuted. No GitHub Actions, Releases, Wordstat API calls, payload deletion or production cutover were performed.


## Read-only lineage migration preflight (2026-12-20)

- `scripts/storage/lineage_migration_preflight.py` exposes
  `build_lineage_migration_preflight_report(connection, partition_dir=None)`
  and a CLI:
  `python -m scripts.storage.lineage_migration_preflight --database <registry.sqlite> --partitions <restored-partition-dir>`.
- The CLI opens the registry with SQLite `mode=ro` and `PRAGMA query_only=ON`;
  exit code 0 means ready, 2 means blocked.
- The report does not write to SQLite, alter files, restore Releases, run
  Actions, or call Wordstat. It reports lineage source runs/IDs, missing
  compact observations, incomplete index provenance, parent-keyword/region/
  source-run mismatches, missing task context, catalog coverage/count errors,
  orphan index rows, FK violations, and the current lineage FK target.
- When given a restored partition directory, it validates the manifest,
  expected file inventory, file presence, SHA-256, SQLite integrity, schema,
  row count, run identity/provenance, catalog-to-manifest identity, and exact
  observation/keyword/region/run parity between each partition and its compact
  index rows.
  Without a directory, it explicitly blocks readiness because partition
  bytes have not been checked.
- The manifest and local file checks do not prove remote Release authenticity;
  restore assets through the strict remote restore path first.
- Synthetic tests cover a ready report, read-only behavior, missing
  observations, provenance mismatches, and fail-closed handling of an invalid
  partition inventory. Tests have not been executed.
- A static review found and fixed an error path that could otherwise leave
  manifest status marked valid after a later inventory-inspection exception;
  any such inspection error now marks the inventory invalid and blocks readiness.
- This is a report only: it does not invoke the FK migration, backfill the
  catalog, drop payload rows, or perform production cutover.

- A second static review identified that checking only each main `.sqlite` file
  could overlook adjacent SQLite `-wal`, `-shm`, or journal files. The preflight
  now requires an exact directory inventory (manifest plus declared partition
  files), rejects undeclared files/directories, and rejects symlinked manifests
  and partition files. Synthetic regression tests were added for an unmanifested
  WAL sidecar and a symlinked manifest. Tests have not been executed.

### Release partition restore audit (2026-12-20)

- `download_partition()` now reads the remote Release asset inventory before and after download and refuses restore if it changes.
- The downloaded directory must contain exactly the complete remote inventory; missing assets, extra local entries, directories and symlinks are rejected. Strict mode still requires exactly the partition plus its manifest; the explicit additional-assets mode permits co-located task-ledger assets but still requires complete inventory.
- Manifest validation now rejects unsafe filenames (including `.` and `..`), path separators, mismatched manifest names, invalid sizes and malformed SHA-256 values. A symlinked destination partition is rejected.
- The GitHub asset-list parser now rejects malformed entries and duplicate asset names rather than silently collapsing them into a set.
- Added synthetic tests for path traversal metadata, incomplete download inventory and a Release inventory race.
- Tests have not been executed. No Release assets were downloaded or changed, no Actions or Wordstat API calls were made, and no production data was modified.


### Registry restore Release/tag identity race protection
- Restore records the immutable GitHub Release ID from discovery and confirms the selected Release endpoint still resolves to that same ID.
- It also records the Git tag ref's direct Git object SHA and type (including annotated-tag objects); both values are re-read after partition download, after marker/inventory verification, and immediately before the atomic local SQLite replacement.
- Missing Release/ref metadata, malformed identity, or any Release ID / tag name / object SHA / object type change aborts restore. The existing destination database is preserved because replacement occurs only after the final identity check.
- Synthetic regression coverage includes Git object SHA changes, object type changes, Release recreation under the same tag, and tag deletion during restore. Tests have been added but not executed; no Actions, real Releases, or Wordstat API calls were performed.
- Destination safety is checked both before remote download and again after the final Release/tag identity check, immediately before `os.replace`; the second check catches WAL/SHM/rollback-journal sidecars or a destination symlink that appeared during the network phase. A regression test creates a WAL sidecar at that late point and verifies the current database is preserved.
- This is a fail-closed guard, not a cross-process SQLite lock: restore must still run under the workflow's writer serialization, with no other process opening or writing the destination database concurrently. A process could otherwise open the database after the final check.
- Snapshot creation now uses a unique same-directory temporary file (rather than a PID-derived name), so concurrent callers in one process cannot collide. The temp file is removed on ordinary exceptions across connection setup, SQLite backup, integrity verification, and replacement; a regression test injects target-connection failure and verifies both cleanup and preservation of the prior target.
- The four inspected collection/apply/audit workflows share `metalliano-wordstat-collection` with `cancel-in-progress: false` and `queue: max`, serializing those GitHub Actions writers. This does not serialize a manually invoked CLI or an external process. A hard runner kill can leave an orphan `.restore` or `.snapshot` temp file; it is not treated as a valid database and does not replace the destination, but persistent self-hosted runners may need periodic stale-temp cleanup. Do not automatically delete matching temp files while a restore may be active.

### Interrupted batch reconciliation (2026-12-21)

- The durable worker now runs the pending batch-link reconciliation after queue-journal replay and before selecting new tasks.
- Reconciliation repairs only pending associations belonging to a still-running batch, and only when the deterministic child run is already imported and succeeded. The repair itself is journaled before local state changes; the affected parent batch is then finalized from its durable task outcomes.
- The task-status filter includes collected so an older running batch can still be repaired after a later recovery attempt has already restored the same child result and marked the task collected.
- Already-finalized partial batches are intentionally not rewritten: their historical summary remains immutable. Filtered/cancelled tasks remain excluded.
- Added synthetic tests for collected-task recovery, finalized-batch preservation, and worker-startup reconciliation. Tests have not been executed. No GitHub Actions, real Releases, Wordstat API calls, or production database changes were performed.
- Added a worker-level sequential-run regression scenario: the first attempt imports and durably stages a task result but fails before recording the parent batch success event; the next worker startup reconciles the old batch, recognizes the succeeded deterministic child, and processes remaining tasks without recollecting the interrupted task. The synthetic test is committed but has not been executed.

### Concurrent queue-journal replay recovery (2026-12-21)

- Added a deterministic two-worker replay regression test. Both workers read the same initial SQLite cursor before either enters the write transaction, forcing the relevant concurrency window.
- SQLite `BEGIN IMMEDIATE` serializes the transactions. The winner applies the event and advances the cursor atomically; the second worker detects that the cursor has changed and fails closed rather than applying the event twice.
- A fresh retry after that conflict reads the advanced cursor and skips the already committed event. The test asserts exactly one domain row and zero newly applied events on retry.
- This is safe at-least-once recovery with a surfaced conflict, not transparent concurrent replay: the losing worker must retry. No automatic retry loop or distributed lock is claimed.
- The regression test has been committed but not executed. No GitHub Actions, real Releases, Wordstat API calls, or production database changes were performed.


### Concurrent queue-event asset publication (2026-12-21)

- Two writers can both observe an unoccupied sequence asset before either uploads. Publication remains no-clobber: neither writer is allowed to replace an existing asset.
- If an upload loses that race, the writer now refreshes the Release inventory and downloads the occupied asset. An exact byte match is accepted as an idempotent success; missing inventory or different bytes fails closed as a conflict.
- Added deterministic two-worker regression tests for simultaneous identical payloads (both calls should resolve to the same event) and conflicting payloads (one winner, one conflict, and a later conflicting retry is rejected).
- This reconciliation is limited to the same asset name and exact bytes. It is not a distributed lock, and different events competing for one sequence still require the losing caller to reread the journal and retry against the new head.
- Tests have been committed but not executed. No GitHub Actions, real Releases, Wordstat API calls, or production database changes were performed.


### Competing queue events and sequence retry (2026-12-21)

- Added a deterministic two-writer scenario where distinct event IDs both initially target the same next sequence and therefore the same Release asset name.
- The no-clobber upload allows only one payload to win. The losing writer fails closed after reading back the occupied asset and finding different bytes; it cannot replace the winner.
- The regression test then retries the losing event through the normal append API. The API rereads and verifies the journal head, assigns the next sequence, and verifies the resulting two-event hash chain.
- This is caller-driven retry, not an automatic retry loop or distributed lock. The caller must retry the same event ID and semantic payload after reconciling the journal.
- Test changes are committed but have not been executed. No Actions, real Releases, Wordstat API calls, or production database changes were performed.

## D6 — end-to-end readiness audit (2026-12-26)

### Confirmed production path

- The multi-topic workflow calls `durable_wordstat_collection_worker.process_wordstat_collection()`; the semantic-expansion workflow calls `semantic_expansion_durable_worker.process_pending_tasks_durable()`.
- Both production paths restore task results before collection, use the shared Wordstat collector with durable intent and request-reservation callbacks, stage/read back CSV results, and then invoke the legacy `wordstat_importer.import_csv()`.
- The semantic-expansion worker also restores request ledgers before queue selection, replays the durable queue journal, checks successful lineage, reconciles pending child-run links, and finalizes batches.
- Neither production worker invokes `publish_partitioned_import()` or `build_partitioned_import_callbacks()`. Production imports therefore still write observation payloads into central `keyword_observations`; the partition backend remains a tested-by-fixture prototype, not the live writer.

### D6 hardening: collector API bypass

- The CLI entry point was disabled, but the importable `wordstat_collector.collect()` function still accepted calls with no durable callbacks. Such a caller could reserve a local API request and dispatch HTTP without publishing the independent task request event/checkpoint/anchor.
- `collect()` now requires both callable `before_request` and `on_request_reserved` callbacks and rejects missing callbacks before loading API credentials or reserving a request.
- Existing direct collector unit tests now pass explicit test callbacks. A regression test asserts that a callback-free call does not load credentials or reserve a request.
- This is an application-level guard against accidental bypass, not a security boundary against arbitrary Python code, monkey-patching, or deliberately supplied no-op callbacks. Production workflow entry points remain the supported route.

### SQLite migration and compatibility

- Fresh schema creation points lineage observation references at `observation_index`; existing legacy registries are not automatically rebuilt by ordinary initialization.
- The lineage FK migration is explicit and fail-closed: it requires complete compact provenance, exact catalog/index counts, no orphan index rows, lineage source identity checks and a full `PRAGMA foreign_key_check` before recording schema migration version 3.
- The migration does not itself populate missing partition assets or backfill catalog rows. A verified remote partition restore, read-only migration preflight, and explicit lineage-aware backfill are prerequisites.
- Legacy `keyword_observations` remains present and is still required by current production importers, readers and some replay paths. Do not remove payload rows or run the lineage migration against production until all consumer and replay dependencies have been cut over and parity/rollback rehearsals are complete.

### Failure and recovery matrix

| Failure boundary | Durable evidence / current behavior | Retry policy |
|---|---|---|
| Before task intent | No paid-attempt intent or request reservation | Safe to start through durable worker |
| Intent exists without a result (even if request ledger is empty) | Existing complete or partial intent may belong to a live runner | Block automatic takeover; manual reconciliation or a new task ID |
| Request event published, final checkpoint missing | Narrow D1 repair accepts only one valid missing tail checkpoint; anchor is reconciled before returning | Safe automatic repair only for this exact state |
| Any request reservation exists, no result | Request may have reached Yandex | Block automatic recollection; manual reconciliation |
| Result staged, registry import not complete | Durable CSV can be restored by stable task ID | Restore-first retry; no new API request |
| Legacy import partially fails | Importer removes run observations before recording failed state | Retry only from restored durable CSV |
| Partition upload/catalog/finalization fails | Partition backend has idempotent phases and remains separate from production worker | Synthetic backend retry only; not yet production-wired |
| Registry snapshot publication interrupted | Commit marker distinguishes complete snapshot; restore verifies inventory, hashes, integrity and durable histories | Restore latest committed snapshot; incomplete newer release ignored |
| Registry restored with lagging queue cursor | Restore guard permits a verified lagging cursor and reports replay requirement | Replay durable queue before selecting new tasks |
| Registry snapshot has cursor ahead/divergent history or broken ledger/anchor | Restore/publication guard fails closed | Stop; manual repair/reconciliation required |

### Readiness verdict

- **Task-level recovery foundation:** statically reviewed and substantially guarded; latest collector bypass was closed. New tests are committed but not executed.
- **Partitioned storage production cutover:** BLOCKED. The production workers still use the legacy importer; partition registration is not part of a live collection transaction; five identified readers and queue/replay paths still depend on the legacy payload table.
- **SQLite production migration:** BLOCKED. Existing registry schema migration, verified partition backfill, lineage FK migration and consumer parity must be rehearsed before payload retirement.
- **Runtime confidence:** incomplete. No current tests were executed; GitHub Actions remain intentionally unused because the organization Actions allowance is exhausted. No real Releases, Wordstat API calls or production database changes were performed.
- **Operational concurrency:** official workflows share one concurrency group, but this is not a distributed lock for external/manual workers or duplicate same-batch-ID processes. Do not run external writers concurrently with the official workflow.
- **PR status:** Draft, not merged. The branch is 793 commits ahead and 1 behind `main`; the one-behind divergence remains intentionally untouched. Mergeability is a transient GitHub report and does not change the production-readiness blockers.

## D7 — opt-in durable-worker partition dual-write (2026-12-26)

### Transaction-boundary correction

- `register_exported_partition()` and `verify_partition_catalog()` previously started SQLite transactions before calling `ensure_catalog_schema()`. That helper uses `executescript()`, which can implicitly commit an active transaction.
- Catalog DDL is now completed before `BEGIN IMMEDIATE` / `BEGIN`, so registry comparison and catalog registration share the intended serialized write transaction, and catalog/index verification shares one stable read snapshot.
- Added a regression test that observes both schema-setup calls occur outside an active transaction. Existing write-lock race coverage remains in place. Tests have not been run.

### Durable worker integration

- Added `publish_partitioned_csv()` as a single entry point for the existing prepare → export → Release upload → remote read-back → catalog registration → catalog verification → finalization coordinator.
- The multi-topic durable Wordstat worker now supports an explicit `--partitioned-import` flag. When enabled, it uses the partition coordinator instead of the legacy importer.
- The semantic-expansion task adapter supports the same explicit mode; the durable semantic worker exposes the flag and rejects custom callback factories in this mode so a test/custom adapter cannot silently bypass the production partition protocol.
- Both production workflow-dispatch definitions expose a boolean `partitioned_import` input, default `false`. This is opt-in; no workflow was run and no Release was created.
- Added tests for adapter routing, required partition paths, and multi-topic worker routing. These tests are committed but unexecuted.

### Important migration constraints

- This is a dual-write foundation, not payload retirement. The backend deliberately retains the canonical `keyword_observations` rows and verifies exact parity before marking the pipeline run succeeded. Central registry snapshots therefore do not become smaller yet.
- Existing legacy-succeeded run IDs without the partition import marker are not silently adopted. If a previously imported task is retried with partition mode enabled, the backend fails closed rather than guessing that the CSV matches the old import. Drain/reconcile legacy in-flight tasks with partition mode disabled, or implement a separately reviewed verified-adoption migration before enabling it broadly.
- Do not enable the workflow input for production collection yet. First execute the focused backend/adapter/worker tests in an authorized test environment, verify Release permissions and storage quotas, test exact retry after each publication boundary, and compare the restored partition reader against legacy query results.
- Reader cutover, lineage FK migration, payload deletion, registry snapshot size reduction, and production default enablement remain blocked.
- No Actions were run, no real GitHub Releases were created, no Wordstat API was called, no production database was modified, and no PR merge was performed.

## D8 — snapshot-rollback recovery audit (2026-12-26)

### Confirmed recovery gap

- The ordinary same-registry retry path is covered: the prepared import marker preserves the original CSV digest, row values, `collected_at`, and `source_file`; partition export then regenerates identical bytes, and the immutable Release uploader accepts the exact retry.
- A different crash boundary is not covered: a worker may publish the per-run partition Release and then terminate before the updated central registry snapshot is durably published. The next workflow restores the previous registry snapshot, which has no prepared `pipeline_runs` marker or observations for that run.
- On retry, `prepare_registry_import()` treats the run as new and assigns a new `collected_at` timestamp. The CSV digest and semantic observations remain identical, but the partition SQLite bytes change because `collected_at` is part of every observation row. On a fresh runner the local partition file is regenerated with those different bytes; `upload_partition()` correctly refuses to overwrite the already-published immutable Release.
- This is fail-closed rather than silent data corruption or a second Wordstat collection: the durable task-result CSV is restored first, and the partition publisher rejects the conflicting bytes. However, automated partition import recovery stalls and needs explicit reconciliation.
- Added `test_registry_snapshot_rollback_recreates_different_partition_bytes` to reproduce this exact boundary using a pre-import registry snapshot and two controlled timestamps. The test is committed but has not been executed.

### Recovery requirements before enabling partition mode

- The immutable remote partition must become the recovery authority when the central registry snapshot predates its publication.
- A future adoption/reconciliation step must first verify the complete Release inventory, manifest, SHA-256, SQLite integrity/schema, run identity, and exact semantic parity against the restored durable CSV.
- Only after that verification may it reconstruct the registry import marker and observation rows while preserving the original partition's `collected_at` and `source_file`; it must then register/verify the compact catalog and finalize the run transactionally.
- Missing, malformed, conflicting, or empty-partition provenance must fail closed. Do not regenerate and attempt to overwrite a published partition, and do not infer original provenance from a new runner timestamp.
- This recovery/adoption mechanism is not implemented in D8. Keep `partitioned_import` disabled in production until it is implemented and its crash/retry tests are executed.

### Other D8 findings

- Crash after remote publication but before catalog registration is covered only when the same registry snapshot survives and the local export regenerates byte-identical data.
- Crash after catalog registration but before `pipeline_runs` finalization is covered by the existing concrete-callback retry test, again assuming the central registry state survives.
- The coordinator's callback-order tests validate orchestration but cannot by themselves prove snapshot rollback recovery; the new backend regression test exercises the concrete SQLite timestamp dependency.
- The current coordinator exports from the legacy `keyword_observations` table and the partition reader remains additive. No consumer cutover or payload retirement is part of this stage.

### D8 status

- Static audit completed for the prepare/export/upload/read-back/register/verify/finalize path and both collection workflow restore/persist orderings.
- One material recovery blocker identified and captured in a regression test; not yet fixed.
- Test not executed. No GitHub Actions, real Releases, Wordstat API calls, production database changes, payload deletion, or PR merge were performed.

## D9 — verified adoption after registry snapshot rollback (2026-12-26)

### Recovery implementation

- Added `partition_release_exists()`, which checks the published Release inventory and treats only the exact GitHub CLI "release not found" response as absence. Permission, network, malformed inventory, Draft, and Prerelease errors propagate and stop recovery.
- Before creating a fresh registry import, the concrete partition callback now checks for an existing per-run Release. If present, it downloads the full Release through the existing inventory/manifest/size/SHA-256 verification path.
- Added `adopt_published_partition()`. It validates SQLite integrity and exact supported schema, compares every semantic observation identity/value and source row against the restored durable CSV, and requires one consistent non-empty original `collected_at` and `source_file` across all rows.
- Adoption reconstructs the missing `pipeline_runs` marker, keyword identities, and observation payload rows in one `BEGIN IMMEDIATE` transaction, preserving provenance from the published partition rather than assigning a new runner timestamp.
- Empty partitions are deliberately not auto-adopted: with no observation rows, the current partition schema carries no original timestamp/source-file provenance. Recovery fails closed rather than inventing it.
- Added `adopt_run_partition_file()` to place the exact downloaded SQLite bytes into the local partition directory and update the local partition manifest. The retry therefore uploads the original bytes, not a newly generated SQLite file that might differ at the binary level.
- The ordinary upload/read-back/catalog verification/finalization protocol then runs unchanged. Existing registry rows are not overwritten; a pre-existing run follows the normal exact-retry checks.

### Regression coverage and constraints

- Added `test_snapshot_rollback_adopts_published_partition_without_rewriting_bytes`: first attempt publishes the immutable remote file and fails; the central DB is restored from a pre-import snapshot; retry discovers and adopts the remote partition, preserves original provenance, completes catalog/finalization, and verifies byte identity.
- Existing D8 byte-difference regression remains as a demonstration of why regenerated SQLite bytes cannot be trusted for this recovery boundary.
- Tests are committed but have not been executed. The fake Release adapter exercises the callback protocol only; it is not a live GitHub Release test.
- Adoption depends on the durable CSV being restored before the partition importer runs, which is the existing task-result recovery contract. A semantic CSV mismatch, mismatched region/run identity, malformed Release, mixed provenance, unsupported schema, or conflicting local registry state fails closed. The current partition manifest does not bind the original raw CSV SHA-256, so byte-level CSV changes that preserve every parsed observation and source-row identity cannot be distinguished during adoption; exact raw-result identity therefore still relies on the durable task-result store's checksum/intent verification.
- The recovery protocol does not make GitHub Releases WORM or provide a distributed lock. It relies on immutable-by-policy asset names, full read-back verification, and the existing workflow writer serialization.

### D9 status

- Snapshot-rollback adoption is implemented for non-empty partitions with verifiable original provenance.
- Empty partition adoption remains intentionally unsupported until provenance is represented independently of observation rows in a separately versioned manifest/marker.
- Production `partitioned_import` remains disabled pending executed focused tests, reader parity/cutover, migration rehearsal, and explicit production approval.
- No Actions, live Releases, Wordstat API calls, production DB changes, payload deletion, or PR merge were performed.

## D10 — bind immutable partition publication to exact durable CSV (2026-12-26)

### Source identity in the Release manifest

- Added partition Release manifest schema version 2 with mandatory `source_sha256` for the production partition coordinator. The value is the SHA-256 of the exact staged durable CSV bytes calculated by the coordinator before preparation.
- The concrete backend captures this digest during `prepare_registry` and passes it into `upload_partition`. The Release uploader validates its lowercase 64-hex form and includes it in the manifest before uploading either asset.
- Upload retry compares the complete manifest bytes/JSON, so reusing a run ID with a different source CSV digest fails closed even when the SQLite partition bytes happen to match.
- `download_partition(return_manifest=True)` returns the parsed manifest only after checking Release publication state, complete asset inventory before/after download, exact downloaded inventory, manifest structure/schema, partition filename, size, and partition SHA-256.
- The backend's snapshot-rollback adoption path now requires schema version 2 and exact equality between the Release `source_sha256` and the currently restored durable CSV digest **before** it reconstructs any registry rows.
- If the central registry already contains the run, the normal retry path first verifies its CSV digest, observation rows, and original provenance, then reuses the already-published partition bytes rather than regenerating a potentially different SQLite file. Catalog registration/finalization still performs exact row parity checks.
- The normal remote read-back phase also requires the manifest's source digest to equal the digest captured during preparation. Thus both adoption and first publication are bound to the exact CSV bytes.
- Generic storage callers may still publish schema-v1 manifests for compatibility, but schema-v1 Releases are intentionally not eligible for automatic registry adoption. Existing pre-D10 partition Releases require an explicit, separately verified migration/reconciliation; do not silently infer their raw CSV digest.

### Regression coverage

- Added Release-store tests for schema-v2 digest round-trip, idempotency rejection when the same run is retried with another CSV digest, and malformed digest rejection.
- Updated the snapshot-rollback adoption fixture to model a schema-v2 Release manifest and the optional manifest read-back result.
- Existing Release tests continue to cover missing/extra assets, Draft/Prerelease, corruption, partial upload, and atomic local restore. They are committed but have not been executed.
- A malformed manifest JSON/non-object is now rejected as a controlled fail-closed error. Atomic download returns both the verified file and manifest when explicitly requested.

### Security and operational boundaries

- SHA-256 binds the exact CSV bytes to the Release manifest and prevents accidental or conflicting retry adoption. It is not a digital signature, WORM guarantee, or protection against a repository administrator who can replace both assets and rewrite repository history.
- The task-result store remains the independent authority for the durable CSV bytes; the Release manifest provides a second durable cross-check. The partition's own SHA-256 independently protects its bytes.
- Empty partition adoption remains unsupported: the current observation schema has no row from which to recover original `collected_at` and `source_file`. D10 now also binds its CSV digest in the manifest, but does not invent the missing observation provenance.
- Legacy schema-v1 Releases are readable by the storage layer, but automatic adoption refuses them because they lack source identity. This is a deliberate compatibility boundary and may require operator reconciliation for any already-published v1 run.

### D10 status

- Exact raw CSV digest is now carried from coordinator input to Release manifest and checked before adoption and after remote read-back.
- Snapshot rollback recovery for non-empty schema-v2 partitions is implemented at the code level; runtime verification remains outstanding.
- Production `partitioned_import` remains disabled pending executed focused tests, reader parity/cutover, migration rehearsal, legacy Release reconciliation, and explicit production approval.
- No Actions, live Releases, Wordstat API calls, production DB changes, payload deletion, or PR merge were performed.
## D11 — repeat cross-layer manifest checks at catalog boundaries (2026-12-26)

- The concrete partition callback factory now has one strict manifest-identity validator used independently by both catalog registration and catalog verification.
- Each boundary rechecks schema version 2, exact run ID, partition filename, partition SHA-256, and the exact durable CSV SHA-256 captured during registry preparation. It also requires a positive integer `size_bytes`.
- This prevents a stale, foreign, or accidentally substituted manifest from reaching catalog registration merely because an earlier upload/read-back callback was expected to have validated it. The verification callback repeats the checks rather than relying on call ordering.
- Added regression tests that prepare/export a run and then present (a) a manifest bound to another CSV digest and (b) a manifest naming another partition file. The first must be rejected before any catalog row is written; the second must be rejected by catalog verification.
- Updated the fake Release fixture to emit schema-v2 manifests with the exact source digest, matching the D10 production contract.

### D11 boundaries and remaining assurance

- The registry catalog still independently compares all partition observation rows against the central payload rows under `BEGIN IMMEDIATE`; finalization rechecks the complete row values, compact provenance index, catalog identity, SQLite integrity and file digest before changing the run to `succeeded`.
- `restore_task_result()` independently verifies the durable task-result inventory, intent, request ledger and anchor chain before returning the CSV to the worker. The production durable-worker ordering restores that result before invoking the importer. The low-level `publish_partitioned_csv()` API itself accepts a filesystem path and does not authenticate a task ID; callers outside the supported durable-worker path must not treat an arbitrary CSV path as a verified task result.
- These checks detect mismatched identities and accidental substitution; GitHub Releases remain mutable by sufficiently privileged repository administrators and SHA-256 is not a signature or WORM guarantee.
- Tests are committed but have not been executed. No Actions, live Releases, Wordstat API calls, production DB changes, payload deletion or PR merge were performed.
- Production `partitioned_import` remains disabled. Reader/consumer cutover, payload retirement and runtime verification remain separate blockers.
## D12 — enforce local partition-directory integrity at import boundaries (2026-12-26)

- Added a backend-level local inventory verifier, independent of the read-only migration preflight. It is invoked after export/adoption, before catalog registration, before catalog verification, and again inside finalization.
- The verifier rejects a symlinked root, manifest or declared partition; missing/non-regular declared files; duplicate run/file identities; unsafe filenames; malformed manifest structure; and any undeclared directory entry.
- The only optional non-manifest entry is the known `.partition-manifest.lock.sqlite` writer lock. Any other file—including SQLite `-wal`, `-shm`, rollback-journal files, abandoned temporary files or unexpected directories—blocks registration/finalization.
- The requested run's local manifest entry must exactly match the import metadata (run ID, filename, row count, schema version and SHA-256), and the actual partition bytes are rehashed before use.
- Added regression tests for an unmanifested WAL-like sidecar, symlinked partition, symlinked manifest, and an unexpected file introduced after catalog registration. The finalizer must leave the pipeline run in `running` when the inventory changes.
- Updated the existing tamper test to accept the earlier detection point: the new inventory verifier can detect the changed bytes before the finalizer's later rehash.

### D12 limits

- This is repeated fail-closed validation, not a filesystem-wide atomic snapshot or a cross-process lock held from inventory inspection through SQLite commit. A hostile process with write access could still race filesystem mutations between checks; the repeated digest check immediately before success remains necessary.
- The known manifest lock file is allowed as a regular file; its transient SQLite sidecars are not. A concurrent writer that leaves sidecars visible causes a safe refusal and should be retried after the writer exits.
- Tests are committed but have not been executed. GitHub Actions remain untouched due to the exhausted organization quota. No live Releases, Wordstat API calls, production DB changes, payload deletion or PR merge were performed.
- Production `partitioned_import` remains disabled. This does not authorize reader cutover or payload retirement.


## D13 — serialize finalization with partition-directory writers (2026-12-26)

- The D12 inventory/hash checks previously ran without holding the SQLite lock used by partition export and remote-partition adoption. A cooperating exporter/adopter could therefore begin changing the manifest or partition after finalizer validation but before the registry transaction committed.
- Finalization now acquires `.partition-manifest.lock.sqlite` with `BEGIN IMMEDIATE` before local inventory validation and retains that transaction until the registry success transaction has committed (or failed). It uses the same lock file and SQLite write-reservation protocol as export/adoption.
- Lock-root and lock-path symlinks/non-regular paths are rejected before opening the lock database. The existing finalizer checks remain inside the lock scope, including the final partition digest immediately before the success transition.
- Added a regression test that attempts a second `BEGIN IMMEDIATE` against the same lock from inside finalizer verification. The competing connection must receive SQLite's locked/busy error, and the finalizer then completes successfully.
- This is cooperative cross-process serialization for code paths using the shared lock. It does not stop a process that directly edits partition files or the manifest while ignoring the protocol; it is not an OS-level access-control boundary or filesystem snapshot. GitHub Actions concurrency and this local lock are not a distributed lock across independent runners.
- Tests are committed but have not been executed. No Actions, live Releases, Wordstat API calls, production DB changes, payload deletion or PR merge were performed. Production `partitioned_import` remains disabled.


## D14 — cross-runner task intent takeover audit (2026-12-26)

- A system-level review of the paid-request lifecycle found a concurrency hole in the previous "intent exists, request ledger empty" recovery rule. An empty ledger proves that no request reservation was durably published yet; it does not prove that the original runner has stopped between publishing intent and publishing its first request event.
- Two runners could therefore both observe the same existing intent with an empty ledger and both resume collection. Sequence-scoped, no-clobber request assets reduce the chance of both reserving the same sequence, but they do not prevent the second runner from appending a later request after the first runner has reserved one. This was an unsafe assumption about task-level ownership.
- The worker now fails closed whenever any intent Release already exists:
  - A complete intent is verified, then automatic takeover is blocked regardless of whether the request ledger is empty or non-empty.
  - A partial intent Release is not automatically repaired because its publisher may still be active; takeover is blocked.
  - A task with a durable result remains restore-first and can be imported without recollection.
  - A task with no intent and no result can still start normally; the first intent publisher must complete read-back verification before the worker reaches the collector.
- This intentionally trades automatic recovery from a crash during/after intent publication for duplicate-paid-request safety. An operator must reconcile an existing intent with no result, or dispatch a new task ID after confirming the prior attempt. Do not delete/reuse intent assets casually.
- Added regression coverage for both complete-empty-ledger and partial-intent takeover attempts. The tests assert that neither path starts or repairs a second collection attempt.
- The guard does not create a distributed lease and cannot prove that a runner has terminated. It is a fail-closed ownership policy: existing intent means no automatic second owner. Official Actions workflows remain serialized by their shared concurrency group; independent manual/external invocations still require unique task IDs and operational discipline.
- Tests are committed but not executed. No Actions, live Releases, Wordstat API calls, production DB changes, payload deletion or PR merge were performed. Production `partitioned_import` remains disabled.


## D15 — concurrent first-time task intent ownership (2026-12-26)

- The D14 takeover guard blocked a runner when it observed an existing intent, but a simultaneous first-time race remained: two runners could both read an absent intent Release before either published it. Because the intent marker payload was deterministic, the shared uploader could treat both identical publications as an exact retry and allow both runners to proceed.
- New intent markers use schema version 2 and include a fresh 128-bit random owner token. A competing publisher has different marker bytes under the same immutable asset name; after the other publisher wins, the stale publisher's upload/read-back comparison fails closed instead of treating the marker as its own claim.
- The verifier continues to accept the exact schema-v1 marker for already-published historical tasks. Existing intents remain non-takeoverable under D14.
- Added a deterministic interleaving regression test: the first runner receives a stale "not found" observation while a competing runner publishes the intent; the stale publisher must reject the different marker bytes, and subsequent attempts remain blocked.
- The request-ledger and anchor stores still use append-only/no-clobber sequence assets rather than a distributed lease. Competing reservations can fail and require reconciliation/retry; this change establishes a single winner for the initial intent marker, not a general-purpose distributed lock.
- Static review also reconfirmed that queue journal same-sequence collisions fail closed, registry snapshot parent checks are optimistic rather than atomic CAS, and workflow concurrency groups do not coordinate manual/external writers. No claim of global serialization is made.
- Regression tests were added but not executed. No GitHub Actions, live Releases, Wordstat API calls, production DB changes, payload deletion or PR merge were performed. Production `partitioned_import` remains disabled.


## D16 — orphaned task-anchor discovery during restore (2026-12-26)

- The restore guard previously discovered task IDs from registry rows and task-intent Releases, then verified the corresponding anchor stream. An anchor Release whose task-intent Release had been deleted could therefore remain outside the discovered task set and escape cross-store verification.
- Discovery now inventories both task-intent and task-anchor Release tags, and independently inventories both Git tag-ref prefixes. It requires exact Release/ref agreement for each family and rejects malformed, unpublished or duplicate anchor Release identities.
- Every discovered anchor Release must map to a currently discovered task-intent ID using the same SHA-256-derived anchor tag convention. An orphan anchor Release therefore blocks registry restore/snapshot verification instead of being silently ignored. Anchor Releases remain optional for tasks with an intent but no request reservation yet.
- Added regression coverage for an orphan anchor Release and for an anchor Release/tag-ref mismatch; updated existing discovery fixtures for the additional independent tag inventory query.
- This detects orphan anchor streams that still exist in GitHub's Release/tag inventories. It cannot detect a stream whose Release and Git tag were both deleted, nor prove GitHub administrators have not altered historical objects. Releases remain mutable platform storage, not WORM.
- Tests were added but not executed. No Actions, live Releases, Wordstat API calls, production DB changes, payload deletion or PR merge were performed. Production `partitioned_import` remains disabled.

## D17 — global request identity and rate-limit recovery audit (2026-12-26)

- Reviewed the complete reservation path: SQLite BEGIN IMMEDIATE serializes rolling-window checks and inserts; a reservation is written before the durable task callback and before HTTP; the worker writes task intent and then the hash-chained request event plus checkpoint and independent anchor before returning to the collector's HTTP call.
- A crash after local reservation but before durable intent/request publication cannot have reached HTTP because both durable callbacks execute before session.post. The local reservation may conservatively remain in the registry and consume budget; if the registry is rolled back before that reservation, no HTTP was sent. A crash after durable request reservation but before/after HTTP remains counted because restore recreates the reservation with outcome reserved, never assumes success or frees budget.
- restore_api_request_events() validates and inserts recovered rows under BEGIN IMMEDIATE; exact retries are idempotent and a conflicting existing request ID fails closed. The rate limiter counts recovered reservations in minute/hour/day windows exactly like live reservations.
- The registry durable-history guard already cross-checks request IDs across every discovered task ledger and rejects reuse across different task IDs, services or timestamps; it also requires every durable reservation to exist in the restored api_request_log. Added a regression test explicitly exercising cross-task request-ID reuse.
- Added a rate-limit recovery regression test proving a restored reservation consumes the hourly hard budget and prevents a new reservation without sleeping through the hard limit.
- No change was needed to the limiter transaction algorithm: the existing immediate transaction protects concurrent reservation budget checks. No request outcome is used to refund a reservation, intentionally preserving conservative accounting for ambiguous network failures.
- Limitations: api_request_log has no task_id column, so the cross-store verifier proves that every durable reservation has a matching global row and that durable IDs are not reused across tasks; it does not attribute unrelated local rows to a task. Such extra rows are conservative budget consumption, not permission to send additional requests. GitHub Releases remain mutable and do not provide a global distributed lock or signed/WORM audit trail.
- Tests were added but not executed. No Actions, live Releases, Wordstat API calls, production DB changes, payload deletion or PR merge were performed. Production partitioned_import remains disabled.

## D18 — аудит целостности выходных данных и восстановления очереди (2026-12-26)

### Подтверждённые дефекты и исправления
- Исправлено регулярное выражение _WORKFLOW_BATCH_ID: двойное экранирование в raw-string не распознавало обычные числовые GITHUB_RUN_ID и GITHUB_RUN_ATTEMPT. Из-за этого _finalize_completed_workflow_batches() пропускал завершённые workflow batch-ы, оставляя их незавершённые claims в статусе running и блокируя повторный подбор задач. Существующий regression test test_completed_workflow_attempt_releases_orphaned_pending_batch_claim покрывает распознавание и освобождение claim.
- Импортёр ранее использовал INSERT OR IGNORE и setdefault для детерминированного observation ID. Если один CSV содержал две строки с одной идентичностью наблюдения (одинаковые нормализованные базовая тема/фраза/регион), но с разным impressions, вторая строка молча терялась, а run мог завершиться succeeded. Теперь conflicting values для одного observation ID отклоняются; транзакция удаляет частичные observation rows и фиксирует run как failed. Идентичные повторы остаются идемпотентными; разные base phrases по-прежнему создают отдельные наблюдения.
- Исправлен устаревший тест коллектора: он ожидал автоматический повтор HTTP-запроса после неоднозначного timeout, хотя текущая безопасная политика намеренно запрещает retry, чтобы не создавать повторные платные запросы. Новый тест проверяет один HTTP-вызов и сохранение неуспешной резервации.

### Дополнительные результаты аудита
- Durable task CSV проходит строгую структурную проверку до публикации результата: точные заголовки, отсутствие неполных CSV-строк, непустые base/query и десятичный impressions; header-only файл допустим как явный нулевой ответ.
- Task results восстанавливаются до импорта; task IDs semantic expansion включают нормализованную фразу и регион. Успешный child run дополнительно сверяется с durable CSV, а успешный batch transition проходит lineage guard.
- Партиционированный импорт пока не является production-путём: production partitioned_import остаётся false; центральная keyword_observations остаётся legacy payload source. Поэтому payload retirement и включение partition-only readers всё ещё запрещены до полного consumer cutover и parity proof.
- Snapshot restore атомарно заменяет SQLite после проверки integrity, Release/tag identity, marker, inventory и durable histories. Однако restore предназначен для bootstrap/восстановления runner DB: он не выполняет универсальное сравнение с произвольной локальной БД и может заменить её содержимое. Не направлять restore на единственную рабочую SQLite с несохранёнными локальными изменениями; перед таким сценарием нужен отдельный explicit downgrade/backup guard.
- GitHub Releases и append-only журналы остаются защищёнными проверками целостности, но не являются WORM-хранилищем или распределённой блокировкой. Внешний администратор с правами на удаление/изменение объектов остаётся за пределами гарантий приложения.

### Проверки и ограничения
- Добавлены/обновлены регрессионные тесты для batch claim recovery, конфликтующих observation duplicates и no-retry поведения коллектора.
- Тесты не запускались: лимит GitHub Actions исчерпан, Actions вручную не запускались. Исправления проверены статически чтением файлов и сопоставлением с существующими тестами.
- Не выполнялись платные Wordstat-запросы, публикация/скачивание реальных Releases, операции с production SQLite, удаление payload, включение production partitioned import или merge PR.


## D19 — семантическая достоверность и fail-closed обработка Wordstat (2026-12-26)

### Подтверждённые дефекты и исправления
- В `wordstat_collector.collect()` отсутствующий `count` подменялся нулём через `item.get("count", 0)`, а пустая phrase молча пропускалась. Это могло превращать malformed API result в формально успешный CSV с искажённой частотностью или незаметно потерянными строками. Теперь каждый result item обязан иметь непустую строковую phrase и поле count, проходящее строгую проверку типа/значения; malformed item прерывает сбор, task не публикуется как успешный. Добавлен тест: отсутствующий count не превращается в 0 и не создаёт строку CSV.
- В `semantic_expansion_queue.enqueue_candidates()` глубина child task вычислялась по существующей parent task без проверки её статуса. Наблюдение могло быть принято в очередь следующего уровня, хотя parent task ещё pending/running/failed. Теперь deeper candidate пропускается, пока parent не имеет durable outcome `collected`. Добавлен тест на parent task в pending.
- В succeeded-run parity importer duplicate identity нормализует базовую фразу через casefold, но retry-проверка сравнивала исходное написание base_phrase побайтно. Поэтому CSV с двумя идентичными наблюдениями, отличающимися только регистром/пробелами базовой фразы, успешно импортировался, но exact retry ошибочно объявлялся конфликтующим. Проверка retry теперь сравнивает ту же нормализованную identity, сохраняя исходную первую строку для точного сравнения с БД. Добавлен тест повторного импорта.

### Проверенная семантическая последовательность
- Нормализация query в importer и generic queue использует casefold + сведение последовательностей whitespace; task identity включает нормализованную фразу и region.
- Generic queue фильтрует observations по region, минимальной частотности и указанному source run; классификация выполняется до применения max_tasks, чтобы нерелевантный шум не занимал лимит.
- Approved enqueue отдельно проверяет exact observation ID set, регион, keyword identity, наличие parent keyword, допустимый статус parent task, поддерживаемую глубину и отсутствие уже существующей queue task.
- Durable worker восстанавливает queue journal и request histories до выбора/сбора новых задач; successful task outcome проверяет полное lineage соответствие enqueue journal.

### Ограничения
- Классификатор релевантности — эвристический набор правил, а не доказательство коммерческого намерения. Пограничные запросы должны оставаться в review/uncertain; статистическая/ручная оценка качества классификации требует реальной выборки, но не нужна для статической проверки целостности.
- Не проверялась свежесть/достоверность самой метрики Wordstat без нового API ответа. Никаких запросов к Яндексу не выполнялось.
- Новые тесты добавлены, но не запускались: Actions лимит исчерпан; вручную Actions не запускались.
- Не выполнялись платные запросы, операции с реальными Releases, production SQLite, payload retirement, production partitioned cutover или merge.


## D20 — межзапусковая дедупликация и сохранение приоритетов (2026-12-26)

### Подтверждённая модель идентичности
- Observation identity остаётся привязанной к run, base phrase, normalized query и region; разные сборы сохраняют самостоятельные observation IDs.
- Semantic task identity дедуплицируется по keyword + region (`UNIQUE(keyword_id, region_id)`); повторное появление фразы из другого run добавляет отдельную lineage-связь, а не создаёт вторую задачу. Существующий тест проверяет одну задачу и две lineage-записи для двух source runs.
- Queue replay проверяет provenance каждой lineage-связи по legacy payload table либо compact `observation_index`; несовпадение keyword/region/source run приводит к отказу.

### Найденные дефекты и исправления
- При повторном появлении уже существующей pending/queued задачи из нового source run lineage добавлялась, но `priority` и `max_impressions` оставались значениями первого запуска. Рост частотности не повышал приоритет, из-за чего перспективная задача могла проигрывать ограниченному `max_tasks` более слабым задачам. Теперь enqueue формирует монотонное обновление: `priority = max(old, capped_new_impressions)`, `max_impressions = max(old, new_impressions)`. Оно включается в hash identity durable enqueue event и применяется тем же queue replay handler; collected/terminal tasks не переприоритизируются. Добавлены проверки enqueue и replay.
- `keyword_id_for()` использует усечённый SHA-256 ID. В importer `INSERT OR IGNORE` мог скрыть редкую коллизию/несогласованную существующую запись: observation могла быть привязана к keyword_id с другим `normalized_query`. После insert теперь выполняется exact identity read-back; несовпадение отклоняет импорт, а transaction cleanup удаляет частичные observations и помечает run failed. Добавлен тест с принудительной коллизией.

### Границы и остаточные риски
- Task dedupe глобален по нормализованному keyword и region, а не по source run; это намеренно. Источники и родительские связи сохраняются отдельно в lineage.
- Приоритет обновляется только у pending/queued задач. Уже collected задача не собирается повторно только из-за роста частотности в новом run; новая observation остаётся в источнике, а повторный платный сбор не инициируется автоматически.
- `max_tasks` ограничивает число новых задач, а не число lineage-связей; существующие задачи могут получать дополнительные lineage links без создания дублей.
- Новые тесты добавлены, но не запускались. Не выполнялись Actions, Wordstat API, реальные Releases, production DB, payload retirement, production cutover или merge.


## D21 — региональная изоляция и канонизация region_id (2026-12-26)

### Проверенная изоляция
- Wordstat collector передаёт один region ID в `regions[]`; importer записывает тот же region в observation identity и строку; semantic task ID включает region; queue selection фильтрует observations/tasks по region.
- Durable worker выбирает задачи только для переданного региона и читает региональный queue stream. Queue replay проверяет region payload против precondition; enqueue handler проверяет каждый task region; batch creation/finalization проверяют, что все задачи принадлежат одному региону и stream ID совпадает. Lineage replay сверяет регион source observation с регионом task; compact observation index хранит region provenance.
- Статический аудит не обнаружил пути, который позволял бы штатному queue replay привязать observation из другого региона к task текущего региона.

### Найденная проблема и исправление
- Region ID принимался как произвольная строка. Пустое значение, пробелы, отрицательное значение или ведущие нули могли пройти до API/БД и сформировать отдельный текстовый namespace для региона, хотя Yandex Wordstat использует строковые ID из своего дерева регионов. Это могло вызвать ошибку API либо разделение данных одного региона под разными строковыми ключами.
- Добавлен `common.config.canonical_region_id()`: принимает строку/целое число, отклоняет bool, пустые значения, пробелы, знаки, нецифровые символы и ведущие нули; возвращает каноническую строку.
- Проверка применяется до API reservation в collector, до импорта, до generic queue selection, до durable worker restore/selection и до approved enqueue.
- Добавлен тест, проверяющий корректный `225` и отказ для пустого значения, whitespace, `0225`, отрицательного и дробного ID на всех основных entry points.

### Граница проверки
- Проверяется синтаксическая каноничность, но не членство ID в актуальном Yandex `GetRegionsTree`. Для полного allowlist-проверочного режима понадобится отдельный сохранённый/версионируемый снимок дерева регионов; live GetRegionsTree/API вызов не выполнялся.
- Официальная схема Wordstat описывает `regions[]` как список строковых ID, а `GetRegionsTree` возвращает ID регионов. Источник: Yandex AI Studio Wordstat GetTop и GetRegionsTree documentation.
- Тесты не запускались. Не выполнялись Actions, Wordstat API, реальные Releases, production DB, payload retirement, production cutover или merge.


## D22 — приоритеты, source-run scope и ограничение max_tasks (2026-12-26)

### Найденная проблема и исправление
- После межзапусковой дедупликации task сохраняет исходный `source_collection_run_id`, а новые source runs добавляют lineage. Worker фильтровал pending tasks только по `task.source_collection_run_id`. Поэтому задача, впервые созданная в run A, а затем получившая новую lineage-связь из run B, не попадала в запуск worker с `source_run_id=B`; приоритизация из D20 обновлялась, но новый run scope не мог выбрать эту задачу.
- Выбор задач теперь учитывает `source_collection_run_id` ИЛИ наличие lineage с `source_run_id` из текущего фильтра. `pending_after_run` использует то же условие, чтобы отчёт не скрывал оставшиеся задачи. Добавлен тест: задача с исходным run A и lineage run B выбирается worker-ом для run B.

### Проверенные правила отбора
- Generic planner сортирует source observations по impressions DESC, collected_at DESC, observation_id; классифицирует полный набор до ограничения; `max_tasks` ограничивает новые task IDs, а не количество observation/lineage links.
- Одинаковая фраза из нескольких базовых запросов группируется в одну task; lineage сохраняет каждую поддержку. Первое observation в детерминированной сортировке задаёт primary lineage/root, а приоритет новой задачи получает максимальную частотность первой строки.
- Durable worker сортирует задачи по `priority DESC, created_at, task_id`, то есть имеет детерминированный tie-break. `max_tasks` применяется после region/source-run scope.
- Повторная observation из нового run теперь повышает priority/max_impressions у pending/queued task монотонно (D20), а worker может выбрать её по новой lineage-связи.

### Остаточные ограничения
- На момент D22 задачи `failed` не включались в selection query. Это исправлено в D23: worker включает их в обычный restore-first selection. Само наличие `failed` не разрешает новый платный запрос — durable intent/result проверяется прежде любого сбора.
- `max_tasks` не ограничивает число lineage links, прикрепляемых к уже существующим задачам; это сохраняет происхождение данных без создания дублей.
- Тест добавлен, но не запускался. Не выполнялись Actions, Wordstat API, реальные Releases, production DB, payload retirement, production cutover или merge.


### Failed-task retry lifecycle audit (2026-12-26)
- The durable worker now selects `failed` tasks alongside `pending` and `queued` tasks, subject to the same region/source-run filters, priority ordering and `max_tasks` bound. Previously, the batch catalog accepted failed tasks and the orchestrator supported retry, but the production selector excluded them permanently.
- Retry remains restore-first: a previously published task result is restored and imported without a new Wordstat request. If an intent exists without a result, task-result restore raises the in-progress/ambiguous-attempt guard; the adapter pauses the batch and does not recollect. A task with no intent/result can proceed to collection because the worker publishes the intent before any request reservation or HTTP call.
- `pending_after_run` now counts failed tasks as retryable work, so the summary does not report an empty queue while failed tasks remain eligible.
- Added regression coverage for retrying a failed task and for refusing recollection when a failed task has an ambiguous durable intent. Tests have not been executed; no Actions, Releases, Wordstat API calls or production data changes were performed.


## D24 — ручная сверка неоднозначных task intents (2026-12-26)

### Результат аудита
- `restore_task_result()` намеренно возвращает `TaskAttemptInProgressError`, если durable intent существует, а durable CSV отсутствует. Это правильно: пустой request ledger не доказывает, что владелец intent уже остановился до первой reservation.
- Установлено, что низкоуровневый безопасный путь публикации восстановленного CSV уже существует: `stage_task_result()` требует существующий и проверяемый intent, проверяет request ledger/anchor при последующем restore, публикует task CSV + manifest и делает read-back/inventory verification. После этого обычный worker восстановит CSV и выполнит импорт без нового Wordstat запроса.
- Однако пользовательской/операторской процедуры для этого пути не было. Поэтому неоднозначные задачи фактически могли оставаться заблокированными навсегда, даже если исходный CSV удалось извлечь из артефакта runner или другой доверенной копии.

### Безопасная ручная процедура
1. Остановить/дождаться завершения всех workflow attempts, которые могли владеть task ID. Не запускать второй worker для этой задачи до выяснения владельца.
2. Найти исходный CSV в артефактах завершившегося runner либо в другой доверенной копии. Не выполнять новый Wordstat запрос для получения замены.
3. Оператор вручную сверяет task ID, базовую фразу, регион и содержимое CSV с исходным заданием/результатом. Hash и Release manifest доказывают целостность опубликованных байтов, но сами по себе не доказывают происхождение CSV от Yandex; это внешняя проверка оператора.
4. После сверки выполнить из корня репозитория следующий локальный скрипт, подставив реальные значения. Он не вызывает Wordstat API и не меняет task status напрямую:

```python
from pathlib import Path
from scripts.storage.task_result_store import (
    restore_task_request_events,
    stage_task_result,
)

repo = "Metallianoru/scripts"
task_id = "REPLACE_WITH_EXACT_TASK_ID"
recovered_csv = Path("REPLACE_WITH_TRUSTED_RECOVERED.csv")

# Validates the complete request ledger and independent anchor chain.
events = restore_task_request_events(repo, task_id)

# Requires the existing intent and publishes the exact recovered CSV
# as the immutable task result, with manifest/read-back verification.
published = stage_task_result(repo, task_id, recovered_csv)

print({
    "task_id": task_id,
    "request_events": len(events),
    "result_sha256": published["sha256"],
    "storage_locator": published["storage_locator"],
})
```

5. После успешной публикации запустить штатный durable worker в обычном согласованном порядке. Его restore-first путь должен восстановить CSV и импортировать его; новый платный сбор не требуется.

### Fail-closed условия
- Если нет проверенного исходного CSV, task остаётся заблокированной. Не удалять intent, не обнулять ledger/anchor и не сбрасывать status вручную.
- Если intent marker, ledger, anchor или Release inventory не проходят проверку, остановиться; не пытаться вручную чинить JSON/asset набор.
- Если Release уже содержит CSV, но manifest отсутствует, штатный restore умеет восстановить только этот строго ограниченный partial-upload случай после проверки intent; несовпадающие/посторонние assets отклоняются.
- Если оператор не может подтвердить происхождение CSV, этот путь использовать нельзя. Новый сбор возможен только как отдельное осознанное решение с новым task ID и сохранением старого ambiguous task для аудита; автоматической очистки старой задачи нет.
- Процедура опирается на GitHub Releases, поэтому это append-only by policy, а не WORM/неизменяемое хранилище. Не считать hash доказательством авторства или достоверности содержимого.

### Границы этапа
- Добавлена документированная ручная процедура на уже существующих API хранилища; автоматическое разрешение неоднозначных intent не добавлялось.
- Не изменялись task status, request ledger, anchor, реальные Releases или production DB. Не выполнялись Actions, Wordstat API calls или merge.
- Процедура требует operator review исходного CSV; без такого подтверждения безопасного автоматического решения нет.



## D26 — consumer read-path and stale-registry audit (2026-12-26)

### Подтверждённое состояние

- `scripts/storage/partitioned_wordstat_compat.py::use_partitioned_observations()` умеет временно подменять `keyword_observations` проверенной TEMP-таблицей, не меняя основную SQLite connection. Но проверка call sites показала, что ключевые production/операторские потребители этот context manager не активируют.
- Прямые обращения к legacy payload table остаются в:
  - `scripts/analyzers/semantic_analyzer.py` — группировка наблюдений по выбранному run;
  - `scripts/analyzers/semantic_expansion_audit.py` — аудит semantic-expansion run с join к `pipeline_runs`;
  - `scripts/planners/semantic_expansion_queue.py` — выбор последнего регионального run и чтение кандидатов;
  - `scripts/planners/semantic_expansion_prepare_approved_candidates.py` — подготовка owner-approved кандидатов;
  - `scripts/planners/semantic_expansion_enqueue_approved.py` — точная проверка observation IDs перед созданием lineage.
- `scripts/collectors/semantic_expansion_durable_worker.py` в основном выбирает task/lineage state, а не payload observations. Но queue planning и approved enqueue до него по-прежнему зависят от payload reader.
- `tests/test_partitioned_wordstat_query_parity.py` доказывает parity выбранных SQL-запросов на partition-backed connection. `tests/test_partitioned_wordstat_compat.py` доказывает корректность TEMP shadow context. Ни один из этих тестов не доказывает, что перечисленные production consumers действительно открывают partition-backed read context.
- Поэтому при переходе writers на partition-only storage без одновременного переключения consumers центральная таблица будет устаревать: часть аналитики и очередей увидит неполные данные. Если payload table удалить раньше миграции consumers, существующие SQL-запросы завершатся ошибкой отсутствующей таблицы.

### Решение по безопасности cutover

- Это **блокирующее условие production cutover и payload retirement**, а не дефект текущего additive режима: сейчас legacy payload table сохраняется и остаётся источником для export.
- Не включать `partitioned_import` в production workflows и не удалять `keyword_observations`, пока каждый consumer не получит явный partition directory/verified restore input и не активирует partition-backed reader на том же SQLite connection, где выполняет свой запрос.
- Для read-only consumers допустим dedicated read-only connection API; для consumers, которые читают observations и одновременно изменяют registry/queue state, использовать тот же connection с TEMP compatibility context, чтобы транзакции и остальные таблицы оставались согласованными.
- Каждый consumer должен иметь integration test, который:
  1. создаёт legacy fixture и эквивалентные verified partitions;
  2. выполняет реальный публичный entry point consumer в обоих режимах;
  3. сравнивает полный результат, включая порядок, агрегаты, source run и observation IDs;
  4. повторяет partition-backed сценарий после удаления/переименования legacy payload table, чтобы исключить скрытый fallback;
  5. проверяет, что при отсутствующей/неполной partition inventory consumer останавливается fail-closed, а не возвращает пустой или частичный результат.
- Отдельно проверить workflow wiring: restore partition assets должен происходить до запуска каждого reader, а путь каталога должен передаваться явно. Наличие партиций только в одном job или другом runner не является доступностью для consumer.
- До выполнения этих условий legacy payload table остаётся обязательной и не должна удаляться.

### Границы D26

- Проведён статический аудит исходников и workflow-facing entry points; production код читателей в этом этапе не переключался.
- Не выполнялись Actions, реальные Releases, Wordstat API calls, payload deletion, production DB mutation, production cutover или merge.
- Тесты не запускались. Query parity и compatibility tests остаются добавленными тестами, но не подтверждают фактическое подключение consumers.

## D27 — strict partition reader inventory validation (2026-12-26)

### Implemented

- The shared `populate_partitioned_observations()` read path now rejects a symlinked/non-directory partition root and a symlinked manifest before reading it.
- After structural manifest validation, the reader verifies the exact directory entry set: `manifest.json`, every declared partition file, and optionally the regular `.partition-manifest.lock.sqlite` file.
- Every declared partition must be a regular non-symlink file. Unexpected files/directories, missing entries, symlinks, SQLite sidecars and temporary files cause a fail-closed error before the consumer is entered.
- This validation is shared by both `use_partitioned_observations()` and `connect_partitioned_observations()`, because both use the same population function.
- Added regression tests for an undeclared extra file and a symlinked partition. These tests are added but have not been executed.

### Explicit remaining boundaries

- Directory inventory verification is a point-in-time check, not an OS-level immutable snapshot. A process with write access could still race filesystem changes after verification; existing checksum/integrity checks and repeated checks at import/finalization remain important.
- This reader validation checks the local manifest and partition bytes. It does **not** by itself prove parity with `observation_partitions` / `observation_index` in a supplied registry database, nor prove that remote Release assets remain available. Registry-catalog cross-validation must be a separate explicit gate before payload retirement.
- `connect_partitioned_observations(..., registry_db=...)` exposes registry tables read-only for legacy SQL compatibility, but callers must not interpret that attachment as a catalog verification.
- No production consumer was switched in D27. The D26 blockers remain: all five listed consumers need explicit reader activation, workflow restore/path wiring, public-entry-point parity tests and missing-inventory fail-closed tests before partition-only operation.
- No production `partitioned_import` toggle, payload retirement, Actions run, real Release operation, Wordstat API call, production database mutation or merge was performed.

## D28 — exact manifest, partition and catalog parity gate (2026-12-26)

### Implemented

- Added `verify_partition_catalog(connection, partition_dir)` as a read-only gate. It refuses to run inside an active SQLite transaction so the caller cannot accidentally mix an uncommitted catalog view with filesystem verification.
- The supplied partition directory is treated as the complete corpus: manifest run IDs and registry `observation_partitions` run IDs must be exactly equal. Missing and extra catalog partitions fail closed.
- For every run, registry metadata must exactly match manifest filename, schema version, row count and SHA-256; the storage locator must be non-empty.
- Each SQLite file is re-hashed, opened read-only, checked with `integrity_check`, schema-checked, row-count checked and verified to contain only its declared run.
- Every `observation_index` row is compared exactly against partition tuples `(observation_id, keyword_id, region_id, run_id, partition_id)`. Missing, extra or altered provenance fails closed.
- Orphan/missing partition references in the compact index are rejected. The function does not mutate or repair the catalog.
- Added a dedicated test module for successful exact parity, wrong keyword provenance, wrong region provenance, missing catalog partition and extra catalog partition. Tests have not been executed.

### Scope and limits

- `verify_partition_catalog` is an explicit operator/migration gate; it is not automatically invoked by the normal partition reader or production workflows yet.
- It requires the caller to supply the complete partition corpus corresponding to the complete catalog. Passing a partial directory intentionally fails if the registry contains additional partitions.
- The gate proves local file/catalog consistency at verification time. It does not independently prove remote Release availability, Yandex source authenticity, or prevent a hostile concurrent filesystem/catalog writer from changing data after the check.
- The existing lineage verifier remains a separate check for task-to-observation parent keyword, region and source-run relationships. Before payload retirement, run both gates against the same restored registry snapshot and complete partition corpus.
- No production consumer or writer was switched. No payload table was removed. No Actions, Releases, Wordstat API, production DB, or merge operation was performed.


## D29 — queue replay and lineage provenance parity (2026-12-27)

### Implemented

- Queue enqueue replay now reads compact provenance whenever the observation_index catalog is present, even while the legacy keyword_observations table still exists.
- If the observation is represented in both stores, replay requires exact equality of (keyword_id, region_id, run_id). A disagreement is rejected rather than silently trusting the legacy payload table.
- Compact provenance is accepted only when its partition_id joins to a registered observation_partitions row with a non-empty storage locator. An orphaned compact identity cannot be hidden by a matching legacy payload row.
- During transitional additive mode, a legacy-only observation may still be replayed if no compact identity exists yet. This preserves current compatibility while catalog backfill is incomplete. Payload-free replay remains strict: with no legacy table, a matching registered compact identity is mandatory.
- Added regression coverage for legacy/compact provenance disagreement and a compact identity whose partition registration is missing, alongside existing payload-free replay and mismatch tests.

### Audit findings and remaining gates

- The lineage schema migration mechanism preserves the lineage primary key, parent index and other foreign keys, then executes PRAGMA foreign_key_check before commit. The migration is explicit; ordinary initialization does not force legacy databases through it before compact backfill is complete.
- verify_lineage_observation_index independently checks source observation ID, parent keyword, task region, optional source run and partition identity. verify_partition_catalog independently checks the complete local partition corpus against the registry catalog and compact index. Both must be run against the same restored registry snapshot and complete verified partition corpus before payload retirement.
- The successful-task recovery guard checks journal-to-lineage row parity and foreign-key integrity. With the compact lineage FK and legacy payload table still present, it checks both provenance stores; after payload retirement it checks the compact index.
- Queue replay still does not download or authenticate partition Releases itself. The workflow/operator must first restore the complete partition set through the strict Release restore path and run the catalog/lineage gates. The storage locator and SHA-256 are integrity metadata, not a cryptographic signature or proof of Yandex provenance.
- The legacy-only fallback is transitional, not permission to retire payloads. Before production cutover, require complete compact catalog coverage and successful payload-free replay tests from a restored registry snapshot.
- No production reader/writer cutover, lineage FK migration on production data, payload deletion, Actions run, real Release operation, Wordstat API call, production DB mutation or merge was performed. Tests have not been executed.


## D30 — partition-backed consumer activation (2026-12-27)

### Implemented

- Added `use_verified_partitioned_observations(connection, partition_dir)`. Before exposing the TEMP compatibility table it runs `verify_partition_catalog` against the same registry connection and the supplied complete partition corpus; only after exact catalog/manifest/partition/index parity succeeds does it populate the TEMP table.
- Added explicit `--partitions` support to all five direct payload consumers identified in the D26 inventory:
  - `scripts/analyzers/semantic_analyzer.py` — source keyword selection;
  - `scripts/analyzers/semantic_expansion_audit.py` — observation audit query;
  - `scripts/planners/semantic_expansion_queue.py` — source-run selection and candidate query;
  - `scripts/planners/semantic_expansion_prepare_approved_candidates.py` — approved-candidate source report;
  - `scripts/planners/semantic_expansion_enqueue_approved.py` — exact approved source-observation validation and lineage creation.
- With `--partitions`, existing SQL continues to use the compatibility name `keyword_observations`, but resolves to the verified TEMP table on the same connection. Without the option, legacy behavior is preserved for compatibility. No consumer silently guesses a partition directory.
- Added a compatibility test asserting the catalog parity gate executes before the TEMP table is exposed.

### Cutover status and remaining blockers

- This is opt-in consumer support, not production cutover. Existing workflow invocations have not yet been wired to restore the complete partition set and pass `--partitions`; they therefore continue to use legacy payload reads.
- Every caller using `--partitions` must supply the complete restored corpus for the same registry snapshot. Partial directories intentionally fail exact catalog parity. Release restore and catalog verification must happen on the same runner before the consumer starts.
- The compatibility TEMP table preserves current SQL semantics, but query parity for every public consumer entry point, including ordering, grouping, aggregate values, observation IDs and lineage side effects, still requires integration tests. Only the existing generic SQL parity suite and one new gate-wiring test cover this path at present.
- `semantic_expansion_enqueue_approved.py` uses a read-write connection in apply mode. The verified TEMP observation table is read-only compatibility input; task/lineage writes remain on the main registry connection and are still governed by the durable queue journal workflow.
- No production workflow wiring, production toggle, payload retirement, Actions run, real Release operation, Wordstat API call, production DB mutation or merge was performed. Tests have not been executed.


### D31 — workflow restore/read-path integration audit

Static inspection of the current workflow definitions found that the D30
consumer opt-in has **not** been activated in Actions:

- `semantic-expansion-preview.yml` and `semantic-expansion-apply.yml`
  invoke the queue planner without `--partitions`.
- `semantic-expansion-audit.yml` invokes the semantic audit without
  `--partitions`, including its report-persistence rerun.
- `semantic-expansion-approved-candidate-preparation.yml` invokes candidate
  preparation without `--partitions`.
- `semantic-expansion-approved-enqueue.yml` invokes both preparation and
  approved enqueue without `--partitions`.
- Collection workflows currently restore the central registry and execute
  durable workers; their `partitioned_import` input remains an additive
  dual-write option, not a read-path restore mechanism.

A complete local partition-corpus restore command is not currently exposed
by `partitioned_wordstat.py`. The available primitives export/adopt individual
run partitions and download a partition when its run ID is already known.
They do not yet discover and restore every partition Release represented by
the restored registry catalog. This is a hard blocker for wiring
`--partitions` into workflows: `verify_partition_catalog()` intentionally
requires exact equality between the local manifest and the complete
`observation_partitions` catalog. Restoring only the selected source run
would fail closed; weakening that equality would hide missing observations.

The correct integration order must be:

1. Restore one central registry snapshot and retain its exact snapshot ID.
2. Restore the complete partition set represented by that snapshot's catalog,
   validating each Release inventory, manifest, source binding, checksum and
   SQLite integrity.
3. Require the local manifest run inventory to equal the registry catalog;
   run `verify_partition_catalog()` and
   `verify_lineage_observation_index()` against that same restored registry.
4. Only then invoke a consumer with the explicit `--partitions` directory.
5. For writers, persist the registry snapshot only after all durable queue
   history has been replayed and the existing publication guards pass.

The Release inventory discovery and full-corpus restore helper must be added
with injected runner tests for missing Releases, extra/orphan Releases,
missing/extra catalog entries, corrupted manifests/assets, interrupted local
restore, and exact retry. It must not infer the expected corpus from the
remote Releases alone: the restored registry catalog is the authoritative
expected inventory. The restore must build a fresh staging directory and
publish it locally only after the entire corpus passes verification.

**D31 decision:** no workflow was switched to partition-backed reads. All
existing consumers continue using the legacy central payload table, and
`partitioned_import` remains false by default. No Actions, Releases, API
requests, production DB changes, or merges were performed.


### D32 — staged full-corpus partition restore

Added `scripts/storage/partition_corpus_restore.py::restore_partition_corpus()`.
It takes an already-restored registry connection (with no active transaction),
uses `observation_partitions` as the sole expected run inventory, and requires
each catalog locator to match the exact repository and per-run Release tag.
For every catalog row it downloads through the existing strict Release reader,
requires manifest schema 2 (CSV source SHA binding), and compares run ID,
filename and partition digest with the catalog. It then adopts the exact SQLite
bytes into a fresh sibling staging directory and checks the row count and
partition digest.

Before publication it runs both `verify_partition_catalog()` and
`verify_lineage_observation_index()` against that same registry connection.
Only the complete staging directory is renamed to the destination. An
interrupted restore leaves the destination unpublished; an existing
destination is accepted only if it independently passes both gates, never
repaired in place. Empty catalogs produce a valid empty manifest. Added
`tests/test_partition_corpus_restore.py` for complete publication and
interrupted-restore non-publication.

**D32 limits / remaining gate:** this helper deliberately does not enumerate
all remote `wordstat-*` Releases to discover orphan partition Releases that
are absent from the restored catalog. It downloads only the exact catalog
inventory. That avoids treating remote Releases as authority, but an orphaned
partition Release caused by registry rollback is not detected by this helper.
A separate remote partition-Release/tag-ref inventory audit and explicit
reconciliation policy are still required before workflows are switched.
The helper also requires modern schema-2 Release manifests; legacy schema-1
partition Releases need an operator-controlled migration/republication path.

No workflow was switched to `--partitions`; no Releases, Actions, Wordstat
API requests, production DB changes, payload retirement, or merge were
performed. Tests were added but not executed.


## D33 — partition Release inventory parity gate

Added `scripts/storage/partition_release_inventory.py::verify_partition_release_inventory()` as a read-only, fail-closed gate. The caller supplies complete, fully paginated Release tag names and Git tag refs; the function compares:

1. partition Release tags against partition Git tag refs;
2. that exact remote set against the complete `observation_partitions` catalog;
3. every catalog storage locator against the expected repository and deterministic `wordstat-<run_id>` tag.

It rejects malformed/duplicate partition tags, invalid catalog identities, locator mismatches, Release/ref drift, orphan Releases/refs, and catalog entries missing remotely. It refuses to run inside an active SQLite transaction. Inventory retrieval is deliberately injected: callers must propagate API/permission/pagination failures and must never translate them into an empty inventory.

Synthetic tests cover exact parity, missing refs, orphan Release/ref, missing remote partition, malformed tags and active-transaction refusal. Tests have not been executed. This is currently a reusable gate, not yet wired into `restore_partition_corpus()` or any workflow; no claim is made that production restore currently enumerates all remote Releases. No Actions, real Release operations, Wordstat API calls, production DB changes, payload retirement or merge were performed.


## D34 — remote Release inventory wired into corpus restore

`restore_partition_corpus()` now fetches complete paginated GitHub Release and matching Git-tag-ref inventories using `gh api --paginate --slurp`. It validates response/page shapes, rejects malformed partition entries and unpublished Draft/Prerelease partition Releases, then calls the D33 exact parity gate against the restored registry snapshot.

The inventory parity check runs before any restore work and again after all partition downloads plus local catalog/lineage verification, immediately before atomic directory publication. Existing destination directories are also revalidated against remote inventory both before and after local verification. Any API, permission, pagination, malformed-response, orphan, missing-ref, or catalog mismatch error propagates and blocks acceptance/publication. No error is converted into an empty inventory.

A synthetic corpus-restore regression test injects an orphan Release/tag appearing between the initial and final inventory reads and asserts that the staged directory is not published. Existing restore tests now inject a deterministic paginated inventory fixture.

**Concurrency limitation:** GitHub Releases and Git refs do not provide a cross-resource atomic snapshot or compare-and-swap transaction. A remote mutation can still occur in the very small interval after the final inventory read and before local `os.replace`. The repeated check narrows and detects changes during download but cannot mathematically eliminate that last race. Treat the restored directory as a point-in-time verified corpus; re-run the inventory gate before each production consumer/cutover boundary. No distributed lock is claimed.

Tests have not been executed. No Actions, live Release reads/writes, Wordstat API calls, production DB changes, payload retirement, workflow cutover or merge were performed.


## D35 — registry snapshot identity bound to partition corpus restore (2026-12-27)

- restore_latest_registry() now returns the SHA-256 of the installed SQLite bytes and the exact GitHub Release/tag identity captured during restore, alongside the existing snapshot ID and partition checkpoint.
- Added verify_registry_snapshot_binding(). It requires a marker-v2 verified snapshot, checks snapshot ID/tag consistency, verifies that the open SQLite connection points to the exact database path returned by restore, compares the database SHA-256 and canonical partition-catalog checkpoint, and rechecks the remote Release ID and Git ref object identity.
- restore_partition_corpus() now requires this explicit snapshot context. It validates the binding before reading the catalog, again after the initial remote inventory read, and again after downloads/local catalog+lineage checks immediately before publication. Existing destination acceptance is subject to the same binding checks.
- Legacy markerless / marker-v1 registry snapshots remain restorable for compatibility, but are deliberately ineligible for partition-corpus restore because they do not carry the v2 catalog checkpoint. This is fail-closed, not an automatic migration.
- Added synthetic tests for missing snapshot context and registry-byte drift after binding, and updated restore fixtures to supply a stable verified context.
- Rollback semantics: if an older registry snapshot omits already-published partition Releases, D33 exact remote/catalog parity still blocks restore. D35 binds the selected registry generation; it does not silently adopt orphan Releases or reconstruct lost catalog/lineage data.
- Tests have not been executed. No GitHub Actions, live Release operations, Wordstat API calls, production DB changes, payload retirement, workflow cutover or merge were performed.
- Remaining limitation: GitHub Release/tag identity is rechecked at defined boundaries, but GitHub does not provide a cross-resource atomic transaction with local filesystem publication. The final remote check-to-os.replace interval remains a narrow point-in-time race.


## D36 — fail-closed partitioned runtime restore orchestration (2026-12-27)

- Added `scripts/storage/partitioned_runtime_restore.py` with `restore_partitioned_runtime(repo, database, partition_dir)` and CLI flags `--repo`, `--database`, `--partitions`.
- The orchestrator restores the latest central registry first, requires a marker-v2 verified snapshot (rejects bootstrap and markerless/legacy snapshots), opens the exact restored database read-only, enables SQLite `query_only`, and passes the exact returned snapshot binding into `restore_partition_corpus()`.
- A runtime-ready result is returned only after full partition Release inventory, manifest/checksum/integrity, catalog and lineage verification complete. Any failure propagates and prevents a ready result.
- Added synthetic tests for bootstrap rejection, legacy snapshot rejection, exact binding propagation/read-only connection, and corpus restore failure. Tests have not been executed.
- Workflow audit: the existing semantic audit, preview, apply, approved-candidate preparation and approved-enqueue workflows restore only the central registry; they do not yet invoke the new corpus orchestrator or pass `--partitions` to consumers. Collection workflows retain the legacy importer path unless explicitly configured for dual-write. No workflow was switched in D36.
- This is a safe shared bootstrap primitive, not a production cutover. It does not keep a shared SQLite connection open for downstream consumers; workflow serialization and per-consumer verified catalog checks remain necessary. Before wiring workflows, add explicit orchestration steps and pass the same restored partition directory to each partition-capable consumer. Read-only and mutating workflows must retain their current permissions and concurrency boundaries.
- No Actions were run, no real Releases were read or written, no Wordstat API calls were made, no production database or workflow was changed, and no PR merge occurred.
