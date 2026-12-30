# Durable Wordstat storage and recovery

## Central registry

The working registry is `data/registry/seo_pipeline.db`. Git contains only the bootstrap copy and schema/code; after the first successful snapshot, the newest published registry Release is authoritative.

- Restore: `python -m scripts.storage.registry_snapshot_store restore --repo OWNER/REPO --database data/registry/seo_pipeline.db`
- Publish: `python -m scripts.storage.registry_snapshot_store upload --repo OWNER/REPO --snapshot-id RUN_ID-ATTEMPT --database data/registry/seo_pipeline.db`
- Snapshot creation uses SQLite's backup API, then `PRAGMA integrity_check`.
- Download verifies the Release asset manifest/checksum and SQLite integrity before atomically replacing the working database.
- A missing Release and missing matching Git tag means bootstrap from the checked-in database. A tag without a corresponding published Release is an error, not permission to fall back to stale Git data.
- Writer and database-reader workflows share the `metalliano-wordstat-collection` concurrency group.

GitHub Releases are versioned storage, not immutable/WORM storage. Do not delete registry, task-intent, or task-result Releases/tags. Snapshot retention/pruning is intentionally not automated.

## Per-task paid-request recovery

For each task ID, the worker uses two Releases:

- `wordstat-TASK-INTENT-{task_id}`: created and read-back-verified after the local rate limiter reserves a request but before the HTTP call. It also receives one small `request-{request_id}.json` asset for every reserved API request, each read back before the HTTP call.
- `wordstat-TASK-{task_id}`: contains the CSV result and its checksum manifest, uploaded and verified before import.

Recovery behavior:

1. No result and no intent marker: the task has not reached a paid request; collection may start.
2. Result plus intent marker: restore the CSV and the exact rate-limiter reservation events; import with the stable task run ID. Do not call Wordstat again.
3. Intent marker but no result: restore any recorded rate-limiter events, then stop for manual reconciliation. The system cannot know whether the provider completed the request before the runner failed, so it must not recollect automatically.
4. Result without its intent marker, malformed assets, checksum failures, or conflicting request IDs: fail closed.

The same mechanism is used by semantic-expansion tasks and the general multi-topic Wordstat workflow. The collector writes the intent and request-event assets after reservation and before `session.post`; a preflight failure before reservation does not create an intent marker.

## Operational notes

- The central registry is snapshotted at the end of each writer workflow. If a runner dies before that snapshot, task Releases and request-event assets allow the next runner to restore/import completed work and rebuild the missing rate-limiter rows before making another request.
- Empty header-only Wordstat CSVs are valid zero-result responses and are imported as successful idempotent runs only through the durable task workers.
- Malformed CSVs and ambiguous paid attempts stop the batch. Manual reconciliation is required; there is no automatic marker deletion/reset.
- The clean-runner CI smoke test currently verifies read-only Release discovery and bootstrap behavior. Full upload/restore behavior is covered with a GitHub Release emulator; no real registry or task Releases have been created by tests.
