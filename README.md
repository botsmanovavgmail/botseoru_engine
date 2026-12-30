# BotSEO Engine

Private repository for the BotSEO Wordstat and semantic-expansion engine.

## Status

This is an isolated source snapshot copied from `Metallianoru/scripts` branch
`staging/streaming-wordstat-writer-d43`.

- Runtime code, storage/recovery modules, tests, and selected technical docs are included.
- Generated datasets, raw Wordstat CSV exports, reports, and SQLite runtime databases are intentionally excluded.
- Collection workflows are not enabled by this bootstrap commit.
- No production secrets or API credentials are stored in this repository.

The initial validation workflow is intended to run offline tests only. Paid Wordstat
collection and Release publication require a separate explicit operational decision.

## Source snapshot provenance

- Source repository: `Metallianoru/scripts`
- Source ref: `staging/streaming-wordstat-writer-d43`
- Source commit: `61d6adbea90576ad3e2d8bf6600a1ab1cc81d30c`
- Snapshot commit in this repository: `a6340dd90805f3ed4fccf72feca655a499b85d5e`

The snapshot intentionally omits runtime databases, raw collection exports, generated reports,
and the source repository's collection/deployment workflows. The only workflow added here is
offline validation (compile and tests); it does not call Yandex or publish Releases.
