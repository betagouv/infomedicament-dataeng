# Shared RCP and leaflet HTML: proposed workflow

## Revised scope — 2026-12-03

The user has superseded the automated producer/consumer workflow below. Keep the existing daily incremental import unchanged. Add standalone publication of reviewed database contents and snapshot-import commands. The older orchestration and automatic freshness/fallback proposals below are historical alternatives, not the current implementation target. The implemented commands and exact contract are documented in the README's HTML dataset sharing section.

Each release comprises four versioned resources (updated 2026-12-04):

- `rcps.csv.gz`: one row per stored RCP CIS, with HTML, notification date, identity and URL metadata.
- `leaflets.csv.gz`: corresponding leaflet HTML and metadata, plus notice indication (used for specialty descriptions). Missing documents are omitted; never overwrite existing content with an unresolved document. Both files keep the CIS join key.
- `images.zip`: all image assets referenced by the exported HTML, deduplicated by content hash, including national-source assets. An index maps original URLs to bundled image paths. HTML in the CSV retains its working absolute URLs.
- `manifest.json`: schema/exporter version, snapshot ID, optional release label, generation timestamp, stored row/document/image counts, checksums and linked resource IDs. Actual parser version is unknown because it is not stored in the database.

The importer resolves one manifest, then downloads and validates both compressed CSVs before any writes. It checks the compressed hashes and declared uncompressed sizes, and streams CSV decompression. It does not download the image ZIP or change image URLs; our instances share the existing public image hosting. Independent users may download the matching image ZIP and rewrite URLs using its index. CSV cells contain the complete HTML text, not just URLs. Use a proper UTF-8 CSV writer/reader for multiline values and quotes; spreadsheet display limits do not define the import format. CIS is a textual identifier. Existing metadata needed by database import must survive the round trip. Local raw CSVs remain available for inspection.

No additional document-identity system is needed: CIS plus document type identifies each record. Snapshot identity distinguishes releases. Source URL fields are blank because the stored HTML has no persisted parse-time URL. Current catalog URLs are exported in separately labelled fields. The small manifest describes integrity and the stored corpus, not upstream completeness or automatic freshness.

Implemented command names:

```sh
# Export reviewed database HTML and publish it, without parsing.
infomedicament-dataeng html-dataset publish

# Import a chosen published snapshot, without parsing source documents.
infomedicament-dataeng html-dataset import
```

Publication exports the existing reviewed database contents without running the parser or altering the source database. Users first run existing parsing commands, inspect the stored result, and then invoke publication. A dry-run builds local files without uploading. An incomplete image download or invalid export prevents publication of a new release. Nothing claims to have independently verified upstream coverage.

Import validates the complete CSV before writing, retains absolute image URLs and block IDs, and applies matching CIS records via the existing semantic upsert in a single transaction. Unknown local specialties are counted and skipped. A database failure rolls back the release; rerunning is safe and reapplies it. Explicit imports intentionally replace HTML even when the document date is unchanged, since changed parser output is the purpose. Keep original notification dates. Do not feed snapshot generation time into the normal pipeline's source watermark or discard pending retries. Do not delete or blank documents because they are absent from a snapshot.

Data.gouv supports multiple file types and resource uploads/remote links. Although udata settings list the HTML MIME type, its dataset upload handler explicitly rejects HTML content. HTML text within CSV and image ZIPs avoids direct HTML uploads. Sources: [publication guide](https://guides.data.gouv.fr/jeux-de-donnees/publier-un-jeu-de-donnees), [udata resource settings](https://github.com/opendatateam/udata/blob/master/udata/settings.py), [upload handler](https://github.com/opendatateam/udata/blob/master/udata/core/dataset/api.py).

Both commands read the stable dataset ID from `data_sources/html.yml`, which must be filled with the one-time creation response's `id` and committed. API keys remain environment-only. Publish dry-run can build files before a dataset is configured.

The standalone commands are implemented and covered by local mocked/SQLite tests. No production credentials were read, no live database data was changed, and nothing was created or published on data.gouv. No database migration is needed. The earlier workflow below remains for historical context only.

## Earlier proposal (superseded where it changes daily orchestration)

Status: design proposal, 2026-12-02. No publication or implementation authorized by this investigation. API facts and references are in `datagouv-html-publication.md`.

## Purpose

Publish reusable French RCP and leaflet HTML derived from ANSM and EMA sources. One producer performs expensive extraction; other installations import the output. A producer can run locally and retain its incremental cache between runs. Data.gouv distributes the results; it does not execute the parser.

## Current integration points

- `orchestration.run_daily_sync` imports ANSM, HAS and Grist, then invokes semantic import before building indications and resume tables. Replace the semantic step with a provider that can import published records or produce missing records.
- `cli.import_semantic_documents_from_db` currently combines catalog selection, source download, parsing, EMA presentation matching, image publication and PostgreSQL import. Extract production of portable records from database application.
- EMA parsing is already grouped by distinct PDF URL within a run. Reuse across runs should cache the complete parsed PDF result, then resolve presentations for each CIS. A catalog mapping change may require matching again without PDF extraction.
- `db.import_semantic_documents` already accepts the relevant records: CIS, content HTML, date notification and indication. Preserve these fields so imported notices continue to populate specialty descriptions. A generic CSV table replacement would bypass this behavior.
- The existing semantic watermark and retry ledger track local work. Introduce separate published snapshot/import identity and producer source/cache state. Database schema changes belong in the application repository under its existing ownership convention.

## Initial distribution contract

Use one dataset with a small machine-readable manifest and versioned ZIP snapshots. Each ZIP contains `index.jsonl`, `html/{cis}/{rcp|notice}.html`, and all referenced image assets. Index records retain date notification, indication, source URL, procedure, language and source revision. Shared content/images can be deduplicated internally; CIS/type remains the public lookup key.

The manifest identifies schema and parser versions, snapshot ID, source observation times/revisions, immutable archive URL and SHA-256, document counts and explicitly unresolved documents. Record represented source revision per document, independently of when that source was last checked. Do not equate generation time or a global maximum timestamp with full coverage.

Start with full downloadable snapshots: simpler bootstrap, recovery and public reuse. Measure archive size and download time before adding deltas or sharding. Optionally serve the same HTML at stable public object-storage URLs for direct browser access. A downloadable dataset alone is not a browsable documentation website.

Publish reusable semantic content before instance-specific glossary annotation. Apply glossary spans locally during import. Existing parser defaults accept no glossary terms, but a public enrichment/import interface is needed. Retain images in the public archive, including national-source images: standalone reuse must not depend solely on the producer's CDN or original site. Adapt image URL handling/export so relative bundled references resolve correctly without bypassing current sanitization.

## Incremental producer

1. Observe current ANSM catalog/document revisions and EMA French product-information metadata; save the inventories used by this run.
2. Compare each source revision and expected CIS/type mapping against the previous published inventory and persistent cache.
3. Fetch changed/new sources, and compute their content hashes. Reuse extraction when source bytes and the relevant parser/renderer/dependency version are unchanged. Reparse when extraction semantics change; rematch only when the catalog mapping changes. Retry unresolved failures independently of timestamp selection.
4. For EMA, refresh the URL-keyed PDF cache when report metadata changes. Today the ordinary semantic path can select a changed source but still read old S3 bytes; `get_ema_pdf` bypasses cached bytes only on explicit refresh. Do not carry that behavior into shared publication. HTTP validators can reduce transfers where supported; periodic byte revalidation handles changes not reflected in upstream metadata. No metadata-only check can prove absence of unannounced upstream changes.
5. Assemble records and assets locally; verify coverage, checksums, mappings and schema, then produce a reviewable report. Missing parses remain explicit failures. If retaining a previous successful document, record its old represented revision and stale status; never label it current.
6. Upload a new immutable snapshot, verify availability/checksum, and replace the small current manifest last. Consumers resolve the manifest once and pin its snapshot; retain the old referenced snapshot long enough for readers to finish. Do not rely on a transaction across data.gouv resources.

Cache keys distinguish source-byte extraction, presentation mapping and final rendering. A durable local cache permits normal incremental work on a laptop. A fresh producer bootstraps from the latest published snapshot and refetches only what it cannot establish as reusable. Parser upgrades can still require a corpus-wide rebuild.

## Commands (proposed, do not exist yet)

```sh
# Initial setup, separately authorized: create dataset/resources and save IDs.
infomedicament-dataeng html-dataset init

# Preview differences without uploading.
infomedicament-dataeng html-dataset update --dry-run

# Refresh source inventories, produce changed outputs, validate and publish.
infomedicament-dataeng html-dataset update

# Use only the published output, reporting stale/missing coverage.
infomedicament-dataeng daily-sync --html-source dataset

# Prefer published output; generate only stale/missing records locally.
infomedicament-dataeng daily-sync --html-source auto

# Designated publishing instance can also repair the shared dataset.
infomedicament-dataeng daily-sync --html-source auto --publish-updates
```

Reading public resources should not require an API key. Keep write credentials only on explicitly configured producers. `auto` without publication rights may repair its own database but must report that the public dataset remains behind.

## 05:00 producer / 06:00 consumer (Europe/Paris)

At 05:00 the producer refreshes the source inventory, incrementally produces changed documents and publishes a complete, validated snapshot. Schedule using an explicit timezone so daylight-saving changes preserve local times.

At 06:00 production imports its current ANSM catalog and fetches EMA metadata, then compares its required documents/revisions with the published inventory. If covered, it verifies/downloads the snapshot and upserts records without PDF extraction. Apply only changed record hashes when possible. A fresh or repaired database must bootstrap even if it has no incremental source changes.

If the producer failed, ran long, or upstream changed after 05:00, choose explicit policy: dataset-only retains last-known-good local HTML and reports stale coverage; auto computes only the missing/stale sources. Publishing those repairs is an explicit producer capability. An unavailable source inventory means freshness is unknown, not current. Unavailable data.gouv should not erase valid local records.

Guarantee one *designated* publisher initially, via a shared scheduler/job lock. The current advisory lock prevents overlap only for instances using the same PostgreSQL database; it cannot serialize independent producers with separate databases. Arbitrary multi-writer support requires external coordination or a single publishing service. Merely giving every installation a write key would not guarantee computing each source once.

## Integrity and lifecycle

Consumers validate supported schema, bundle checksum, record uniqueness and safe archive paths, and import a pinned snapshot. Persist applied snapshot/record state only after corresponding database writes succeed. Preserve pending failures and last-known-good records; do not advance a single watermark past failures without keeping them retryable. An absent archive record is not a deletion: use explicit withdrawals/tombstones confirmed against a complete source inventory and a defined removal policy.

Before public release, confirm the applicable reuse terms for each source and extracted illustrations. Document provenance, transformation/parser version and known extraction limitations; identify HTML as a derived representation and link to authoritative originals.

## Suggested implementation order

1. Separate portable document production from local enrichment and database import, and make source-aware cache invalidation explicit.
2. Implement local snapshot build/import and manifest comparison; verify first bootstrap, unchanged rerun, changed PDF at the same URL, parser upgrade, image portability and partial failure handling.
3. Add data.gouv publication with preview/reporting and persisted dataset/resource IDs.
4. Integrate dataset-only and auto modes into daily orchestration; enable one publisher and then schedule producer and consumer.

Measure initial archive size and end-to-end import time before promising a runtime improvement. The architectural benefit is avoiding repeated PDF extraction, not eliminating source checks, transfer or database writes.
