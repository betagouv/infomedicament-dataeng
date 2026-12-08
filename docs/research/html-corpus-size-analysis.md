# RCP and leaflet export size

Measured 2026-12-04 on the locally generated `tmp/html-dataset/20261204T061333Z-eb5c32fce874/documents.csv`. No database or remote resources were changed by this analysis. The old combined CSV is 2,762,860,912 bytes with 30,084 distinct CIS rows.

| Metric | RCP | Leaflet |
| --- | ---: | ---: |
| Stored documents | 30,005 | 29,962 |
| HTML UTF-8 bytes | 1,783,206,078 | 917,926,078 |
| Approximate text UTF-8 bytes | 1,242,572,812 | 598,418,022 |
| Average HTML bytes/document | 59,430 | 30,636 |
| Markup/entity overhead | 30.3% | 34.8% |
| Table elements | 97,558 | 16,407 |
| Image references | 17,534 | 33,140 |
| Byte-identical unique HTMLs | 28,452 | 28,640 |
| HTML bytes after exact deduplication | 1,630,636,143 | 865,306,124 |
| Largest HTML bytes | 560,714 | 152,530 |
| Centralised documents | 3,543 | 3,503 |
| Centralised HTML bytes | 325,515,871 | 131,264,624 |

Method: stream the CSV, count UTF-8 bytes, estimate text by stripping `<...>` tags and decoding HTML entities, count `<table>`/`<img>` tags, and compare SHA-256 of exact HTML bytes. Text lengths are approximate; these are not clinically validated word counts. Per-field HTML totals exclude CSV escaping and metadata, so they do not sum exactly to the complete file size.

The primary size difference is approximately twice as much text per RCP, with substantially more tables. Relative markup overhead is actually lower for RCPs. Images are referenced by URL, not embedded as binary/base64, and leaflets have more image references. Exact duplicated documents contribute to both totals, but do not explain most of the difference.

A full streaming gzip level-1 pass on the combined CSV produced 802,982,312 bytes in 12.73 seconds (single local measurement; output bytes counted without writing a compressed file). A separate 64 MiB prefix sample at level 6 compressed to 15,646,726 bytes; this sample is not a full-file size estimate.

The publication contract now uses separate `rcps.csv.gz` and `leaflets.csv.gz`, a shared image ZIP, and schema-2 manifest. Published gzip sizes are checked independently; the old combined-file 2 GiB guard no longer applies to the combined uncompressed corpus. No claim is made that either CSV fits the platform's 100 MB default tabular API threshold.
