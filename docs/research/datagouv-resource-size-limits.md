# data.gouv.fr resource size limits

Checked 2026-12-04. Scope: the public **data.gouv.fr** publication platform, not recherche.data.gouv.fr. Read-only research; no uploads or credentials used.

## Hosted resource size

No current numeric hard cap for a hosted resource was established from the official sources reviewed. In the platform forum on 2026-02-23, Pierlou Ramade stated that there is no a priori resource size limit, while explaining that multi-GB CSVs create usability tradeoffs. He advised keeping resource counts limited, using a replaced complete file or sensible dated partitions rather than adding a resource every day. On 2026-02-24 he specifically recommended CSV.GZ for reducing volume and said the platform's applications accept it. This is a platform staff statement, **not a guarantee that every upload method accepts an arbitrarily large HTTP request**. [Official forum, posts 4 and 6](https://forum.data.gouv.fr/t/bonne-pratique-publication-dun-jeu-de-donnees-mis-a-jour-quotidiennement/731).

The observed local 2 GiB guard should therefore not be described as a verified data.gouv.fr hosting limit. Its value is 2,147,483,648 bytes; a local preflight failure does not establish a remote rejection.

## Upload transport and request limits

The official upload API documents multipart fields `file`, `uuid`, `filename`, `partindex`, `partbyteoffset`, `totalparts`, and `chunksize`, on both new-resource and resource replacement upload routes. Thus the API has an application-level chunk upload protocol; an automated publisher need not assume a single request containing the complete file. [Official API reference](https://guides.data.gouv.fr/api-de-data.gouv.fr/reference/datasets).

Upstream udata's dataset upload code delegates to its storage upload handler, and its settings define upload-chunk cleanup retention of 24 hours. Neither establishes the deployed public platform's per-request body limit. The inspected upstream settings did not expose a `MAX_CONTENT_LENGTH` value; the underlying storage handler and current browser uploader configuration could not be verified in this bounded investigation. [Dataset upload implementation](https://github.com/opendatateam/udata/blob/main/udata/core/dataset/api.py), [upstream settings](https://github.com/opendatateam/udata/blob/main/udata/settings.py).

**Unknown:** the production reverse proxy/request body ceiling, upload timeouts, current browser chunk size, and whether a single 2.6 GiB multipart request would succeed. Do not equate transport chunks with publishing multiple resource files. No live upload was attempted.

## Automatic tabular API and preview

These are processing/feature limits, **not hosting limits**. The official current API tabulaire page documents the following default maximum input sizes:

| Format | Published default limit |
| --- | ---: |
| CSV | 100 Mo |
| CSV.GZ | 100 Mo |
| XLS | 50 Mo |
| XLSX | 12.5 Mo |
| Parquet | 50 Mo |

The page allows requesting a processing exception from support. Preserve the source's “Mo” units; these published labels do not establish an exact byte boundary. [Official API tabulaire description](https://www.data.gouv.fr/dataservices/api-tabulaire-data-gouv-fr-beta).

On 2026-05-19, platform staff clarified that the size **before decompression** is used. On 2026-05-20 they gave lower demo processing thresholds (CSV/CSV.GZ 10 Mo, XLS 5 Mo, XLSX 1.25 Mo), and on May 21 confirmed the 50 Mo Parquet threshold on both demo and production and case-by-case exceptions. These numbers must not be presented as publication upload caps. [Official forum explanation](https://forum.data.gouv.fr/t/aucune-api-api-tabulaire/866).

The reuse guide separately describes tabular preview availability for files up to 100 Mo, displaying the first five rows. It is not evidence that larger files cannot be hosted. [Official preview guide](https://guides.data.gouv.fr/guides/reutiliser-des-donnees/guide-traitement-et-analyse-de-donnees/prendre-connaissance-et-evaluer-la-qualite-de-donnees).

## Recommendation for the 2.6 GiB HTML-content CSV

Local measurements supplied by the parent investigation for `tmp/html-dataset/20261204T061333Z-eb5c32fce874/documents.csv`: 2,762,860,912 bytes, 30,084 CIS rows; 30,005 RCP HTML values totaling 1,783,206,078 UTF-8 bytes and 29,962 notice HTML values totaling 917,926,078 UTF-8 bytes. Largest RCP value: 560,714 bytes; largest notice: 152,530 bytes. A full-file gzip level-1 streaming measurement produced **802,982,312 bytes** in 12.73 seconds (counted without saving an archive). This is below the local 2 GiB guard, but above the published 100 Mo automatic tabular API threshold. The current repository upload client sends the full resource in one disk-backed multipart request, rather than using the application chunk protocol.

Prefer one complete **CSV.GZ** resource initially: compressing repeated HTML should reduce transfer/storage volume, while retaining a standard recoverable CSV. Measure the actual compressed output before choosing transport or promising automatic tabular API availability. A compressed file above 100 Mo remains outside the published default tabular processing threshold, even if hosting succeeds.

If that file is still too large for the proven transport, implement the documented upload chunk protocol while preserving one downloadable resource, or use a small number of independently valid CSV partitions with headers when separate downloads improve reuse. Avoid arbitrary byte splits and indefinite daily resource accumulation. Treat the choice as a publishing/consumer requirement, not compliance with an unverified 2 GiB platform cap. A Parquet alternative may help consumers but has its own 50 Mo default automatic API threshold.
