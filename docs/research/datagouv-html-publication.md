# Publishing derived RCP and leaflet HTML on data.gouv.fr

Research checked on 2026-12-02. No dataset was created, credentials read, or resource uploaded.

## API capabilities

Yes: dataset creation, hosted file uploads, replacement uploads, and metadata updates are documented API operations:

| Operation | Endpoint relative to `https://www.data.gouv.fr/api/1` |
| --- | --- |
| Create dataset | `POST /datasets/` |
| Upload file as new resource | `POST /datasets/{dataset_id}/upload/` |
| Replace existing resource file | `POST /datasets/{dataset_id}/resources/{resource_id}/upload/` |
| Update dataset metadata | `PUT /datasets/{dataset_id}/` |
| Update resource metadata | `PUT /datasets/{dataset_id}/resources/{resource_id}/` |

Uploads use multipart field `file`. Persist the returned dataset/resource IDs and update those resources on subsequent runs. The guide says replacement deletes the previous file: replacement alone is not a historical archive. [Official API publishing guide](https://github.com/datagouv/guides.data.gouv.fr/blob/main/documentationdatagouv/api-de-data.gouv.fr/prise-en-main/gerer-un-jeu-de-donnees-par-lapi.md).

Write requests authenticate through `X-API-KEY`. Organization publication requires membership. The guide warns API-created datasets are public by default; maintain `private: true` on dataset writes while drafting. A separate demo API is documented for experimentation. [Official authentication/permissions guide](https://github.com/datagouv/guides.data.gouv.fr/blob/main/documentationdatagouv/api-de-data.gouv.fr/prise-en-main/README.md).

Resource metadata includes `latest`, a permanent URL redirecting to the resource's latest version, alongside checksum, size, MIME, and modification metadata. Use returned metadata rather than constructing storage URLs. Dataset/resource metadata dates indicate platform changes; they do not prove source-document freshness. [Live API schema](https://www.data.gouv.fr/api/1/swagger.json), [resource API reference](https://guides.data.gouv.fr/api-de-data.gouv.fr/reference/datasets).

No dependable current numeric upload-size ceiling or request quota was established in this bounded review. Verify before selecting archive size; do not borrow limits from **Recherche Data Gouv**, a different service. The catalogue API listing itself leaves rate limits and availability undocumented. [Official API listing](https://www.data.gouv.fr/dataservices/api-catalogue-des-donnees-ouvertes-data-gouv-fr).

## Distribution recommendation

The platform supports either hosting uploaded files or referencing externally hosted resources. [Official publication guide](https://guides.data.gouv.fr/jeux-de-donnees).

Design recommendation: publish a small machine-readable manifest plus a compressed HTML snapshot/archive (or a small number of deterministic shards). Avoid making tens of thousands of individual document resources the first design. Include source URL, document identity, source fingerprint, conversion version, HTML checksum, and explicit success/failure status. Upload completed archives first and publish the manifest last; retain previous immutable release files long enough for consumers already reading an older manifest.

A downloadable archive containing HTML is useful open data, but it does not itself provide a public browsing website with a URL for every rendered document. No static-site hosting behavior was established here. If direct browser access matters, expose HTML on a separate static host and reference it from the dataset as well.

Follow-up checked on 2026-12-03: the underlying dataset API's upload handler explicitly rejects MIME types containing `html` with HTTP 415. This overrides the apparent HTML support in generic settings. Publish HTML as text inside CSV/archives instead of standalone `.html` uploads. The upload response directly extends resource metadata with a `success` field; metadata updates return resource metadata. [Official upload handler](https://github.com/opendatateam/udata/blob/master/udata/core/dataset/api.py), [response fields](https://github.com/opendatateam/udata/blob/master/udata/core/dataset/api_fields.py).

## Source attribution and licensing scope

The official BDPM dataset is labelled Licence Ouverte. Its download terms require source/date attribution, preservation of meaning, and no implication of official endorsement. [Dataset](https://www.data.gouv.fr/datasets/base-de-donnees-publique-des-medicaments-base-officielle), [download terms](https://base-donnees-publique.medicaments.gouv.fr/telechargement).

However, BDPM's FAQ explicitly distinguishes the downloadable raw data from RCPs/notices, which are excluded from those raw downloads. Therefore the download licence label alone does not establish a blanket licensing conclusion for every scraped document; confirm the scope before publication. [BDPM FAQ, question 24](https://base-donnees-publique.medicaments.gouv.fr/aide).

EMA's website legal notice permits reproduction/distribution in any format for commercial or non-commercial purposes, with EMA acknowledgement in each copy. Its permission excludes third-party-owned material. Preserve attribution in the HTML itself, source links, and applicable document-specific notices; do not imply EMA endorsement. This is a source-terms observation, not a document-by-document rights assessment. [EMA legal notice](https://www.ema.europa.eu/en/about-us/about-website/legal-notice).
