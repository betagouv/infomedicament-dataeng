"""Portable database exports, completed publications and parser-free imports."""

import csv
import gzip
import json
import sys
import zipfile
from datetime import date
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, event, text

from infomedicament_dataeng import cli, db, html_dataset


@pytest.fixture
def stored_rows():
    return [
        {
            "cis": "61234567",
            "denomination": 'Médicament, "test"',
            "procedure": "CENTRALISEE",
            "code_ema": "EMEA/H/C/1234",
            "rcp_html": '<p data-block-id="rcp-b0001">Été, "texte"\n' + "long " * 30_000 + "</p>"
            '<figure><img src="https://cdn.example.test/images/centralise/abc.png"/></figure>',
            "notice_html": '<p data-block-id="notice-b0001">Notice</p>'
            '<img src="https://ansm.example.test/images/a.png"/>',
            "rcp_date_notif": date(2026, 9, 25),
            "notice_date_notif": None,
            "notice_indication": "Indication\navec virgule, et accents é",
            "rcp_catalog_url": "https://ansm.example.test/current-rcp.htm",
            "notice_catalog_url": "https://ansm.example.test/current-notice.htm",
        },
        {"cis": "62345678", "notice_html": "<p>Une autre notice</p>"},
    ]


@pytest.fixture
def snapshot(monkeypatch, tmp_path, stored_rows):
    monkeypatch.setattr(
        html_dataset,
        "get_config",
        lambda: SimpleNamespace(postgres="postgres", cdn_base_url="https://cdn.example.test/images"),
    )
    monkeypatch.setattr(html_dataset, "iter_semantic_snapshot", lambda config: iter(stored_rows))
    # Two distinct URLs contain the same bytes and should share one archive member.
    monkeypatch.setattr(html_dataset, "_download", lambda url, destination, **kwargs: destination.write_bytes(b"png"))
    return html_dataset.build_snapshot(tmp_path, label="Reviewed parser improvements")


def test_export_preserves_reviewed_html_and_bundles_all_images(snapshot, stored_rows):
    manifest = json.loads(snapshot.read_text())
    rows = list(html_dataset._csv_rows(snapshot.parent / "rcps.csv.gz", "rcp"))
    notices = list(html_dataset._csv_rows(snapshot.parent / "leaflets.csv.gz", "notice"))

    assert rows[0]["rcp_html"] == stored_rows[0]["rcp_html"]
    assert notices[0]["notice_html"] == stored_rows[0]["notice_html"]
    assert rows[0]["denomination"] == stored_rows[0]["denomination"]
    assert notices[0]["notice_indication"] == stored_rows[0]["notice_indication"]
    assert rows[0]["rcp_date_notif"] == "2026-09-25"
    assert rows[0]["notice_date_notif"] == ""
    assert rows[0]["rcp_source_url"] == ""
    assert rows[0]["rcp_catalog_url"] == stored_rows[0]["rcp_catalog_url"]
    assert len(rows) == 1
    assert notices[1]["rcp_html"] == ""
    assert notices[1]["cis"] == "62345678"
    assert manifest["parser_version"] is None
    assert manifest["label"] == "Reviewed parser improvements"
    assert manifest["counts"] == {
        "rows": 2,
        "rcp": 1,
        "notice": 2,
        "images": 1,
        "image_urls": 2,
        "unavailable_image_urls": 0,
    }
    assert manifest["images_complete"] is True
    html_dataset._validate_csvs(snapshot.parent, manifest)
    assert manifest["schema_version"] == 3
    assert manifest["files"]["rcp"]["uncompressed_size"] == (snapshot.parent / "rcps.csv").stat().st_size
    assert manifest["files"]["rcp"]["size"] < manifest["files"]["rcp"]["uncompressed_size"]
    with zipfile.ZipFile(snapshot.parent / "images.zip") as archive:
        index = json.loads(archive.read("index.json"))
        assert len(index) == 2
        assert index[0]["path"] == index[1]["path"]
        assert archive.read(index[0]["path"]) == b"png"


def test_publish_commits_manifest_after_immutable_files(monkeypatch, snapshot):
    uploads = []
    monkeypatch.setenv("DATAGOUV_API_KEY", "test-key")

    def upload(dataset_id, path, filename, *, title, api_key):
        uploads.append((path.name, title, filename, api_key))
        return {"id": f"resource-{len(uploads)}", "url": f"https://files.example.test/{filename}"}

    monkeypatch.setattr(html_dataset, "_upload", upload)
    assert html_dataset.publish_snapshot("dataset-id", snapshot) == "resource-4"

    assert [entry[0] for entry in uploads] == [
        "rcps.csv.gz",
        "leaflets.csv.gz",
        "images.zip",
        "published-manifest.json",
    ]
    assert uploads[0][2].startswith("rcps-") and uploads[0][2].endswith(".csv.gz")
    assert uploads[1][2].startswith("leaflets-") and uploads[1][2].endswith(".csv.gz")
    published = json.loads((snapshot.parent / "published-manifest.json").read_text())
    assert uploads[-1][1] == html_dataset.MANIFEST_TITLE_PREFIX + published["snapshot_id"]
    assert published["files"]["rcp"]["resource_id"] == "resource-1"
    assert published["files"]["notice"]["resource_id"] == "resource-2"
    assert published["files"]["images"]["resource_id"] == "resource-3"
    assert html_dataset._sha256(snapshot.parent / "rcps.csv.gz") == published["files"]["rcp"]["sha256"]


def test_failed_image_upload_does_not_advertise_release(monkeypatch, snapshot):
    uploads = []
    monkeypatch.setenv("DATAGOUV_API_KEY", "test-key")

    def upload(dataset_id, path, filename, **kwargs):
        uploads.append(path.name)
        if path.suffix == ".zip":
            raise RuntimeError("upload failed")
        return {"id": "csv-id", "url": "https://files.example.test/documents.csv"}

    monkeypatch.setattr(html_dataset, "_upload", upload)
    with pytest.raises(RuntimeError, match="upload failed"):
        html_dataset.publish_snapshot("dataset-id", snapshot)
    assert uploads == ["rcps.csv.gz", "leaflets.csv.gz", "images.zip"]


@pytest.fixture
def published_downloads(monkeypatch, snapshot):
    manifest = json.loads(snapshot.read_text())
    manifest["files"]["rcp"]["resource_id"] = "rcp-id"
    manifest["files"]["notice"]["resource_id"] = "notice-id"
    manifest["files"]["images"]["resource_id"] = "zip-id"
    manifest_url = "https://files.example.test/manifest.json"
    rcp_url = "https://files.example.test/rcps.csv.gz"
    notice_url = "https://files.example.test/leaflets.csv.gz"
    resources = [
        {"id": "rcp-id", "title": "RCPs", "url": rcp_url},
        {"id": "notice-id", "title": "Leaflets", "url": notice_url},
        {"id": "zip-id", "title": "Images", "url": "https://files.example.test/images.zip"},
        {"id": "old-manifest", "title": html_dataset.MANIFEST_TITLE_PREFIX + "old", "created_at": "2025"},
        {
            "id": "manifest-id",
            "title": html_dataset.MANIFEST_TITLE_PREFIX + manifest["snapshot_id"],
            "url": manifest_url,
            "created_at": "2026",
        },
        # A partial upload must not displace the completed manifest.
        {"id": "unfinished-id", "title": "infomedicament-html-documents/new", "created_at": "2027"},
    ]
    monkeypatch.setattr(
        html_dataset.requests,
        "get",
        lambda *args, **kwargs: SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"resources": resources}),
    )
    files = {
        manifest_url: json.dumps(manifest).encode(),
        rcp_url: (snapshot.parent / "rcps.csv.gz").read_bytes(),
        notice_url: (snapshot.parent / "leaflets.csv.gz").read_bytes(),
    }
    downloads = []

    def download(url, destination, **kwargs):
        downloads.append(url)
        destination.write_bytes(files[url])

    monkeypatch.setattr(html_dataset, "_download", download)
    return manifest, files, downloads


def test_import_pins_completed_snapshot_and_downloads_no_images(monkeypatch, published_downloads):
    manifest, files, downloads = published_downloads
    imported = []
    monkeypatch.setattr(
        html_dataset,
        "import_semantic_snapshot",
        lambda rows, config: imported.extend(rows) or {"rcp": 1, "notice": 2, "skipped_cis": 0},
    )
    result = html_dataset.import_snapshot("dataset-id")

    assert result["snapshot_id"] == manifest["snapshot_id"]
    assert result["rcp"] == 1
    assert [row["cis"] for row in imported] == ["61234567", "61234567", "62345678"]
    assert 'src="https://cdn.example.test/images/centralise/abc.png"' in imported[0]["rcp_html"]
    assert downloads == [
        "https://files.example.test/manifest.json",
        "https://files.example.test/rcps.csv.gz",
        "https://files.example.test/leaflets.csv.gz",
    ]


def test_import_rejects_tampering_before_database_writes(monkeypatch, published_downloads):
    manifest, files, downloads = published_downloads
    files["https://files.example.test/leaflets.csv.gz"] += b"tampered"
    monkeypatch.setattr(html_dataset, "import_semantic_snapshot", lambda *args: pytest.fail("must not write"))
    with pytest.raises(ValueError, match="checksum or size"):
        html_dataset.import_snapshot("dataset-id")


def test_import_dry_run_does_not_write(monkeypatch, published_downloads):
    monkeypatch.setattr(html_dataset, "import_semantic_snapshot", lambda *args: pytest.fail("must not write"))
    assert html_dataset.import_snapshot("dataset-id", dry_run=True)["rows"] == 2


@pytest.mark.parametrize(
    "content",
    [
        '<p onclick="alert(1)">Unsafe</p>',
        "<script>alert(1)</script>",
        '<img src="javascript:alert(1)"/>',
        '<img src="https://user:password@example.test/a.png"/>',
        '<img src="https://127.0.0.1/a.png"/>',
        "<style>body{display:none}</style>",
    ],
)
def test_snapshot_rejects_active_html_and_invalid_image_urls(content):
    with pytest.raises(ValueError):
        html_dataset._html_images(content)


def test_csv_rejects_duplicate_rows_and_missing_fields(snapshot):
    manifest = json.loads(snapshot.read_text())
    path = snapshot.parent / "rcps.csv.gz"
    rows = list(html_dataset._csv_rows(path, "rcp"))
    with gzip.open(path, "wt", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=html_dataset.DOCUMENT_COLUMNS["rcp"], extrasaction="ignore")
        writer.writeheader()
        writer.writerows([rows[0], rows[0]])
    with pytest.raises(ValueError, match="Duplicate CIS"):
        html_dataset._validate_csvs(snapshot.parent, manifest)
    with gzip.open(path, "wt", encoding="utf-8") as output:
        output.write(",".join(html_dataset.DOCUMENT_COLUMNS["rcp"]) + "\n61234567\n")
    with pytest.raises(ValueError, match="Malformed"):
        html_dataset._validate_csvs(snapshot.parent, manifest)


def test_empty_database_cannot_be_published(monkeypatch, tmp_path):
    monkeypatch.setattr(
        html_dataset, "get_config", lambda: SimpleNamespace(postgres=None, cdn_base_url="https://cdn.test")
    )
    monkeypatch.setattr(html_dataset, "iter_semantic_snapshot", lambda config: iter([]))
    with pytest.raises(ValueError, match="No stored"):
        html_dataset.build_snapshot(tmp_path)
    assert not list(tmp_path.glob("*/manifest.json"))


@pytest.fixture
def snapshot_database(monkeypatch):
    engine = create_engine("sqlite://")

    @event.listens_for(engine, "connect")
    def add_btrim(connection, _):
        connection.create_function("btrim", 1, lambda value: value.strip() if value is not None else None)

    @event.listens_for(engine, "before_cursor_execute", retval=True)
    def translate_postgres_cast(conn, cursor, statement, parameters, context, executemany):
        # The existing notice upsert uses PostgreSQL's ::integer syntax.
        return statement.replace("cis::integer", "CAST(cis AS INTEGER)"), parameters

    with engine.begin() as conn:
        for ddl in (
            "CREATE TABLE centralised_document_sources (cis INTEGER, document_type TEXT, ema_url TEXT, "
            "pdf_sha256 TEXT, s3_key TEXT, extracted_at TEXT, PRIMARY KEY (cis, document_type))",
            'CREATE TABLE rcp ("codeCIS" INTEGER PRIMARY KEY, content_html TEXT, "dateNotif" TEXT)',
            'CREATE TABLE notices ("codeCIS" INTEGER PRIMARY KEY, content_html TEXT, "dateNotif" TEXT)',
            "CREATE TABLE ansm_specialite "
            "(cis TEXT, denomination TEXT, procedure TEXT, code_ema TEXT, disponibilite TEXT)",
            "CREATE TABLE ansm_document (cis TEXT, type TEXT, url TEXT)",
            'CREATE TABLE specialites_metadata ("CIS" INTEGER PRIMARY KEY, title TEXT, description TEXT)',
        ):
            conn.execute(text(ddl))
        conn.execute(text("INSERT INTO ansm_specialite VALUES ('61234567', 'TEST', 'NATIONALE', '', 'DISPONIBLE')"))
        conn.execute(text("INSERT INTO rcp VALUES (61234567, '<p>Old RCP</p>', '2020-01-01')"))
        conn.execute(text("INSERT INTO notices VALUES (61234567, '<p>Old notice</p>', '2020-01-01')"))
        conn.execute(text("INSERT INTO ansm_document VALUES ('61234567', 'rcp', 'https://ansm.test/current.htm')"))
    monkeypatch.setattr(db, "get_postgres_engine", lambda config: engine)
    return engine


def test_database_export_and_import_preserve_metadata_and_absent_documents(snapshot_database):
    (row,) = db.iter_semantic_snapshot()
    assert row["rcp_html"] == "<p>Old RCP</p>"
    assert row["rcp_catalog_url"] == "https://ansm.test/current.htm"
    row.update(rcp_html="<p>Reviewed RCP</p>", notice_html="", notice_indication="", notice_date_notif="")
    unknown = {**row, "cis": "69999999"}
    counts = db.import_semantic_snapshot([row, unknown])
    assert counts == {"rcp": 1, "notice": 0, "skipped_cis": 1}
    with snapshot_database.connect() as conn:
        assert conn.execute(text("SELECT content_html FROM notices")).scalar_one() == "<p>Old notice</p>"
        assert conn.execute(text('SELECT "dateNotif" FROM rcp')).scalar_one() == "2020-01-01"
    row.update(
        rcp_html="",
        notice_html="<p>Reviewed notice</p>",
        notice_indication="Indication",
        notice_date_notif="2026-12-01",
    )
    db.import_semantic_snapshot([row])
    with snapshot_database.connect() as conn:
        assert conn.execute(text("SELECT description FROM specialites_metadata")).scalar_one() == "Indication"
        assert conn.execute(text('SELECT "dateNotif" FROM notices')).scalar_one() == "2026-12-01"


def test_snapshot_database_failure_rolls_back_every_document(monkeypatch, snapshot_database):
    (row,) = db.iter_semantic_snapshot()
    row.update(rcp_html="<p>New RCP</p>", notice_html="<p>New notice</p>", notice_indication="")
    upsert = db._upsert_semantic_document

    def fail_notice(conn, table, record):
        if table == "notices":
            raise RuntimeError("database failure")
        upsert(conn, table, record)

    monkeypatch.setattr(db, "_upsert_semantic_document", fail_notice)
    with pytest.raises(RuntimeError, match="database failure"):
        db.import_semantic_snapshot([row])
    with snapshot_database.connect() as conn:
        assert conn.execute(text("SELECT content_html FROM rcp")).scalar_one() == "<p>Old RCP</p>"


@pytest.mark.parametrize("operation", ["publish", "import"])
@pytest.mark.parametrize("dry_run", [False, True])
def test_cli_routes_standalone_commands(monkeypatch, tmp_path, operation, dry_run):
    calls = []
    monkeypatch.setattr(cli, "get_config", lambda: SimpleNamespace(log_level="INFO"))
    monkeypatch.setattr(html_dataset, "publish_database", lambda *args, **kwargs: calls.append((args, kwargs)))
    monkeypatch.setattr(html_dataset, "import_snapshot", lambda *args, **kwargs: calls.append((args, kwargs)))
    monkeypatch.setattr(
        html_dataset,
        "load_dataset_id",
        lambda: (
            pytest.fail("dry-run publish must not need a dataset")
            if operation == "publish" and dry_run
            else "configured-dataset-id"
        ),
    )
    argv = ["infomedicament-dataeng", "html-dataset", operation]
    if dry_run:
        argv.append("--dry-run")
    if operation == "publish":
        argv.extend(["--output-dir", str(tmp_path), "--label", "Reviewed", "--allow-missing-images"])
    else:
        argv.extend(["--snapshot-id", "release-id"])
    monkeypatch.setattr(sys, "argv", argv)
    cli.main()
    if operation == "publish":
        expected_id = None if dry_run else "configured-dataset-id"
        assert calls == [
            ((expected_id, tmp_path), {"dry_run": dry_run, "label": "Reviewed", "allow_missing_images": True})
        ]
    else:
        assert calls == [(("configured-dataset-id",), {"snapshot_id": "release-id", "dry_run": dry_run})]


def test_loads_stable_dataset_id_from_yaml(tmp_path):
    config_path = tmp_path / "html.yml"
    config_path.write_text('datagouv_dataset_id: "abcdef0123456789abcdef01"\n')
    assert html_dataset.load_dataset_id(config_path) == "abcdef0123456789abcdef01"
    assert html_dataset.DATASET_CONFIG_PATH.name == "html.yml"
    assert html_dataset.DATASET_CONFIG_PATH.parent.name == "data_sources"


@pytest.mark.parametrize("config", ["", "datagouv_dataset_id: null", "datagouv_dataset_id: 123", "other: value"])
def test_missing_dataset_configuration_explains_where_to_set_id(tmp_path, config):
    config_path = tmp_path / "html.yml"
    config_path.write_text(config)
    with pytest.raises(ValueError, match="Set datagouv_dataset_id in .*html.yml"):
        html_dataset.load_dataset_id(config_path)


def test_invalid_configured_dataset_id_is_rejected(tmp_path):
    config_path = tmp_path / "html.yml"
    config_path.write_text('datagouv_dataset_id: "../../another-endpoint"\n')
    with pytest.raises(ValueError, match="Invalid data.gouv dataset ID"):
        html_dataset.load_dataset_id(config_path)


@pytest.mark.parametrize("suffix, file_format", [("csv", "csv"), ("csv.gz", "csv.gz")])
def test_upload_streams_multipart_and_authenticates_only_api_requests(monkeypatch, tmp_path, suffix, file_format):
    path = tmp_path / f"documents.{suffix}"
    path.write_bytes(b'cis,rcp_html\n61234567,"<p>Text</p>"\n')
    calls = []

    def post(url, **kwargs):
        body = kwargs.pop("data").read()
        calls.append((url, kwargs, body))
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"id": "resource-id"})

    def put(url, **kwargs):
        calls.append((url, kwargs, None))
        return SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {"id": "resource-id", "url": "https://files.test/documents.csv"},
        )

    monkeypatch.setattr(html_dataset.requests, "post", post)
    monkeypatch.setattr(html_dataset.requests, "put", put)
    resource = html_dataset._upload("dataset-id", path, f"release.{suffix}", title="Reviewed HTML", api_key="test-key")
    assert resource["id"] == "resource-id"
    assert calls[0][0] == html_dataset.API_URL + "/datasets/dataset-id/upload/"
    assert calls[0][1]["headers"]["X-API-KEY"] == "test-key"
    assert calls[0][1]["allow_redirects"] is False
    assert f'filename="release.{suffix}"'.encode() in calls[0][2]
    assert path.read_bytes() in calls[0][2]
    assert calls[1][1]["json"] == {"title": "Reviewed HTML", "format": file_format}


class DownloadResponse:
    def __init__(self, chunks=(), location=None):
        self.chunks = chunks
        self.is_redirect = location is not None
        self.headers = {"Location": location} if location else {}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def raise_for_status(self):
        pass

    def iter_content(self, size):
        yield from self.chunks


def test_download_checks_redirects_sizes_and_sends_no_api_key(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setenv("DATAGOUV_API_KEY", "do-not-forward")
    monkeypatch.setattr(
        html_dataset.socket,
        "getaddrinfo",
        lambda *args, **kwargs: [(None, None, None, None, ("93.184.216.34", 443))],
    )
    responses = iter([DownloadResponse(location="https://files.test/final.csv"), DownloadResponse([b"abc", b"def"])])

    def get(url, **kwargs):
        calls.append((url, kwargs))
        return next(responses)

    monkeypatch.setattr(html_dataset.requests, "get", get)
    path = tmp_path / "download"
    html_dataset._download("https://files.test/latest", path, max_bytes=6)
    assert path.read_bytes() == b"abcdef"
    assert all("headers" not in kwargs for url, kwargs in calls)
    monkeypatch.setattr(html_dataset.requests, "get", lambda *a, **k: DownloadResponse([b"too large"]))
    with pytest.raises(ValueError, match="exceeds"):
        html_dataset._download("https://files.test/file", path, max_bytes=1)
    monkeypatch.setattr(
        html_dataset.requests, "get", lambda *a, **k: DownloadResponse(location="https://127.0.0.1/secret")
    )
    with pytest.raises(ValueError, match="Local resource"):
        html_dataset._download("https://files.test/file", path, max_bytes=1)
    with pytest.raises(ValueError, match="must not redirect"):
        html_dataset._download("https://files.test/file", path, max_bytes=1, redirects=False)


def test_download_rejects_private_dns_before_request(monkeypatch, tmp_path):
    monkeypatch.setattr(
        html_dataset.socket,
        "getaddrinfo",
        lambda *args, **kwargs: [(None, None, None, None, ("10.0.0.1", 443))],
    )
    monkeypatch.setattr(html_dataset.requests, "get", lambda *a, **k: pytest.fail("must not request"))
    with pytest.raises(ValueError, match="public addresses"):
        html_dataset._download("https://files.test/file", tmp_path / "file", max_bytes=1)


def test_import_rejects_missing_image_resource_without_downloading_zip(monkeypatch, published_downloads):
    manifest, files, downloads = published_downloads
    manifest["files"]["images"]["resource_id"] = "missing"
    files["https://files.example.test/manifest.json"] = json.dumps(manifest).encode()
    monkeypatch.setattr(html_dataset, "import_semantic_snapshot", lambda *args: pytest.fail("must not write"))
    with pytest.raises(ValueError, match="images descriptor or resource"):
        html_dataset.import_snapshot("dataset-id")
    assert downloads == ["https://files.example.test/manifest.json"]


def test_export_rejects_fields_that_import_cannot_read(monkeypatch, tmp_path, stored_rows):
    monkeypatch.setattr(
        html_dataset, "get_config", lambda: SimpleNamespace(postgres=None, cdn_base_url="https://cdn.test")
    )
    monkeypatch.setattr(html_dataset, "iter_semantic_snapshot", lambda config: iter(stored_rows))
    monkeypatch.setattr(html_dataset, "MAX_FIELD_CHARS", 100)
    with pytest.raises(ValueError, match="character limit"):
        html_dataset.build_snapshot(tmp_path)
    assert not list(tmp_path.glob("*/manifest.json"))


def test_dry_run_builds_without_upload_or_credentials(monkeypatch, tmp_path):
    calls = []
    monkeypatch.delenv("DATAGOUV_API_KEY", raising=False)
    monkeypatch.setattr(
        html_dataset, "build_snapshot", lambda output, **kwargs: calls.append(output) or output / "manifest.json"
    )
    monkeypatch.setattr(html_dataset, "publish_snapshot", lambda *a: pytest.fail("must not upload"))
    assert html_dataset.publish_database(None, tmp_path, dry_run=True) == tmp_path / "manifest.json"
    assert calls == [tmp_path]


@pytest.mark.parametrize(
    "content", ['<body onload="alert(1)"><p>Text</p></body>', '<html onclick="alert(1)"><p>Text</p></html>']
)
def test_html_document_wrappers_cannot_hide_active_attributes(content):
    with pytest.raises(ValueError, match="document wrappers"):
        html_dataset._html_images(content)


def test_csv_download_limit_applies_to_compressed_size(
    monkeypatch, tmp_path, snapshot, published_downloads, stored_rows
):
    monkeypatch.setattr(html_dataset, "MAX_CSV_BYTES", 10_000)
    monkeypatch.setattr(html_dataset, "iter_semantic_snapshot", lambda config: iter(stored_rows))
    with monkeypatch.context() as build_patch:
        build_patch.setattr(
            html_dataset, "_download", lambda url, destination, **kwargs: destination.write_bytes(b"png")
        )
        rebuilt = html_dataset.build_snapshot(tmp_path / "small-limit")
    manifest = json.loads(rebuilt.read_text())
    assert manifest["files"]["rcp"]["uncompressed_size"] > html_dataset.MAX_CSV_BYTES
    assert manifest["files"]["rcp"]["size"] < html_dataset.MAX_CSV_BYTES
    assert html_dataset.import_snapshot("dataset-id", dry_run=True)["rcp"] == 1


def test_import_bounds_gzip_expansion_before_parsing(monkeypatch, published_downloads):
    manifest, files, downloads = published_downloads
    manifest["files"]["rcp"]["uncompressed_size"] = 1
    files["https://files.example.test/manifest.json"] = json.dumps(manifest).encode()
    monkeypatch.setattr(html_dataset, "import_semantic_snapshot", lambda *a: pytest.fail("must not write"))
    with pytest.raises(ValueError, match="declared uncompressed size"):
        html_dataset.import_snapshot("dataset-id")


def test_import_rejects_truncated_gzip_even_when_download_checksum_matches(monkeypatch, published_downloads):
    import hashlib

    manifest, files, downloads = published_downloads
    url = "https://files.example.test/leaflets.csv.gz"
    files[url] = files[url][:-8]
    descriptor = manifest["files"]["notice"]
    descriptor["size"] = len(files[url])
    descriptor["sha256"] = hashlib.sha256(files[url]).hexdigest()
    files["https://files.example.test/manifest.json"] = json.dumps(manifest).encode()
    monkeypatch.setattr(html_dataset, "import_semantic_snapshot", lambda *a: pytest.fail("must not write"))
    with pytest.raises(EOFError):
        html_dataset.import_snapshot("dataset-id")


def test_unknown_cis_is_counted_once_across_both_files(snapshot_database):
    (row,) = db.iter_semantic_snapshot()
    row["notice_indication"] = ""
    unknown_rcp = {**row, "cis": "69999999", "notice_html": ""}
    unknown_notice = {**row, "cis": "69999999", "rcp_html": ""}
    assert db.import_semantic_snapshot([unknown_rcp, unknown_notice, row])["skipped_cis"] == 1


def test_csv_reader_bounds_physical_line_before_parsing(monkeypatch, tmp_path):
    import io

    monkeypatch.setattr(html_dataset, "MAX_CSV_LINE_CHARS", 100)
    source = io.StringIO("x" * 101)
    with pytest.raises(ValueError, match="line exceeds"):
        list(html_dataset._bounded_csv_lines(source))


def test_export_rejects_rows_exceeding_reader_line_limit(monkeypatch, tmp_path, snapshot, stored_rows):
    monkeypatch.setattr(html_dataset, "MAX_CSV_LINE_CHARS", 10_000)
    monkeypatch.setattr(html_dataset, "iter_semantic_snapshot", lambda config: iter(stored_rows))
    with pytest.raises(ValueError, match="row exceeds"):
        html_dataset.build_snapshot(tmp_path / "line-limit")


def test_manifest_cannot_reuse_csv_resource_as_image_zip(monkeypatch, published_downloads):
    manifest, files, downloads = published_downloads
    manifest["files"]["images"]["resource_id"] = manifest["files"]["rcp"]["resource_id"]
    files["https://files.example.test/manifest.json"] = json.dumps(manifest).encode()
    monkeypatch.setattr(html_dataset, "import_semantic_snapshot", lambda *a: pytest.fail("must not write"))
    with pytest.raises(ValueError, match="distinct resources"):
        html_dataset.import_snapshot("dataset-id")


@pytest.mark.parametrize("allow_missing", [False, True])
def test_unavailable_images_are_reported_without_discarding_documents(
    monkeypatch, tmp_path, snapshot, stored_rows, allow_missing
):
    import requests

    attempted = []

    def forbidden(url, destination, **kwargs):
        attempted.append(url)
        response = requests.Response()
        response.status_code = 403
        raise requests.HTTPError("403 Forbidden", response=response)

    monkeypatch.setattr(html_dataset, "_download", forbidden)
    output = tmp_path / "unavailable"
    if allow_missing:
        manifest_path = html_dataset.build_snapshot(output, allow_missing_images=True)
        manifest = json.loads(manifest_path.read_text())
        assert manifest["images_complete"] is False
        assert manifest["counts"]["unavailable_image_urls"] == 2
        assert manifest["counts"]["images"] == 0
        assert (
            list(html_dataset._csv_rows(manifest_path.parent / "rcps.csv.gz", "rcp"))[0]["rcp_html"]
            == stored_rows[0]["rcp_html"]
        )
        with zipfile.ZipFile(manifest_path.parent / "images.zip") as archive:
            assert len(json.loads(archive.read("unavailable-images.json"))["images"]) == 2
    else:
        with pytest.raises(ValueError, match="2 image downloads failed"):
            html_dataset.build_snapshot(output)
        assert not list(output.glob("*/manifest.json"))
    (report_path,) = output.glob("*/unavailable-images.json")
    report = json.loads(report_path.read_text())
    assert len(attempted) == 2
    assert len(report["images"]) == 2
    assert all(image["cis"] == ["61234567"] and image["http_status"] == 403 for image in report["images"])


def test_partial_image_archive_keeps_successful_downloads(monkeypatch, tmp_path, snapshot, stored_rows):
    import requests

    def download(url, destination, **kwargs):
        if "ansm.example.test" in url:
            raise requests.ConnectionError("source unavailable through private-proxy.local")
        destination.write_bytes(b"valid image")

    stored_rows[1]["notice_html"] += '<img src="https://ansm.example.test/images/a.png"/>'
    monkeypatch.setattr(html_dataset, "_download", download)
    manifest_path = html_dataset.build_snapshot(tmp_path / "partial", allow_missing_images=True)
    manifest = json.loads(manifest_path.read_text())
    assert manifest["counts"]["images"] == 1
    assert manifest["counts"]["image_urls"] == 2
    assert manifest["counts"]["unavailable_image_urls"] == 1
    with zipfile.ZipFile(manifest_path.parent / "images.zip") as archive:
        index = json.loads(archive.read("index.json"))
        assert len(index) == 1
        assert archive.read(index[0]["path"]) == b"valid image"
        report = json.loads(archive.read("unavailable-images.json"))
        assert report["images"][0]["http_status"] is None
        assert report["images"][0]["cis"] == ["61234567", "62345678"]
        assert report["images"][0]["error"] == "ConnectionError"
        assert "private-proxy" not in archive.read("unavailable-images.json").decode()


def test_allow_missing_images_does_not_allow_untrusted_origins(monkeypatch, tmp_path, snapshot, stored_rows):
    stored_rows[0]["rcp_html"] = '<img src="https://untrusted.example.test/private.png"/>'
    monkeypatch.setattr(html_dataset, "iter_semantic_snapshot", lambda config: iter(stored_rows))
    with pytest.raises(ValueError, match="neither the configured CDN"):
        html_dataset.build_snapshot(tmp_path / "untrusted", allow_missing_images=True)


PDF_SOURCE = {
    "ema_url": "https://www.ema.europa.eu/en/documents/product-information/test_fr.pdf",
    "pdf_sha256": "a" * 64,
    "s3_key": "imports/ema_pdf/versions/" + "a" * 64 + ".pdf",
    "extracted_at": "2026-12-08T10:00:00+00:00",
}


def test_pdf_provenance_round_trip_and_document_independence(snapshot_database):
    record = {"cis": "61234567", "content_html": "<p>New RCP</p>", "pdf_source": PDF_SOURCE}
    db.import_semantic_documents([record], "rcp")
    (row,) = db.iter_semantic_snapshot()
    assert row["rcp_source_url"] == PDF_SOURCE["ema_url"]
    assert row["rcp_pdf_sha256"] == PDF_SOURCE["pdf_sha256"]
    assert row["notice_source_url"] is None
    # Exported CSV values are strings and absent fields are blank.
    portable = {field: str(row.get(field) or "") for field in html_dataset.COLUMNS}
    portable["notice_indication"] = ""
    html_dataset._validate_row(portable)
    with snapshot_database.begin() as conn:
        conn.execute(text("DELETE FROM centralised_document_sources"))
    db.import_semantic_snapshot([portable])
    with snapshot_database.connect() as conn:
        source = conn.execute(text("SELECT * FROM centralised_document_sources")).mappings().one()
        assert source["document_type"] == "rcp"
        assert source["s3_key"] == PDF_SOURCE["s3_key"]
    # Replacing a notice without provenance must not delete the RCP association.
    db.import_semantic_documents([{"cis": "61234567", "content_html": "<p>local notice</p>"}], "notices")
    # Replacing that RCP without provenance must remove its old association.
    db.import_semantic_documents([{"cis": "61234567", "content_html": "<p>local RCP</p>"}], "rcp")
    with snapshot_database.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM centralised_document_sources")).scalar_one() == 0


def test_provenance_failure_rolls_back_html(snapshot_database):
    # Exercise the actual transactional writer: a constraint failure after HTML is written.
    with snapshot_database.begin() as conn:
        conn.execute(
            text(
                "CREATE TRIGGER reject_source BEFORE INSERT ON centralised_document_sources "
                "BEGIN SELECT RAISE(ABORT, 'source unavailable'); END"
            )
        )
    imported, errors = db.import_semantic_documents(
        [
            {"cis": "61234567", "content_html": "<p>New RCP</p>", "pdf_source": PDF_SOURCE},
        ],
        "rcp",
    )
    assert (imported, errors) == (0, 1)
    with snapshot_database.connect() as conn:
        assert conn.execute(text("SELECT content_html FROM rcp")).scalar_one() == "<p>Old RCP</p>"


def test_export_preserves_parse_time_pdf_provenance(monkeypatch, tmp_path, snapshot, stored_rows):
    row = stored_rows[0]
    for key, value in PDF_SOURCE.items():
        suffix = "source_url" if key == "ema_url" else key
        row[f"rcp_{suffix}"] = value
    path = html_dataset.build_snapshot(tmp_path / "with-provenance")
    (exported,) = html_dataset._csv_rows(path.parent / "rcps.csv.gz", "rcp")
    assert exported["rcp_source_url"] == PDF_SOURCE["ema_url"]
    assert exported["rcp_pdf_sha256"] == PDF_SOURCE["pdf_sha256"]
    assert exported["rcp_extracted_at"] == PDF_SOURCE["extracted_at"]
    assert exported["rcp_s3_key"] == PDF_SOURCE["s3_key"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("rcp_pdf_sha256", "invalid"),
        ("rcp_s3_key", "imports/ema_pdf/current.pdf"),
        ("rcp_source_url", "https://other.example/test.pdf"),
        ("rcp_extracted_at", "2026-12-08T10:00:00"),
        ("rcp_extracted_at", ""),
    ],
)
def test_snapshot_rejects_mismatched_or_incomplete_provenance(stored_rows, field, value):
    row = {field: str(stored_rows[0].get(field) or "") for field in html_dataset.COLUMNS}
    for key, item in PDF_SOURCE.items():
        suffix = "source_url" if key == "ema_url" else key
        row[f"rcp_{suffix}"] = item
    row[field] = value
    with pytest.raises(ValueError):
        html_dataset._validate_row(row)
