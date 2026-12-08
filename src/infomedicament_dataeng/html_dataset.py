"""Publish reviewed database HTML and import immutable data.gouv snapshots."""

import csv
import gzip
import hashlib
import ipaddress
import json
import logging
import os
import re
import shutil
import socket
import tempfile
import zipfile
from collections.abc import Iterator
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse
from uuid import uuid4

import requests
import yaml
from bs4 import BeautifulSoup

from . import __version__
from .config import get_config
from .db import import_semantic_snapshot, iter_semantic_snapshot
from .parsing.semantic_parser import ALLOWED_TAGS

logger = logging.getLogger(__name__)
API_URL = "https://www.data.gouv.fr/api/1"
DATASET_CONFIG_PATH = Path(__file__).resolve().parents[2] / "data_sources" / "html.yml"
MANIFEST_TITLE_PREFIX = "infomedicament-html-manifest/"
SCHEMA_VERSION = 3
MAX_IMAGE_BYTES = 32 * 1024 * 1024
MAX_CSV_BYTES = 2 * 1024 * 1024 * 1024
MAX_UNCOMPRESSED_CSV_BYTES = 16 * 1024 * 1024 * 1024
MAX_FIELD_CHARS = 32 * 1024 * 1024
MAX_CSV_LINE_CHARS = 64 * 1024 * 1024
COLUMNS = (
    "cis",
    "denomination",
    "procedure",
    "code_ema",
    "rcp_html",
    "notice_html",
    "rcp_date_notif",
    "notice_date_notif",
    "notice_indication",
    "rcp_source_url",
    "notice_source_url",
    "rcp_pdf_sha256",
    "rcp_s3_key",
    "rcp_extracted_at",
    "notice_pdf_sha256",
    "notice_s3_key",
    "notice_extracted_at",
    "rcp_catalog_url",
    "notice_catalog_url",
)
DOCUMENT_FILES = {"rcp": "rcps.csv.gz", "notice": "leaflets.csv.gz"}
DOCUMENT_COLUMNS = {
    kind: tuple(field for field in COLUMNS if not field.startswith(("rcp_", "notice_")) or field.startswith(f"{kind}_"))
    for kind in DOCUMENT_FILES
}
SAFE_ATTRIBUTES = {
    "id",
    "class",
    "data-block-id",
    "data-document-role",
    "data-document-date",
    "data-definition",
    "src",
    "alt",
    "title",
    "width",
    "height",
    "rowspan",
    "colspan",
    "scope",
}


def _https_url(url: str) -> str:
    """Reject credentials, local literal addresses and non-HTTPS downloads."""
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("Resource URLs must use HTTPS without credentials")
    if parsed.hostname == "localhost" or parsed.hostname.endswith(".localhost"):
        raise ValueError("Local resource URLs are not supported")
    try:
        address = ipaddress.ip_address(parsed.hostname)
    except ValueError:
        pass
    else:
        if not address.is_global:
            raise ValueError("Local resource URLs are not supported")
    return url


def _download(url: str, destination: Path, *, max_bytes: int, redirects: bool = True) -> None:
    """Stream downloads without forwarding API credentials to file hosting."""
    # Follow redirects ourselves so every redirect receives the same URL validation.
    for _ in range(6):
        parsed = urlparse(_https_url(url))
        addresses = socket.getaddrinfo(parsed.hostname, parsed.port or 443, type=socket.SOCK_STREAM)
        if not addresses or any(not ipaddress.ip_address(address[4][0]).is_global for address in addresses):
            raise ValueError("Resource download host must resolve to public addresses")
        with requests.get(_https_url(url), stream=True, timeout=(15, 120), allow_redirects=False) as response:
            if response.is_redirect:
                if not redirects:
                    raise ValueError("Image downloads must not redirect to another location")
                url = urljoin(url, response.headers["Location"])
                continue
            response.raise_for_status()
            size = 0
            with destination.open("wb") as output:
                for chunk in response.iter_content(1024 * 1024):
                    size += len(chunk)
                    if size > max_bytes:
                        raise ValueError(f"Download exceeds the {max_bytes}-byte limit")
                    output.write(chunk)
            return
    raise ValueError("Too many download redirects")


def _sha256(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def _write_json(path: Path, content: dict) -> None:
    path.write_text(json.dumps(content, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _html_images(content: str) -> set[str]:
    """Validate already-semantic HTML without reparsing or changing its block IDs."""
    soup = BeautifulSoup(content, "lxml")
    if any(tag is not None and tag.attrs for tag in (soup.html, soup.head, soup.body)):
        raise ValueError("Snapshot HTML must not contain attributes on document wrappers")
    root = soup.body or soup
    images = set()
    for tag in root.find_all(True):
        if tag.name not in ALLOWED_TAGS or set(tag.attrs) - SAFE_ATTRIBUTES:
            raise ValueError(f"Unsupported element or attributes in snapshot HTML: {tag.name}")
        if tag.name == "img":
            images.add(_https_url(tag.get("src", "")))
    # lxml can move active content into <head>, outside the semantic fragment.
    if soup.head and soup.head.find(True):
        raise ValueError("Snapshot HTML must be a semantic fragment without head elements")
    return images


def _validate_row(row: dict) -> set[str]:
    if set(row) != set(COLUMNS) or any(value is None for value in row.values()):
        raise ValueError("Malformed snapshot CSV row")
    if any(len(value) > MAX_FIELD_CHARS for value in row.values()):
        raise ValueError("Snapshot CSV field exceeds the supported character limit")
    if any("\x00" in value for value in row.values()):
        raise ValueError("Snapshot CSV must not contain NUL characters")
    # A serialized row bounds each physical line, including CSV quote escaping.
    for columns in DOCUMENT_COLUMNS.values():
        if sum(len(row[field]) + row[field].count('"') + 3 for field in columns) + 2 > MAX_CSV_LINE_CHARS:
            raise ValueError("Snapshot CSV row exceeds the supported line length")
    if not re.fullmatch(r"[0-9]{8}", row["cis"]):
        raise ValueError(f"Invalid CIS code: {row['cis']!r}")
    images = set()
    for kind in ("rcp", "notice"):
        if row[f"{kind}_date_notif"]:
            date.fromisoformat(row[f"{kind}_date_notif"])
        for field in (f"{kind}_source_url", f"{kind}_catalog_url"):
            if row[field]:
                _https_url(row[field])
        provenance = [row[f"{kind}_{suffix}"] for suffix in ("source_url", "pdf_sha256", "s3_key", "extracted_at")]
        if any(provenance):
            if not all(provenance) or not row[f"{kind}_html"].strip():
                raise ValueError("Incomplete PDF provenance")
            url, digest, key, extracted_at = provenance
            if urlparse(url).hostname != "www.ema.europa.eu":
                raise ValueError("PDF source must be an EMA URL")
            if not re.fullmatch(r"[0-9a-f]{64}", digest) or key != f"imports/ema_pdf/versions/{digest}.pdf":
                raise ValueError("Invalid PDF version")
            timestamp = datetime.fromisoformat(extracted_at)
            if timestamp.tzinfo is None:
                raise ValueError("PDF extraction timestamp must include a timezone")
        images.update(_html_images(row[f"{kind}_html"]))
    if not row["rcp_html"].strip() and not row["notice_html"].strip():
        raise ValueError("Snapshot row contains no documents")
    return images


def _bounded_csv_lines(source) -> Iterator[str]:
    # csv's field limit is checked after reading a line; bound the read itself too.
    while line := source.readline(MAX_CSV_LINE_CHARS + 1):
        if len(line) > MAX_CSV_LINE_CHARS:
            raise ValueError("Snapshot CSV line exceeds the supported length")
        yield line


def _csv_rows(path: Path, kind: str | None = None) -> Iterator[dict]:
    previous_limit = csv.field_size_limit(MAX_FIELD_CHARS)
    try:
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rt", encoding="utf-8", newline="") as source:
            reader = csv.DictReader(_bounded_csv_lines(source), strict=True)
            columns = DOCUMENT_COLUMNS[kind] if kind else COLUMNS
            if reader.fieldnames != list(columns):
                raise ValueError("Unsupported snapshot CSV columns")
            for row in reader:
                if set(row) != set(columns) or any(value is None for value in row.values()):
                    raise ValueError("Malformed snapshot CSV row")
                yield {**dict.fromkeys(COLUMNS, ""), **row}
    finally:
        csv.field_size_limit(previous_limit)


def _date_text(value) -> str:
    if isinstance(value, datetime):
        value = value.date()
    return value.isoformat() if isinstance(value, date) else str(value or "")


def build_snapshot(output_dir: Path, *, label: str | None = None, allow_missing_images: bool = False) -> Path:
    """Export existing database records and their referenced images; never run a parser."""
    config = get_config()
    snapshot_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:12]
    directory = output_dir / snapshot_id
    directory.mkdir(parents=True, exist_ok=False)
    images = set()
    image_owners = {}
    allowed_origins = {urlparse(config.cdn_base_url).netloc}
    counts = {"rows": 0, "rcp": 0, "notice": 0}
    logger.info("Starting separate RCP and leaflet CSV exports to %s", directory)
    with (
        (directory / "rcps.csv").open("w", encoding="utf-8", newline="") as rcp_output,
        (directory / "leaflets.csv").open("w", encoding="utf-8", newline="") as notice_output,
    ):
        writers = {
            kind: csv.DictWriter(output, fieldnames=DOCUMENT_COLUMNS[kind], extrasaction="ignore")
            for kind, output in (("rcp", rcp_output), ("notice", notice_output))
        }
        for writer in writers.values():
            writer.writeheader()
        for stored in iter_semantic_snapshot(config.postgres):
            row = {field: str(stored.get(field) or "") for field in COLUMNS}
            for kind in ("rcp", "notice"):
                row[f"{kind}_date_notif"] = _date_text(stored.get(f"{kind}_date_notif"))
                if row[f"{kind}_catalog_url"]:
                    allowed_origins.add(urlparse(row[f"{kind}_catalog_url"]).netloc)
                counts[kind] += bool(row[f"{kind}_html"].strip())
            row_images = _validate_row(row)
            images.update(row_images)
            for url in row_images:
                image_owners.setdefault(url, set()).add(row["cis"])
            for kind, writer in writers.items():
                if row[f"{kind}_html"].strip():
                    writer.writerow(row)
            counts["rows"] += 1
    if not counts["rows"]:
        raise ValueError("No stored RCP or leaflet HTML to publish")
    files = {}
    for kind, filename in DOCUMENT_FILES.items():
        source_path = directory / filename.removesuffix(".gz")
        compressed_path = directory / filename
        if source_path.stat().st_size > MAX_UNCOMPRESSED_CSV_BYTES:
            raise ValueError("Uncompressed snapshot CSV exceeds the supported size")
        logger.info("Starting gzip compression of %s (%d bytes)", source_path.name, source_path.stat().st_size)
        with source_path.open("rb") as source, gzip.open(compressed_path, "wb", compresslevel=1) as output:
            shutil.copyfileobj(source, output)
        if compressed_path.stat().st_size > MAX_CSV_BYTES:
            raise ValueError("Compressed snapshot CSV exceeds the supported download size")
        files[kind] = {"filename": filename, "uncompressed_size": source_path.stat().st_size}
        logger.info("Compressed %s to %d bytes", filename, compressed_path.stat().st_size)
    image_index = []
    unavailable_images = []
    archived = set()
    logger.info("Starting image downloads and ZIP packaging: %d image URLs", len(images))
    with zipfile.ZipFile(directory / "images.zip", "w", compression=zipfile.ZIP_DEFLATED) as archive:
        with tempfile.TemporaryDirectory(dir=directory) as scratch:
            downloaded = Path(scratch) / "image"
            for url in sorted(images):
                if urlparse(url).netloc not in allowed_origins:
                    raise ValueError(f"Image origin is neither the configured CDN nor a catalog source: {url}")
                try:
                    _download(url, downloaded, max_bytes=MAX_IMAGE_BYTES, redirects=False)
                    if downloaded.stat().st_size == 0:
                        raise requests.RequestException("Empty image response")
                except (requests.RequestException, socket.gaierror) as error:
                    response = getattr(error, "response", None)
                    unavailable_images.append(
                        {
                            "url": url,
                            "cis": sorted(image_owners[url]),
                            "http_status": response.status_code if response is not None else None,
                            "error": type(error).__name__,
                        }
                    )
                    logger.warning(
                        "Image download failed for CIS %s: %s (%s)", ", ".join(sorted(image_owners[url])), url, error
                    )
                    continue
                digest = _sha256(downloaded)
                # Preserve a familiar extension; the digest names the actual downloaded bytes.
                extension = Path(urlparse(url).path).suffix.lower()
                if extension not in {".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".bmp", ".tif", ".tiff"}:
                    extension = ".bin"
                member = f"images/{digest}{extension}"
                if member not in archived:
                    archive.write(downloaded, member)
                    archived.add(member)
                image_index.append({"url": url, "path": member, "sha256": digest})
        archive.writestr("index.json", json.dumps(image_index, ensure_ascii=False, indent=2))
        if unavailable_images:
            report = {"snapshot_id": snapshot_id, "images": unavailable_images}
            report_path = directory / "unavailable-images.json"
            _write_json(report_path, report)
            archive.writestr("unavailable-images.json", json.dumps(report, ensure_ascii=False, indent=2))
            logger.warning("%d image downloads failed; full report: %s", len(unavailable_images), report_path)
        archive.writestr(
            "README.txt",
            "rcps.csv.gz and leaflets.csv.gz keep absolute image URLs. index.json maps URLs to bundled images.\n"
            "To host the images yourself, replace each matching img src with your own URL or relative path.\n",
        )
    counts["images"] = len(archived)
    counts["image_urls"] = len(images)
    counts["unavailable_image_urls"] = len(unavailable_images)
    if unavailable_images and not allow_missing_images:
        raise ValueError(
            f"{len(unavailable_images)} image downloads failed. See {directory / 'unavailable-images.json'}. "
            "No release was published. Use --allow-missing-images to explicitly publish the available images."
        )
    logger.info("Starting snapshot checksums and manifest generation")
    files["images"] = {"filename": "images.zip"}
    for descriptor in files.values():
        path = directory / descriptor["filename"]
        descriptor.update(sha256=_sha256(path), size=path.stat().st_size)
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "snapshot_id": snapshot_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "exporter_version": __version__,
        "label": label,
        "parser_version": None,
        "images_complete": not unavailable_images,
        "provenance": (
            "Reviewed database export. PDF provenance is included when recorded at extraction time. "
            "*_catalog_url describes the catalog at export time, not necessarily the source of stored HTML. "
            "Dates are stored notification dates, not export dates. Missing HTML means absent, not deletion. "
            "Coverage counts describe stored documents, not completeness against upstream sources."
        ),
        "counts": counts,
        "files": files,
    }
    manifest_path = directory / "manifest.json"
    _write_json(manifest_path, manifest)
    logger.info("Built HTML snapshot %s at %s: %s", snapshot_id, directory, counts)
    return manifest_path


def _dataset_path(dataset_id: str) -> str:
    if not re.fullmatch(r"[a-zA-Z0-9-]+", dataset_id):
        raise ValueError("Invalid data.gouv dataset ID")
    return f"{API_URL}/datasets/{dataset_id}/"


def load_dataset_id(config_path: Path = DATASET_CONFIG_PATH) -> str:
    """Read the stable dataset identity from version-controlled source configuration."""
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    dataset_id = config.get("datagouv_dataset_id") if isinstance(config, dict) else None
    if not isinstance(dataset_id, str) or not dataset_id.strip():
        raise ValueError(f"Set datagouv_dataset_id in {config_path} to the created dataset's id")
    dataset_id = dataset_id.strip()
    _dataset_path(dataset_id)
    return dataset_id


def _upload(dataset_id: str, path: Path, filename: str, *, title: str, api_key: str) -> dict:
    """Use a disk-backed multipart body; requests' files= buffers whole files."""
    boundary = uuid4().hex
    with tempfile.TemporaryFile() as body, path.open("rb") as source:
        body.write(
            (
                f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{filename}"\r\n'
                "Content-Type: application/octet-stream\r\n\r\n"
            ).encode()
        )
        shutil.copyfileobj(source, body)
        body.write(f"\r\n--{boundary}--\r\n".encode())
        body.seek(0)
        response = requests.post(
            _dataset_path(dataset_id) + "upload/",
            data=body,
            headers={"X-API-KEY": api_key, "Content-Type": f"multipart/form-data; boundary={boundary}"},
            timeout=(15, 1800),
            allow_redirects=False,
        )
    response.raise_for_status()
    resource = response.json()
    resource_id = resource["id"]
    if not re.fullmatch(r"[a-zA-Z0-9-]+", resource_id):
        raise ValueError("Invalid resource ID returned by data.gouv")
    response = requests.put(
        _dataset_path(dataset_id) + f"resources/{resource_id}/",
        json={"title": title, "format": "csv.gz" if path.name.endswith(".csv.gz") else path.suffix.lstrip(".")},
        headers={"X-API-KEY": api_key},
        timeout=(15, 120),
        allow_redirects=False,
    )
    response.raise_for_status()
    return response.json()


def publish_snapshot(dataset_id: str, manifest_path: Path) -> str:
    """Upload immutable files first; only the last uploaded manifest advertises a release."""
    _dataset_path(dataset_id)
    api_key = os.environ.get("DATAGOUV_API_KEY", "")
    if not api_key:
        raise ValueError("Set DATAGOUV_API_KEY to publish an HTML snapshot")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    snapshot_id = manifest["snapshot_id"]
    for role, descriptor in manifest["files"].items():
        path = manifest_path.parent / descriptor["filename"]
        logger.info(
            "Starting validation and upload of %s (%d bytes) to dataset %s", path.name, path.stat().st_size, dataset_id
        )
        if _sha256(path) != descriptor["sha256"]:
            raise ValueError(f"Snapshot file changed after export: {role}")
        resource = _upload(
            dataset_id,
            path,
            f"{path.name.removesuffix('.csv.gz')}-{snapshot_id}.csv.gz"
            if path.name.endswith(".csv.gz")
            else f"{path.stem}-{snapshot_id}{path.suffix}",
            title=f"infomedicament-html-{role}/{snapshot_id}",
            api_key=api_key,
        )
        descriptor["resource_id"] = resource["id"]
        descriptor["url"] = _https_url(resource["url"])
    published_path = manifest_path.parent / "published-manifest.json"
    _write_json(published_path, manifest)
    logger.info("Starting manifest upload to complete HTML snapshot %s", snapshot_id)
    resource = _upload(
        dataset_id,
        published_path,
        f"manifest-{snapshot_id}.json",
        title=MANIFEST_TITLE_PREFIX + snapshot_id,
        api_key=api_key,
    )
    logger.info("Published HTML snapshot %s to dataset %s", snapshot_id, dataset_id)
    return resource["id"]


def _document_rows(directory: Path) -> Iterator[dict]:
    for kind, filename in DOCUMENT_FILES.items():
        yield from _csv_rows(directory / filename, kind)


def _validate_csvs(directory: Path, manifest: dict) -> None:
    seen = set()
    counts = {"rows": 0, "rcp": 0, "notice": 0}
    for kind, filename in DOCUMENT_FILES.items():
        seen_in_file = set()
        for row in _csv_rows(directory / filename, kind):
            _validate_row(row)
            if row["cis"] in seen_in_file:
                raise ValueError(f"Duplicate CIS in snapshot {kind}: {row['cis']}")
            seen_in_file.add(row["cis"])
            seen.add(row["cis"])
            counts[kind] += 1
    counts["rows"] = len(seen)
    if not counts["rows"] or any(manifest["counts"].get(key) != value for key, value in counts.items()):
        raise ValueError("Snapshot document counts do not match the manifest")


def import_snapshot(dataset_id: str, *, snapshot_id: str | None = None, dry_run: bool = False) -> dict:
    """Read the manifest and compressed CSVs; retain image URLs and never run a parser."""
    response = requests.get(_dataset_path(dataset_id), timeout=(15, 120))
    response.raise_for_status()
    resources = response.json().get("resources", [])
    manifests = [
        resource
        for resource in resources
        if resource.get("title", "").startswith(MANIFEST_TITLE_PREFIX)
        and (snapshot_id is None or resource["title"] == MANIFEST_TITLE_PREFIX + snapshot_id)
    ]
    if not manifests:
        raise ValueError("Dataset has no completed HTML snapshot matching the request")
    selected = max(manifests, key=lambda resource: (resource.get("created_at") or "", resource["id"]))
    with tempfile.TemporaryDirectory(prefix="infomedicament-html-") as temporary:
        directory = Path(temporary)
        manifest_path = directory / "manifest.json"
        _download(selected["url"], manifest_path, max_bytes=1024 * 1024)
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if manifest.get("schema_version") != SCHEMA_VERSION:
            raise ValueError("Unsupported HTML snapshot schema version")
        if selected["title"] != MANIFEST_TITLE_PREFIX + manifest["snapshot_id"]:
            raise ValueError("Snapshot identity does not match the selected manifest")
        if set(manifest.get("files", {})) != {*DOCUMENT_FILES, "images"}:
            raise ValueError("Snapshot must describe RCPs, leaflets and images")
        resource_by_id = {resource["id"]: resource for resource in resources}
        for role, file in manifest["files"].items():
            if (
                not isinstance(file.get("size"), int)
                or file["size"] <= 0
                or not isinstance(file.get("sha256"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", file["sha256"])
                or file.get("resource_id") not in resource_by_id
            ):
                raise ValueError(f"Snapshot {role} descriptor or resource is missing or invalid")
        if len({file["resource_id"] for file in manifest["files"].values()}) != len(manifest["files"]):
            raise ValueError("Snapshot files must reference distinct resources")
        for kind, filename in DOCUMENT_FILES.items():
            descriptor = manifest["files"][kind]
            # Pin this dataset's resource, not a mutable latest redirect or arbitrary manifest URL.
            document_resource = resource_by_id[descriptor["resource_id"]]
            if not 0 < descriptor["size"] <= MAX_CSV_BYTES:
                raise ValueError("Unsupported compressed snapshot CSV size")
            expanded_size = descriptor.get("uncompressed_size")
            if not isinstance(expanded_size, int) or not 0 < expanded_size <= MAX_UNCOMPRESSED_CSV_BYTES:
                raise ValueError("Unsupported uncompressed snapshot CSV size")
            csv_path = directory / filename
            logger.info("Starting download and validation of %s (%d bytes)", filename, descriptor["size"])
            _download(document_resource["url"], csv_path, max_bytes=descriptor["size"])
            if csv_path.stat().st_size != descriptor["size"] or _sha256(csv_path) != descriptor["sha256"]:
                raise ValueError("Snapshot CSV checksum or size mismatch")
            # Check expansion before CSV/HTML parsing, without buffering or extracting the full CSV.
            actual_size = 0
            with gzip.open(csv_path, "rb") as source:
                while chunk := source.read(1024 * 1024):
                    actual_size += len(chunk)
                    if actual_size > expanded_size:
                        raise ValueError("Snapshot CSV exceeds its declared uncompressed size")
            if actual_size != expanded_size:
                raise ValueError("Snapshot CSV uncompressed size mismatch")
        _validate_csvs(directory, manifest)
        if manifest.get("images_complete") is False or manifest["counts"].get("unavailable_image_urls", 0):
            logger.warning(
                "Snapshot image archive is incomplete (%d unavailable URLs reported); HTML references are preserved",
                manifest["counts"].get("unavailable_image_urls", 0),
            )
        counts = (
            manifest["counts"]
            if dry_run
            else import_semantic_snapshot(_document_rows(directory), get_config().postgres)
        )
    logger.info("%s HTML snapshot %s: %s", "Validated" if dry_run else "Imported", manifest["snapshot_id"], counts)
    return {"snapshot_id": manifest["snapshot_id"], **counts}


def publish_database(
    dataset_id: str | None,
    output_dir: Path,
    *,
    dry_run: bool = False,
    label: str | None = None,
    allow_missing_images: bool = False,
) -> Path:
    """CLI operation: build locally, then publish only when explicitly requested."""
    if not dry_run:
        if not dataset_id:
            raise ValueError("Set datagouv_dataset_id in data_sources/html.yml before publishing")
        _dataset_path(dataset_id)
        if not os.environ.get("DATAGOUV_API_KEY"):
            raise ValueError("Set DATAGOUV_API_KEY to publish an HTML snapshot")
    manifest_path = build_snapshot(output_dir, label=label, allow_missing_images=allow_missing_images)
    if not dry_run:
        publish_snapshot(dataset_id, manifest_path)
    return manifest_path
