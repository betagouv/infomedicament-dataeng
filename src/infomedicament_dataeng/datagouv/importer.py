"""Fetch and import open data from data.gouv.fr."""

import csv
import io
import json
import logging
import urllib.request
from dataclasses import dataclass
from pathlib import Path

import yaml
from sqlalchemy import text
from sqlalchemy.dialects import postgresql

from ..config import PostgresConfig, get_config
from ..db import get_postgres_engine, sync_specialites_metadata

logger = logging.getLogger(__name__)

BASE_URL = "https://www.data.gouv.fr/api/1/datasets/r/"


@dataclass
class ColumnDef:
    name: str
    type: str  # YAML type string, e.g. "str"
    paragraph_separator: str | None = None
    source_name: str | None = None
    nullable: bool = False


@dataclass
class CsvSource:
    delimiter: str
    encoding: str
    quotechar: str = '"'
    has_header: bool = True


@dataclass
class XmlSource:
    parser: str


@dataclass
class DataGouvDataset:
    datagouv_dataset_id: str
    postgresql_table: str
    source: CsvSource | XmlSource
    columns: list[ColumnDef]
    base_url: str = BASE_URL
    allow_empty: bool = False

    @property
    def copy_columns(self) -> str:
        quote = postgresql.dialect().identifier_preparer.quote
        return ", ".join(quote(column.name) for column in self.columns)


def load_datasets(config_path: Path) -> dict[str, DataGouvDataset]:
    """Load dataset descriptors from a YAML config file."""
    with config_path.open(encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    base_url = raw.get("base_url", BASE_URL)
    datasets = {}
    for name, d in raw["datasets"].items():
        if not isinstance(d.get("allow_empty", False), bool):
            raise ValueError(f"allow_empty must be a boolean for dataset {name!r}")
        src = d["source"]
        if src["type"] == "csv":
            source = CsvSource(
                delimiter=src["delimiter"],
                encoding=src["encoding"],
                quotechar=src.get("quotechar", '"'),
                has_header=src.get("has_header", True),
            )
        elif src["type"] == "xml":
            if src.get("parser") != "ceps_prices":
                raise ValueError(f"Unsupported XML parser {src.get('parser')!r} for dataset {name!r}")
            for column in d["columns"]:
                if not column.get("source_name") or column["type"] not in {"str", "decimal", "int"}:
                    raise ValueError(f"XML column requires source_name and a supported type for dataset {name!r}")
                if not isinstance(column.get("nullable", False), bool):
                    raise ValueError(f"nullable must be a boolean for dataset {name!r}")
            source = XmlSource(parser=src["parser"])
        else:
            raise ValueError(f"Unsupported source type {src['type']!r} for dataset {name!r}")
        datasets[name] = DataGouvDataset(
            datagouv_dataset_id=d["datagouv_dataset_id"],
            postgresql_table=d["postgresql_table"],
            source=source,
            columns=[
                ColumnDef(
                    name=c["name"],
                    type=c["type"],
                    paragraph_separator=c.get("paragraph_separator"),
                    source_name=c.get("source_name"),
                    nullable=c.get("nullable", False),
                )
                for c in d["columns"]
            ],
            base_url=base_url,
            allow_empty=d.get("allow_empty", False),
        )
    return datasets


def fetch_csv(dataset: DataGouvDataset) -> list[list[str]]:
    """Fetch the dataset CSV from data.gouv.fr, returning data rows.

    Header names select and reorder configured columns; unused columns are ignored.
    Sources without a header retain positional mapping.
    """
    url = f"{dataset.base_url.rstrip('/')}/{dataset.datagouv_dataset_id}"
    with urllib.request.urlopen(url) as response:
        content = response.read().decode(dataset.source.encoding)
    if dataset.source.has_header:
        content = content.removeprefix("\ufeff")
        # HAS appends whitespace after the closing quote of its ASMR header.
        # Trim only the header line; data values retain their original whitespace.
        header_line, newline, body = content.partition("\n")
        content = header_line.rstrip(" \t\r") + newline + body
    reader = csv.reader(
        io.StringIO(content), delimiter=dataset.source.delimiter, quotechar=dataset.source.quotechar, strict=True
    )
    rows = list(reader)
    if not dataset.source.has_header:
        return rows
    if not rows:
        raise ValueError(f"Missing CSV header for '{dataset.postgresql_table}'")

    header = [name.strip() for name in rows[0]]
    if header:
        header[0] = header[0].removeprefix("\ufeff").strip()
    # Some publishers include an extra trailing delimiter in headers and rows.
    if header and header[-1] == "":
        header = header[:-1]
    if not header or "" in header:
        raise ValueError(f"Invalid CSV header for '{dataset.postgresql_table}': unnamed columns")
    if len(set(header)) != len(header):
        raise ValueError(f"Invalid CSV header for '{dataset.postgresql_table}': duplicate column names")

    positions = {name: index for index, name in enumerate(header)}
    source_names = [column.source_name or column.name for column in dataset.columns]
    missing = [name for name in source_names if name not in positions]
    if missing:
        raise ValueError(
            f"Invalid CSV header for '{dataset.postgresql_table}': missing required columns: {', '.join(missing)}"
        )
    # Validate the full source width before projection, including ignored columns.
    data_rows = _validate_csv_rows(rows[1:], len(header), dataset.postgresql_table)
    indices = [positions[name] for name in source_names]
    return [[row[index] for index in indices] for row in data_rows]


def _validate_csv_rows(rows: list[list[str]], expected_cols: int, table: str) -> list[list[str]]:
    rows = [row[:-1] if len(row) == expected_cols + 1 and not row[-1].strip() else row for row in rows]
    invalid_rows = [index for index, row in enumerate(rows, start=1) if len(row) != expected_cols]
    if invalid_rows:
        raise ValueError(
            f"Refusing to replace '{table}': {len(invalid_rows)} malformed CSV rows "
            f"(expected {expected_cols} columns; first data row: {invalid_rows[0]})"
        )
    return rows


def _copy_value(value: str, column_type: str) -> str | None:
    if column_type == "str":
        return value
    if value == "":
        return None
    if column_type == "array":
        items = json.loads(value)
        if not isinstance(items, list):
            raise ValueError("Expected a JSON array for an array column")
        return "{" + ",".join('"' + str(item).replace("\\", "\\\\").replace('"', '\\"') + '"' for item in items) + "}"
    return value


def _csv_field(value: str | None) -> str:
    if value is None:
        return ""
    return '"' + value.replace('"', '""') + '"'


def fetch_xml(dataset: DataGouvDataset, source_path: Path | None = None) -> list[list[str]]:
    """Run the configured XML parser and prepare rows for the shared COPY loader."""
    from ..ceps import MAX_XML_BYTES, parse_prices

    if not isinstance(dataset.source, XmlSource) or dataset.source.parser != "ceps_prices":
        raise ValueError("Unsupported XML parser")
    if source_path is None:
        url = f"{dataset.base_url.rstrip('/')}/{dataset.datagouv_dataset_id}"
        with urllib.request.urlopen(url, timeout=60) as response:
            content = response.read(MAX_XML_BYTES + 1)
    else:
        with source_path.open("rb") as source:
            content = source.read(MAX_XML_BYTES + 1)
    records = parse_prices(content, dataset.columns)
    return [["" if row[c.name] is None else str(row[c.name]) for c in dataset.columns] for row in records]


def import_dataset(
    dataset: DataGouvDataset, config: PostgresConfig | None = None, *, source_path: Path | None = None
) -> int:
    """Truncate the target table and insert all rows fetched from data.gouv.fr.

    Returns:
        Number of rows imported.
    """
    if config is None:
        config = get_config().postgres

    if isinstance(dataset.source, XmlSource):
        rows = fetch_xml(dataset, source_path)
    else:
        if source_path is not None:
            raise ValueError("Local source files are only supported for XML resources")
        rows = _validate_csv_rows(fetch_csv(dataset), len(dataset.columns), dataset.postgresql_table)
    if not rows and dataset.allow_empty is not True:
        raise ValueError(f"Refusing to replace '{dataset.postgresql_table}' with an empty dataset")
    logger.info(f"Fetched {len(rows)} rows for table '{dataset.postgresql_table}'")

    # Non-nullable text fields preserve empty strings. Empty typed fields become SQL NULL, and
    # JSON arrays from the published CSV are converted to PostgreSQL array syntax.
    buf = io.StringIO()
    for row in rows:
        values = [
            None
            if column.nullable and value == ""
            else _copy_value(
                value.replace(column.paragraph_separator, "\n\n") if column.paragraph_separator else value,
                column.type,
            )
            for value, column in zip(row, dataset.columns, strict=True)
        ]
        buf.write(",".join(_csv_field(value) for value in values))
        buf.write("\n")
    buf.seek(0)

    engine = get_postgres_engine(config)
    with engine.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE {dataset.postgresql_table}"))
        if rows:
            raw = conn.connection.dbapi_connection
            with raw.cursor() as cur:
                cur.copy_expert(
                    f"COPY {dataset.postgresql_table} ({dataset.copy_columns}) FROM STDIN WITH (FORMAT csv)",
                    buf,
                )
        if dataset.postgresql_table == "ansm_specialite":
            sync_specialites_metadata(conn)
    logger.info(f"Imported {len(rows)} rows into '{dataset.postgresql_table}'")
    return len(rows)
