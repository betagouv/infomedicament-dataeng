"""PostgreSQL operations for semantic document imports."""

import logging
from collections.abc import Callable, Iterator
from datetime import datetime

from sqlalchemy import String, bindparam, create_engine, text
from sqlalchemy.engine import URL, Engine

from .config import PostgresConfig, get_config

logger = logging.getLogger(__name__)
VISIBLE_SPECIALITE_AVAILABILITIES = ("DISPONIBLE", "PARTIELLE", "ALERTE")


def get_postgres_engine(config: PostgresConfig | None = None) -> Engine:
    """Create a SQLAlchemy engine for PostgreSQL (postgresql+psycopg2)."""
    if config is None:
        config = get_config().postgres
    return create_engine(
        URL.create(
            "postgresql+psycopg2",
            username=config.user,
            password=config.password,
            host=config.host,
            port=config.port,
            database=config.database,
        )
    )


def get_glossary_terms(config: PostgresConfig | None = None) -> list[str]:
    """Return the distinct glossary names marked for annotation."""
    engine = get_postgres_engine(config)
    with engine.connect() as conn:
        result = conn.execute(
            text(
                "SELECT DISTINCT btrim(nom) AS nom "
                "FROM ref_glossaire "
                "WHERE a_souligner IS TRUE AND btrim(nom) <> '' "
                "ORDER BY nom"
            )
        )
        return list(result.scalars())


def get_latest_ansm_document_modification(config: PostgresConfig | None = None) -> datetime | None:
    """Return the latest source modification timestamp in the current ANSM catalog."""
    engine = get_postgres_engine(config)
    with engine.connect() as conn:
        return conn.execute(text("SELECT MAX(date_modification) FROM ansm_document")).scalar_one_or_none()


def iter_pediatric_rcps(
    config: PostgresConfig | None = None,
    cis: str | None = None,
    limit: int | None = None,
    batch_size: int = 500,
) -> Iterator[dict[str, str]]:
    """Stream semantic RCP documents and their ATC code from PostgreSQL."""
    engine = get_postgres_engine(config)
    query = text(
        """
        SELECT CAST(r."codeCIS" AS text) AS cis,
               r.content_html,
               (
                   SELECT atc.libelle_abr
                   FROM ansm_specialite_atc specialty_atc
                   JOIN ansm_atc atc ON atc.code = specialty_atc.code_atc
                   WHERE specialty_atc.cis = CAST(r."codeCIS" AS text)
                     AND atc.libelle_abr IS NOT NULL AND atc.libelle_abr <> ''
                   ORDER BY atc.libelle_abr, atc.code
                   LIMIT 1
               ) AS atc_code
        FROM rcp r
        WHERE r.content_html IS NOT NULL
          AND btrim(r.content_html) <> ''
          AND (:cis IS NULL OR CAST(r."codeCIS" AS text) = :cis)
        ORDER BY r."codeCIS"
        LIMIT :limit
        """
    )
    with engine.connect() as conn:
        rows = conn.execution_options(yield_per=batch_size).execute(query, {"cis": cis, "limit": limit}).mappings()
        for row in rows:
            yield {
                "cis": str(row["cis"]),
                "content_html": row["content_html"],
                "atc_code": row["atc_code"] or "",
            }


def get_semantic_import_worklist(
    since: datetime | None,
    config: PostgresConfig | None = None,
    cis: str | None = None,
    limit: int | None = None,
    retry_cis: list[str] | None = None,
) -> list[dict]:
    """Return specialties and their ANSM documents for a DB-driven semantic import.

    A specialty is selected when a document changed since the cutoff or its CIS is pending retry.
    ``since=None`` selects the full catalog.
    """
    engine = get_postgres_engine(config)
    query = text(
        """
        WITH selected AS (
            SELECT s.cis, s.denomination, s.procedure, s.code_ema
            FROM ansm_specialite s
            WHERE (:since IS NULL
                   OR s.cis IN :retry_cis
                   OR EXISTS (
                       SELECT 1 FROM ansm_document changed
                       WHERE changed.cis = s.cis AND changed.date_modification >= :since
                   ))
              AND (:cis IS NULL OR s.cis = :cis)
            ORDER BY s.cis
            LIMIT :limit
        )
        SELECT selected.cis, selected.denomination, selected.procedure, selected.code_ema,
               d.type AS document_type, d.url
        FROM selected
        LEFT JOIN ansm_document d ON d.cis = selected.cis
        ORDER BY selected.cis, d.type
        """
    )
    # Empty expanding parameters otherwise compile as an integer set on PostgreSQL.
    query = query.bindparams(bindparam("retry_cis", expanding=True, type_=String()))
    with engine.connect() as conn:
        rows = conn.execute(
            query, {"since": since, "cis": cis, "limit": limit, "retry_cis": retry_cis or []}
        ).mappings()
        specialties: dict[str, dict] = {}
        for row in rows:
            item = specialties.setdefault(
                str(row["cis"]),
                {
                    "cis": str(row["cis"]),
                    "denomination": row["denomination"] or "",
                    "procedure": row["procedure"] or "",
                    "code_ema": row["code_ema"] or "",
                    "documents": {},
                },
            )
            if row["document_type"] in {"notice", "rcp"} and row["url"]:
                item["documents"][row["document_type"]] = row["url"]
        return list(specialties.values())


def get_centralised_specialties(config: PostgresConfig | None = None, cis: str | None = None) -> list[dict[str, str]]:
    """Return centralised specialties and their EMA product number from PostgreSQL."""
    engine = get_postgres_engine(config)
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT cis, denomination, code_ema FROM ansm_specialite"
                " WHERE procedure = 'CENTRALISEE' AND (:cis IS NULL OR cis = :cis)"
                " ORDER BY cis"
            ),
            {"cis": cis},
        ).mappings()
        return [
            {
                "cis": str(row["cis"]),
                "denomination": row["denomination"] or "",
                "code_ema": row["code_ema"] or "",
            }
            for row in rows
        ]


def _upsert_semantic_document(conn, table: str, record: dict) -> None:
    """Upsert semantic HTML and extracted metadata for one document."""
    if table not in {"notices", "rcp"}:
        raise ValueError(f"Unsupported semantic document table: {table}")

    cis = record.get("cis")
    if not cis:
        raise ValueError("Semantic document record is missing its CIS code")

    conn.execute(
        text(
            f'INSERT INTO {table} ("codeCIS", content_html, "dateNotif")'
            " VALUES (:cis, :content_html, :date_notif)"
            ' ON CONFLICT ("codeCIS") DO UPDATE'
            " SET content_html = EXCLUDED.content_html,"
            ' "dateNotif" = EXCLUDED."dateNotif"'
        ),
        {
            "cis": int(cis),
            "content_html": record["content_html"],
            "date_notif": record.get("date_notif"),
        },
    )

    document_type = "notice" if table == "notices" else "rcp"
    source = record.get("pdf_source")
    if source:
        conn.execute(
            text(
                "INSERT INTO centralised_document_sources"
                " (cis, document_type, ema_url, pdf_sha256, s3_key, extracted_at)"
                " VALUES (:cis, :document_type, :ema_url, :pdf_sha256, :s3_key, :extracted_at)"
                " ON CONFLICT (cis, document_type) DO UPDATE SET"
                " ema_url = EXCLUDED.ema_url, pdf_sha256 = EXCLUDED.pdf_sha256,"
                " s3_key = EXCLUDED.s3_key, extracted_at = EXCLUDED.extracted_at"
            ),
            {"cis": int(cis), "document_type": document_type, **source},
        )
    else:
        # Never retain provenance belonging to HTML replaced by a local/ANSM import.
        conn.execute(
            text("DELETE FROM centralised_document_sources WHERE cis = :cis AND document_type = :document_type"),
            {"cis": int(cis), "document_type": document_type},
        )

    if table == "notices":
        conn.execute(
            text(
                'INSERT INTO specialites_metadata ("CIS", title, description)'
                " SELECT cis::integer, COALESCE(denomination, ''), :description"
                " FROM ansm_specialite"
                " WHERE cis = :cis_text AND disponibilite IN :availabilities"
                ' ON CONFLICT ("CIS") DO UPDATE'
                " SET title = EXCLUDED.title, description = EXCLUDED.description"
            ).bindparams(bindparam("availabilities", expanding=True)),
            {
                "cis_text": str(cis),
                "description": record.get("indication") or "",
                "availabilities": VISIBLE_SPECIALITE_AVAILABILITIES,
            },
        )


def sync_specialites_metadata(conn) -> None:
    """Synchronize metadata identity fields from the visible specialty catalog."""
    conn.execute(
        text(
            'INSERT INTO specialites_metadata ("CIS", title, description)'
            " SELECT cis::integer, COALESCE(denomination, ''), ''"
            " FROM ansm_specialite"
            " WHERE disponibilite IN :availabilities"
            ' ON CONFLICT ("CIS") DO UPDATE SET title = EXCLUDED.title'
        ).bindparams(bindparam("availabilities", expanding=True)),
        {"availabilities": VISIBLE_SPECIALITE_AVAILABILITIES},
    )
    conn.execute(
        text(
            "DELETE FROM specialites_metadata metadata"
            " WHERE NOT EXISTS ("
            ' SELECT 1 FROM ansm_specialite specialty WHERE specialty.cis::integer = metadata."CIS"'
            " AND specialty.disponibilite IN :availabilities)"
        ).bindparams(bindparam("availabilities", expanding=True)),
        {"availabilities": VISIBLE_SPECIALITE_AVAILABILITIES},
    )


def sync_specialites_metadata_from_db(config: PostgresConfig | None = None) -> None:
    """Reconcile metadata identity fields in a standalone transaction."""
    engine = get_postgres_engine(config)
    with engine.begin() as conn:
        sync_specialites_metadata(conn)


def import_semantic_documents(
    records,
    table: str,
    config: PostgresConfig | None = None,
    fail_fast: bool = False,
    on_error: Callable[[dict, Exception], None] | None = None,
) -> tuple[int, int]:
    """Upsert semantic HTML into PostgreSQL, committing each document independently.

    Args:
        fail_fast: Re-raise on the first failing record instead of counting it.
    """
    engine = get_postgres_engine(config)
    imported = 0
    errors = 0
    with engine.connect() as conn:
        for record in records:
            cis = record.get("cis", "?")
            try:
                _upsert_semantic_document(conn, table, record)
                conn.commit()
                imported += 1
            except Exception as e:
                conn.rollback()
                if fail_fast:
                    raise
                if on_error is not None:
                    on_error(record, e)
                logger.error("CIS %s failed: %s", cis, str(e).split("\n")[0])
                logger.debug("CIS %s full traceback", cis, exc_info=True)
                errors += 1
    return imported, errors


def iter_semantic_snapshot(config: PostgresConfig | None = None) -> Iterator[dict]:
    """Export stored HTML, not newly parsed content or inferred source provenance."""
    engine = get_postgres_engine(config)
    query = text(
        """
        WITH stored AS (
            SELECT "codeCIS" AS cis FROM rcp WHERE btrim(content_html) <> ''
            UNION
            SELECT "codeCIS" AS cis FROM notices WHERE btrim(content_html) <> ''
        ), catalog_urls AS (
            SELECT cis,
                   MIN(CASE WHEN type = 'rcp' THEN url END) AS rcp_catalog_url,
                   MIN(CASE WHEN type = 'notice' THEN url END) AS notice_catalog_url
            FROM ansm_document
            WHERE type IN ('rcp', 'notice')
            GROUP BY cis
        )
        SELECT CAST(stored.cis AS text) AS cis,
               s.denomination, s.procedure, s.code_ema,
               r.content_html AS rcp_html, r."dateNotif" AS rcp_date_notif,
               n.content_html AS notice_html, n."dateNotif" AS notice_date_notif,
               m.description AS notice_indication,
               d.rcp_catalog_url, d.notice_catalog_url,
               rs.ema_url AS rcp_source_url, rs.pdf_sha256 AS rcp_pdf_sha256,
               rs.s3_key AS rcp_s3_key, rs.extracted_at AS rcp_extracted_at,
               ns.ema_url AS notice_source_url, ns.pdf_sha256 AS notice_pdf_sha256,
               ns.s3_key AS notice_s3_key, ns.extracted_at AS notice_extracted_at
        FROM stored
        LEFT JOIN rcp r ON r."codeCIS" = stored.cis
        LEFT JOIN notices n ON n."codeCIS" = stored.cis
        LEFT JOIN ansm_specialite s ON s.cis = CAST(stored.cis AS text)
        LEFT JOIN specialites_metadata m ON m."CIS" = stored.cis
        LEFT JOIN catalog_urls d ON d.cis = CAST(stored.cis AS text)
        LEFT JOIN centralised_document_sources rs ON rs.cis = stored.cis AND rs.document_type = 'rcp'
        LEFT JOIN centralised_document_sources ns ON ns.cis = stored.cis AND ns.document_type = 'notice'
        ORDER BY stored.cis
        """
    )
    # One statement supplies a consistent snapshot of both document tables and metadata.
    with engine.connect() as conn:
        for row in conn.execution_options(yield_per=500).execute(query).mappings():
            yield dict(row)


def import_semantic_snapshot(records, config: PostgresConfig | None = None) -> dict[str, int]:
    """Apply an already validated snapshot atomically, retaining unmentioned documents."""
    counts = {"rcp": 0, "notice": 0, "skipped_cis": 0}
    skipped_cis = set()
    engine = get_postgres_engine(config)
    with engine.begin() as conn:
        known_cis = set(conn.execute(text("SELECT cis FROM ansm_specialite")).scalars())
        for row in records:
            if row["cis"] not in known_cis:
                skipped_cis.add(row["cis"])
                continue
            for kind, table in (("rcp", "rcp"), ("notice", "notices")):
                if not row[f"{kind}_html"].strip():
                    continue
                _upsert_semantic_document(
                    conn,
                    table,
                    {
                        "cis": row["cis"],
                        "content_html": row[f"{kind}_html"],
                        "date_notif": row[f"{kind}_date_notif"] or None,
                        "indication": row["notice_indication"],
                        "pdf_source": {
                            "ema_url": row[f"{kind}_source_url"],
                            "pdf_sha256": row[f"{kind}_pdf_sha256"],
                            "s3_key": row[f"{kind}_s3_key"],
                            "extracted_at": row[f"{kind}_extracted_at"],
                        }
                        if row.get(f"{kind}_source_url")
                        else None,
                    },
                )
                counts[kind] += 1
        if not counts["rcp"] and not counts["notice"]:
            raise ValueError("Snapshot has no documents matching the local specialty catalog")
    counts["skipped_cis"] = len(skipped_cis)
    return counts
