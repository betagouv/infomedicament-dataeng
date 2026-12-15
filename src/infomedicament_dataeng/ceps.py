"""Import the current CEPS price snapshot, without decision or record history."""

import re
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import TYPE_CHECKING

from lxml import etree

from .config import PostgresConfig

if TYPE_CHECKING:
    from .datagouv import ColumnDef

MAX_XML_BYTES = 100 * 1024 * 1024
DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "data_sources" / "ansm.yml"


def parse_prices(content: bytes, columns: list["ColumnDef"]) -> list[dict]:
    """Validate the entire snapshot before any database mutation.

    CEPS defines en_vigueur as current state. Do not filter by application or
    opposability dates: those can be future dates even within current records.
    """
    if len(content) > MAX_XML_BYTES:
        raise ValueError("CEPS XML exceeds the 100 MiB size limit")
    parser = etree.XMLParser(resolve_entities=False, load_dtd=False, no_network=True)
    root = etree.fromstring(content, parser=parser)
    if root.tag != "presentations" or root.getroottree().docinfo.doctype:
        raise ValueError("Expected a CEPS presentations document without a DTD")

    rows = []
    seen = set()
    for presentation in root:
        if presentation.tag != "presentation" or len(presentation.findall("en_vigueur")) != 1:
            raise ValueError("Expected one en_vigueur block per CEPS presentation")
        current = presentation.find("en_vigueur")
        cip = (current.findtext("info_cip_actuel/cip_actuel") or "").strip()
        if not re.fullmatch(r"[0-9]{13}", cip) or cip in seen:
            raise ValueError(f"Invalid or duplicate CEPS CIP: {cip!r}")
        seen.add(cip)
        row = {}
        for column in columns:
            raw = current.findtext(column.source_name)
            if raw is None and column.nullable:
                row[column.name] = None
                continue
            if column.type == "str":
                if raw is None or not raw.strip():
                    raise ValueError(f"Missing CEPS {column.name} for CIP {cip}")
                row[column.name] = raw.strip()
                continue
            try:
                value = Decimal(raw.strip()) if raw is not None else Decimal("NaN")
            except InvalidOperation as error:
                raise ValueError(f"Invalid CEPS {column.name} for CIP {cip}: {raw!r}") from error
            if not value.is_finite() or value < 0:
                raise ValueError(f"Invalid CEPS {column.name} for CIP {cip}: {raw!r}")
            if column.type == "int":
                if value > 100 or value != value.to_integral_value():
                    raise ValueError(f"Invalid CEPS percentage {column.name} for CIP {cip}: {raw!r}")
                row[column.name] = int(value)
            else:
                if value >= Decimal("10000000000") or value != value.quantize(Decimal("0.01")):
                    raise ValueError(f"Invalid CEPS amount {column.name} for CIP {cip}: {raw!r}")
                row[column.name] = value
        rows.append(row)
    if not rows:
        raise ValueError("Refusing to replace CEPS prices with an empty snapshot")
    return rows


def import_prices(config: PostgresConfig | None = None, *, xml_path: Path | None = None) -> int:
    """Compatibility command; resource and mappings come from ansm.yml."""
    from .datagouv import import_dataset, load_datasets

    dataset = load_datasets(DEFAULT_CONFIG)["ceps_prix"]
    return import_dataset(dataset, config, source_path=xml_path)
