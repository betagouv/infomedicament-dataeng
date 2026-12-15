"""Current-price selection, validation and atomic replacement for CEPS XML."""

import csv
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError

from infomedicament_dataeng import ceps
from infomedicament_dataeng.datagouv import importer, load_datasets


@pytest.fixture
def dataset():
    return load_datasets(Path("data_sources/ansm.yml"))["ceps_prix"]


def parse(content):
    dataset = load_datasets(Path("data_sources/ansm.yml"))["ceps_prix"]
    return ceps.parse_prices(content, dataset.columns)


def snapshot(*, extra="", cip="3400933830595", pght="", tfr="", pfht="5.96"):
    return f"""<presentations jourExtraction="2026-12-08 23:23:11" typeExtraction="quotidien">
      <presentation><en_vigueur>
        <info_cip_actuel><cip_actuel>{cip}</cip_actuel></info_cip_actuel>
        <info_pfht><pfht>{pfht}</pfht></info_pfht>
        {pght}{tfr}
        <info_ppttc><ppttc>6.99</ppttc><dateEffet>2026-12-01</dateEffet>
          <dateOpposabilite>2027-01-08</dateOpposabilite></info_ppttc>
        <info_ppf><ppf>8.01</ppf><honoraire>1.02</honoraire></info_ppf>
        <info_taux_priseEnCharge><tauxPriseEnCharge>30</tauxPriseEnCharge></info_taux_priseEnCharge>
        <info_tauxParticipation><tauxParticipation>70</tauxParticipation></info_tauxParticipation>
      </en_vigueur>{extra}</presentation></presentations>""".encode()


def test_current_values_ignore_decisions_and_keep_future_opposability():
    rows = parse(
        snapshot(extra="<decisions><decision><info_pfht><pfht>999.99</pfht></info_pfht></decision></decisions>")
    )
    assert rows == [
        {
            "cip": "3400933830595",
            "prix_fabricant_ht": Decimal("5.96"),
            "prix_grossiste_ht": None,
            "prix_public_ttc": Decimal("6.99"),
            "prix_public_facture": Decimal("8.01"),
            "tarif_forfaitaire_responsabilite": None,
            "taux_prise_en_charge": 30,
            "taux_participation": 70,
            "honoraire_dispensation": Decimal("1.02"),
        }
    ]


def test_optional_amounts_are_parsed_when_present():
    row = parse(snapshot(pght="<info_pght><pght>6.37</pght></info_pght>", tfr="<info_tfr><tfr>4.00</tfr></info_tfr>"))[
        0
    ]
    assert row["prix_grossiste_ht"] == Decimal("6.37")
    assert row["tarif_forfaitaire_responsabilite"] == Decimal("4.00")


def test_yaml_controls_resource_mapping_and_nullable_fields(tmp_path, monkeypatch):
    config = Path("data_sources/ansm.yml").read_text()
    config = config.replace("https://www.data.gouv.fr/api/1/datasets/r/", "https://example.test/resources/")
    config = config.replace("8b7a93d4-6802-4978-b21e-c3c93f4e1c05", "configured-resource")
    config = config.replace(
        "name: prix_fabricant_ht, type: decimal, source_name: info_pfht/pfht",
        "name: fabricant, type: decimal, source_name: info_ppttc/ppttc",
    )
    path = tmp_path / "sources.yml"
    path.write_text(config)
    dataset = load_datasets(path)["ceps_prix"]
    response = MagicMock()
    response.__enter__.return_value.read.return_value = snapshot()
    download = MagicMock(return_value=response)
    monkeypatch.setattr(importer.urllib.request, "urlopen", download)

    rows = importer.fetch_xml(dataset)

    download.assert_called_once_with("https://example.test/resources/configured-resource", timeout=60)
    assert dict(zip((column.name for column in dataset.columns), rows[0], strict=True))["fabricant"] == "6.99"
    assert rows[0][2] == ""  # Optional PGHT is prepared as a typed NULL for COPY.

    config = config.replace("source_name: info_pght/pght, nullable: true", "source_name: info_pght/pght")
    path.write_text(config)
    with pytest.raises(ValueError, match="prix_grossiste_ht"):
        importer.fetch_xml(load_datasets(path)["ceps_prix"])


@pytest.mark.parametrize("replacement", ["parser: unknown", "parser: ''"])
def test_unknown_xml_parser_is_rejected(tmp_path, replacement):
    path = tmp_path / "sources.yml"
    path.write_text(Path("data_sources/ansm.yml").read_text().replace("parser: ceps_prices", replacement))
    with pytest.raises(ValueError, match="Unsupported XML parser"):
        load_datasets(path)


@pytest.mark.parametrize("value", ["", "NaN", "Infinity", "-1", "1.234", "10000000000", "abc"])
def test_rejects_bad_amounts(value):
    with pytest.raises(ValueError, match="Invalid CEPS"):
        parse(snapshot(pfht=value))


@pytest.mark.parametrize(
    "content",
    [
        b"<presentations/>",
        b"<other/>",
        b"<presentations><presentation/></presentations>",
        b'<!DOCTYPE presentations [<!ENTITY x "5.96">]><presentations/>',
        b"<presentations>",
        snapshot(cip="123"),
    ],
)
def test_bad_input_never_opens_database(content, monkeypatch, tmp_path):
    path = tmp_path / "ceps.xml"
    path.write_bytes(content)
    engine = MagicMock()
    monkeypatch.setattr(importer, "get_postgres_engine", engine)
    with pytest.raises((ValueError, ceps.etree.XMLSyntaxError)):
        ceps.import_prices(MagicMock(), xml_path=path)
    engine.assert_not_called()


def test_duplicate_cip_rejected():
    content = snapshot()
    presentation = content[
        content.index(b"<presentation>") : content.index(b"</presentation>") + len(b"</presentation>")
    ]
    with pytest.raises(ValueError, match="duplicate"):
        parse(content.replace(b"</presentations>", presentation + b"</presentations>"))


def test_replacement_is_atomic_and_removes_absent_prices(monkeypatch, tmp_path, dataset):
    # Exercise the shared COPY loader using a real local transaction. Translate
    # PostgreSQL TRUNCATE/COPY for SQLite, whose constraints/rollback are real.
    engine = create_engine("sqlite://")
    columns = [column.name for column in dataset.columns if column.name != "cip"]
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE ceps_prix (cip TEXT PRIMARY KEY, "
                + ", ".join(f"{column} NUMERIC" for column in columns)
                + ", CHECK (prix_fabricant_ht < 10))"
            )
        )
        conn.execute(text("INSERT INTO ceps_prix (cip, prix_fabricant_ht) VALUES ('old', 1)"))

    @contextmanager
    def begin():
        with engine.begin() as conn:

            @contextmanager
            def cursor():
                def copy(sql, buf):
                    names = ", ".join(column.name for column in dataset.columns)
                    placeholders = ", ".join("?" for _ in dataset.columns)
                    rows = [tuple(None if v == "" else v for v in row) for row in csv.reader(buf)]
                    conn.exec_driver_sql(f"INSERT INTO ceps_prix ({names}) VALUES ({placeholders})", rows)

                yield SimpleNamespace(copy_expert=copy)

            def execute(sql):
                assert str(sql) == "TRUNCATE TABLE ceps_prix"
                conn.execute(text("DELETE FROM ceps_prix"))

            yield SimpleNamespace(
                execute=execute,
                connection=SimpleNamespace(dbapi_connection=SimpleNamespace(cursor=cursor)),
            )

    monkeypatch.setattr(importer, "get_postgres_engine", lambda config: SimpleNamespace(begin=begin))
    path = tmp_path / "ceps.xml"
    path.write_bytes(snapshot(pfht="12"))
    with pytest.raises(IntegrityError):
        ceps.import_prices(MagicMock(), xml_path=path)
    with engine.connect() as conn:
        assert conn.execute(text("SELECT cip FROM ceps_prix")).scalars().all() == ["old"]

    path.write_bytes(snapshot())
    assert ceps.import_prices(MagicMock(), xml_path=path) == 1
    with engine.connect() as conn:
        assert conn.execute(text("SELECT cip FROM ceps_prix")).scalars().all() == ["3400933830595"]
