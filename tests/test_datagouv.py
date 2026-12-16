"""Tests for datagouv data fetching and import."""

import io
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from infomedicament_dataeng.datagouv import (
    ColumnDef,
    CsvSource,
    DataGouvDataset,
    fetch_csv,
    import_dataset,
    load_datasets,
)
from infomedicament_dataeng.datapackage_importer import LOAD_ORDER

FIXTURES_DIR = Path(__file__).parent / "fixtures"

SAMPLE_CSV = "col_a|col_b|col_c\nval1|val2|val3\nval4|val5|val6\n"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def sample_dataset() -> DataGouvDataset:
    return DataGouvDataset(
        datagouv_dataset_id="abc-123",
        postgresql_table="test_table",
        source=CsvSource(delimiter="|", encoding="utf-8"),
        columns=[
            ColumnDef(name="col_a", type="str"),
            ColumnDef(name="col_b", type="str"),
            ColumnDef(name="col_c", type="str"),
        ],
    )


# ---------------------------------------------------------------------------
# load_datasets
# ---------------------------------------------------------------------------


class TestLoadDatasets:
    def test_loads_dataset_from_yaml(self):
        datasets = load_datasets(FIXTURES_DIR / "test_datagouv.yml")
        assert "test_dataset" in datasets

    def test_parses_fields(self):
        ds = load_datasets(FIXTURES_DIR / "test_datagouv.yml")["test_dataset"]
        assert ds.datagouv_dataset_id == "abc-123"
        assert ds.postgresql_table == "test_table"
        assert ds.source.delimiter == "|"
        assert ds.source.encoding == "utf-8"
        assert [c.name for c in ds.columns] == ["col_a", "col_b", "col_c"]
        assert all(c.type == "str" for c in ds.columns)
        assert ds.base_url == "https://www.data.gouv.fr/api/1/datasets/r/"

    def test_parses_base_url_override(self, tmp_path: Path):
        config = (FIXTURES_DIR / "test_datagouv.yml").read_text()
        config_file = tmp_path / "demo.yml"
        config_file.write_text(f"base_url: https://demo.data.gouv.fr/api/1/datasets/r\n{config}", encoding="utf-8")

        ds = load_datasets(config_file)["test_dataset"]

        assert ds.base_url == "https://demo.data.gouv.fr/api/1/datasets/r"

    def test_raises_on_unknown_source_type(self, tmp_path: Path):
        bad_yaml = (FIXTURES_DIR / "test_datagouv.yml").read_text().replace("type: csv", "type: json")
        config_file = tmp_path / "bad.yml"
        config_file.write_text(bad_yaml, encoding="utf-8")
        with pytest.raises(ValueError, match="Unsupported source type"):
            load_datasets(config_file)

    def test_ansm_config_covers_all_package_resources(self):
        datasets = load_datasets(Path("data_sources/ansm.yml"))

        assert list(datasets) == [*LOAD_ORDER, "ceps_prix"]
        assert all(
            dataset.postgresql_table == f"ansm_{name}"
            for name, dataset in datasets.items()
            if name not in {"ceps_prix", "disponibilite"}
        )
        assert all(dataset.base_url == "https://www.data.gouv.fr/api/1/datasets/r/" for dataset in datasets.values())


# ---------------------------------------------------------------------------
# fetch_csv
# ---------------------------------------------------------------------------


class TestFetchCsv:
    def _mock_urlopen(self, content: str, encoding: str = "utf-8"):
        mock_response = MagicMock()
        mock_response.read.return_value = content.encode(encoding)
        mock_response.__enter__ = lambda s: s
        mock_response.__exit__ = MagicMock(return_value=False)
        return patch("infomedicament_dataeng.datagouv.importer.urllib.request.urlopen", return_value=mock_response)

    def test_skips_header_row(self, sample_dataset: DataGouvDataset):
        with self._mock_urlopen(SAMPLE_CSV):
            rows = fetch_csv(sample_dataset)
        assert ["col_a", "col_b", "col_c"] not in rows

    def test_parses_pipe_delimited_rows(self, sample_dataset: DataGouvDataset):
        with self._mock_urlopen(SAMPLE_CSV):
            rows = fetch_csv(sample_dataset)
        assert rows == [["val1", "val2", "val3"], ["val4", "val5", "val6"]]

    def test_uses_dataset_encoding(self, sample_dataset: DataGouvDataset):
        latin1_content = "col_a|col_b\néàü|xyz\n"
        sample_dataset.source.encoding = "latin-1"
        sample_dataset.columns = sample_dataset.columns[:2]
        with self._mock_urlopen(latin1_content, encoding="latin-1"):
            rows = fetch_csv(sample_dataset)
        assert rows[0][0] == "éàü"

    def test_respects_custom_quotechar(self, sample_dataset: DataGouvDataset):
        dollar_quoted_csv = "$col_a$;$col_b$\n$val;1$;$val2$\n"
        sample_dataset.source.delimiter = ";"
        sample_dataset.source.quotechar = "$"
        sample_dataset.columns = sample_dataset.columns[:2]
        with self._mock_urlopen(dollar_quoted_csv):
            rows = fetch_csv(sample_dataset)
        assert rows == [["val;1", "val2"]]

    def test_keeps_first_row_when_no_header(self, sample_dataset: DataGouvDataset):
        headerless_csv = "val1|val2|val3\nval4|val5|val6\n"
        sample_dataset.source.has_header = False
        with self._mock_urlopen(headerless_csv):
            rows = fetch_csv(sample_dataset)
        assert rows == [["val1", "val2", "val3"], ["val4", "val5", "val6"]]

    def test_builds_correct_url(self, sample_dataset: DataGouvDataset):
        with self._mock_urlopen(SAMPLE_CSV) as mock_urlopen:
            fetch_csv(sample_dataset)
        mock_urlopen.assert_called_once_with("https://www.data.gouv.fr/api/1/datasets/r/abc-123")

    def test_uses_base_url_override(self, sample_dataset: DataGouvDataset):
        sample_dataset.base_url = "https://demo.data.gouv.fr/api/1/datasets/r/"
        with self._mock_urlopen(SAMPLE_CSV) as mock_urlopen:
            fetch_csv(sample_dataset)
        mock_urlopen.assert_called_once_with("https://demo.data.gouv.fr/api/1/datasets/r/abc-123")


# ---------------------------------------------------------------------------
# import_dataset
# ---------------------------------------------------------------------------


class TestImportDataset:
    def _mock_engine(self):
        mock_conn = MagicMock()
        mock_engine = MagicMock()
        mock_engine.begin.return_value.__enter__ = MagicMock(return_value=mock_conn)
        mock_engine.begin.return_value.__exit__ = MagicMock(return_value=False)
        return (
            patch("infomedicament_dataeng.datagouv.importer.get_postgres_engine", return_value=mock_engine),
            mock_engine,
            mock_conn,
        )

    def test_disponibilite_maps_stock_columns_and_nullable_cip(self):
        dataset = load_datasets(Path("data_sources/ansm.yml"))["disponibilite"]
        response = io.BytesIO(
            b"cip,cis,Code_statut,statut,date_debut,date_maj,date_remise_dispo,lien_ANSM\n"
            b",60047182,4,Disponible,2026-07-16,2026-10-01,2026-11-27,https://ansm.test\n"
            b"3400912345678,60078765,1,Rupture,2024-09-15,,,\n"
        )
        engine_patch, _, conn = self._mock_engine()
        with engine_patch, patch("urllib.request.urlopen", return_value=response):
            assert import_dataset(dataset) == 2

        cur = conn.connection.dbapi_connection.cursor.return_value.__enter__.return_value
        sql, buf = cur.copy_expert.call_args.args
        assert sql == (
            'COPY ansm_stock ("CIS", "CIP", status_id, status, date_begin, date_update, date_end, link) '
            "FROM STDIN WITH (FORMAT csv)"
        )
        assert buf.getvalue() == (
            '"60047182",,"4","Disponible","2026-07-16","2026-10-01","2026-11-27","https://ansm.test"\n'
            '"60078765","3400912345678","1","Rupture","2024-09-15",,,\n'
        )

    def test_truncates_before_insert(self, sample_dataset: DataGouvDataset):
        mock_engine_patch, mock_engine, mock_conn = self._mock_engine()
        with (
            mock_engine_patch,
            patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=[["a", "b", "c"]]),
        ):
            import_dataset(sample_dataset)
        truncate_call = mock_conn.execute.call_args_list[0]
        sql = str(truncate_call.args[0])
        assert "TRUNCATE" in sql.upper()
        assert "test_table" in sql

    def test_copies_all_rows(self, sample_dataset: DataGouvDataset):
        rows = [["val1", "val2", "val3"], ["val4", "val5", "val6"]]
        mock_engine_patch, mock_engine, mock_conn = self._mock_engine()
        with mock_engine_patch, patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=rows):
            import_dataset(sample_dataset)
        cur = mock_conn.connection.dbapi_connection.cursor.return_value.__enter__.return_value
        copy_sql, buf = cur.copy_expert.call_args.args
        assert copy_sql.upper().startswith("COPY")
        assert "test_table" in copy_sql
        assert "col_a, col_b, col_c" in copy_sql
        assert buf.getvalue() == '"val1","val2","val3"\n"val4","val5","val6"\n'

    @pytest.mark.parametrize("name", ["smr", "asmr"])
    def test_has_paragraph_markers_become_newlines_in_copy(self, name):
        dataset = load_datasets(Path("data_sources/has.yml"))[name]
        row = ["value"] * len(dataset.columns)
        row[-1] = "l’enfant : cœur££Deuxième paragraphe£ prix"
        mock_engine_patch, _, mock_conn = self._mock_engine()
        with mock_engine_patch, patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=[row]):
            import_dataset(dataset)
        cur = mock_conn.connection.dbapi_connection.cursor.return_value.__enter__.return_value
        _, buf = cur.copy_expert.call_args.args
        import csv
        import io

        copied = list(csv.reader(io.StringIO(buf.getvalue())))
        assert copied[0][-1] == "l’enfant : cœur\n\nDeuxième paragraphe£ prix"

    def test_ignores_surplus_trailing_empty_csv_field(self, sample_dataset: DataGouvDataset):
        mock_engine_patch, mock_engine, mock_conn = self._mock_engine()
        with (
            mock_engine_patch,
            patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=[["val1", "val2", "val3", ""]]),
        ):
            count = import_dataset(sample_dataset)

        cur = mock_conn.connection.dbapi_connection.cursor.return_value.__enter__.return_value
        _, buf = cur.copy_expert.call_args.args
        assert count == 1
        assert buf.getvalue() == '"val1","val2","val3"\n'

    def test_serializes_typed_nulls_and_arrays(self, sample_dataset: DataGouvDataset):
        sample_dataset.columns = [
            ColumnDef(name="col_a", type="int"),
            ColumnDef(name="col_b", type="array"),
            ColumnDef(name="col_c", type="str"),
        ]
        rows = [["", '["one", "two"]', ""]]
        mock_engine_patch, mock_engine, mock_conn = self._mock_engine()
        with mock_engine_patch, patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=rows):
            import_dataset(sample_dataset)

        cur = mock_conn.connection.dbapi_connection.cursor.return_value.__enter__.return_value
        _, buf = cur.copy_expert.call_args.args
        assert buf.getvalue() == ',"{""one"",""two""}",""\n'

    def test_returns_row_count(self, sample_dataset: DataGouvDataset):
        rows = [["a", "b", "c"]] * 42
        mock_engine_patch, mock_engine, mock_conn = self._mock_engine()
        with mock_engine_patch, patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=rows):
            count = import_dataset(sample_dataset)
        assert count == 42

    def test_commits_transaction(self, sample_dataset: DataGouvDataset):
        mock_engine_patch, mock_engine, mock_conn = self._mock_engine()
        with (
            mock_engine_patch,
            patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=[["a", "b", "c"]]),
        ):
            import_dataset(sample_dataset)
        mock_engine.begin.assert_called_once()

    def test_specialty_import_synchronizes_metadata(self, sample_dataset: DataGouvDataset):
        sample_dataset.postgresql_table = "ansm_specialite"
        mock_engine_patch, _, mock_conn = self._mock_engine()
        with (
            mock_engine_patch,
            patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=[["a", "b", "c"]]),
            patch("infomedicament_dataeng.datagouv.importer.sync_specialites_metadata") as sync_metadata,
        ):
            import_dataset(sample_dataset)

        sync_metadata.assert_called_once_with(mock_conn)

    @pytest.mark.parametrize("rows", [[], [["a", "b"]], [["a", "b", "c"], ["malformed"]]])
    def test_rejects_invalid_replacement_before_opening_database(self, sample_dataset, rows):
        engine_patch, engine, _ = self._mock_engine()
        with engine_patch, patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=rows):
            with pytest.raises(ValueError, match="Refusing to replace 'test_table'"):
                import_dataset(sample_dataset)
        engine.begin.assert_not_called()

    def test_empty_replacement_requires_explicit_configuration(self, sample_dataset):
        sample_dataset.allow_empty = True
        engine_patch, _, connection = self._mock_engine()
        with engine_patch, patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=[]):
            assert import_dataset(sample_dataset) == 0
        assert "TRUNCATE" in str(connection.execute.call_args.args[0])


def test_fetch_rejects_unclosed_csv_quote(sample_dataset):
    with TestFetchCsv()._mock_urlopen('col_a|col_b|col_c\n"unclosed|b|c\n'):
        import csv

        with pytest.raises(csv.Error):
            fetch_csv(sample_dataset)


def test_load_dataset_allows_explicitly_empty_source(tmp_path):
    configuration = (FIXTURES_DIR / "test_datagouv.yml").read_text()
    configuration = configuration.replace("    postgresql_table:", "    allow_empty: true\n    postgresql_table:")
    path = tmp_path / "source.yml"
    path.write_text(configuration)
    assert load_datasets(path)["test_dataset"].allow_empty


@pytest.mark.parametrize("content", ["", "Service unavailable\n", "wrong|header\na|b|c\n"])
def test_fetch_rejects_missing_or_wrong_width_header(sample_dataset, content):
    sample_dataset.allow_empty = True
    with TestFetchCsv()._mock_urlopen(content), pytest.raises(ValueError, match="CSV header"):
        fetch_csv(sample_dataset)


def test_header_only_csv_requires_explicit_empty_replacement(sample_dataset):
    with TestFetchCsv()._mock_urlopen("col_a|col_b|col_c\n"):
        assert fetch_csv(sample_dataset) == []


@pytest.mark.parametrize(
    "content",
    [
        "col_a|unused|col_b|col_c\na|ignored|b|c\n",
        "col_c|col_a|col_b\nc|a|b\n",
        "unused|col_c|col_b|col_a\nignored|c|b|a\n",
        "\ufeffcol_a| col_b |col_c\na|b|c\n",
        '\ufeff"col_a"|"col_b"|"col_c"\na|b|c\n',
        "col_a|col_b|col_c|\na|b|c|\n",
        "col_a|col_b|col_c|\na|b|c| \n",
        "col_a|col_b|col_c|\na|b|c\n",
    ],
)
def test_import_maps_header_names_to_configured_copy_order(sample_dataset, content):
    engine_patch, _, connection = TestImportDataset()._mock_engine()
    with engine_patch, TestFetchCsv()._mock_urlopen(content):
        assert import_dataset(sample_dataset) == 1
    cursor = connection.connection.dbapi_connection.cursor.return_value.__enter__.return_value
    sql, buf = cursor.copy_expert.call_args.args
    assert "(col_a, col_b, col_c)" in sql
    assert buf.getvalue() == '"a","b","c"\n'


@pytest.mark.parametrize(
    ("content", "error"),
    [
        ("col_a|col_b|replacement\na|b|c\n", "missing required columns: col_c"),
        ("col_a|col_b|col_b|col_c\na|b|b|c\n", "duplicate column names"),
        ("col_a||col_b|col_c\na|ignored|b|c\n", "unnamed columns"),
        ("col_a|col_b|col_c|unused\na|b|c\n", "malformed CSV rows"),
        ("col_a|col_b|col_c\na|b|c|surplus\n", "malformed CSV rows"),
        ("col_a|col_b|col_c|unused\na|b|c|ignored\na|b\n", "first data row: 2"),
    ],
)
def test_invalid_source_fails_before_database_connection(sample_dataset, content, error):
    with (
        TestFetchCsv()._mock_urlopen(content),
        patch("infomedicament_dataeng.datagouv.importer.get_postgres_engine") as engine,
        pytest.raises(ValueError, match=error),
    ):
        import_dataset(sample_dataset)
    engine.assert_not_called()


@pytest.mark.parametrize(
    ("name", "header"),
    [
        (
            "asmr",
            "$Code Evamed$;$Motif de demande$;$Code CIS$;$Code CIP$;$Dénomination spécialité$;"
            "$Date avis définitif$;$ASMR$;$Valeur ASMR$;$Libellé ASMR$ ",
        ),
        (
            "smr",
            "$Code Evamed$;$Motif de demande$;$Code CIS$;$Code CIP$;$Dénomination$;"
            "$Date avis définitif$;$SMR$;$Valeur SMR$;$Libellé SMR$",
        ),
        ("documents_bon_usage", "code CIS;auteur;type de document;date de mise à jour ;titre ;URL;"),
    ],
)
def test_has_published_header_aliases(name, header):
    dataset = load_datasets(Path("data_sources/has.yml"))[name]
    values = [str(index) for index in range(len(dataset.columns))]
    content = header + "\n" + ";".join(values) + (";" if header.endswith(";") else "") + "\n"
    with TestFetchCsv()._mock_urlopen(content, dataset.source.encoding):
        assert fetch_csv(dataset) == [values]


# @pytest.mark.parametrize("retrocession", ["true", "false", ""])
# def test_import_presentation_preserves_published_retrocession(retrocession):
#     dataset = load_datasets(Path("data_sources/ansm.yml"))["presentation"]
#     content = (
#         "cis,cip,cip7,denomination,date_modification,statut_commercialisation,"
#         "date_commercialisation,date_arret_commercialisation,statut,retrocession\n"
#         f"60000229,3400930326237,,4 stylos,2025-11-21T11:09:23,NON_COMMUNIQUEE,,,ACTIVE,{retrocession}\n"
#     )
#     engine_patch, _, connection = TestImportDataset()._mock_engine()
#     with engine_patch, TestFetchCsv()._mock_urlopen(content):
#         assert import_dataset(dataset) == 1
#     cursor = connection.connection.dbapi_connection.cursor.return_value.__enter__.return_value
#     sql, buf = cursor.copy_expert.call_args.args
#     assert sql.endswith("statut, retrocession) FROM STDIN WITH (FORMAT csv)")
#     assert buf.getvalue().endswith(f',"{retrocession}"\n' if retrocession else ",\n")
#     assert dataset.columns[-1].type == "boolean"


def test_import_element_preserves_published_reference_dosage():
    dataset = load_datasets(Path("data_sources/ansm.yml"))["element"]
    content = (
        'cis,numero_element,denomination,ordre,reference_dosage\n60000318,1,comprimé,1,"un comprimé, soit une unité"\n'
    )
    engine_patch, _, connection = TestImportDataset()._mock_engine()
    with engine_patch, TestFetchCsv()._mock_urlopen(content):
        assert import_dataset(dataset) == 1
    cursor = connection.connection.dbapi_connection.cursor.return_value.__enter__.return_value
    sql, buf = cursor.copy_expert.call_args.args
    assert sql.endswith("ordre, reference_dosage) FROM STDIN WITH (FORMAT csv)")
    assert buf.getvalue().endswith(',"un comprimé, soit une unité"\n')


@pytest.mark.parametrize("value", ['"abc"', '{"key": "value"}', "null"])
def test_rejects_non_array_json_before_database_replacement(sample_dataset, value):
    sample_dataset.columns[0].type = "array"
    engine_patch, engine, _ = TestImportDataset()._mock_engine()
    with engine_patch, patch("infomedicament_dataeng.datagouv.importer.fetch_csv", return_value=[[value, "b", "c"]]):
        with pytest.raises(ValueError, match="Expected a JSON array"):
            import_dataset(sample_dataset)
    engine.begin.assert_not_called()


def test_allow_empty_configuration_requires_boolean(tmp_path):
    configuration = (FIXTURES_DIR / "test_datagouv.yml").read_text()
    configuration = configuration.replace("    postgresql_table:", '    allow_empty: "false"\n    postgresql_table:')
    path = tmp_path / "source.yml"
    path.write_text(configuration)
    with pytest.raises(ValueError, match="allow_empty must be a boolean"):
        load_datasets(path)
