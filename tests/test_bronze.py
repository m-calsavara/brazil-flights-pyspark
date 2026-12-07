import pytest

from flights.bronze import list_csv_files, read_vra_file, ref_month_from_file
from flights.columns import normalize_name


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("Sigla ICAO Empresa Aérea", "sigla_icao_empresa_aerea"),
        ("﻿ICAO Empresa Aérea", "icao_empresa_aerea"),
        ("Código Autorização (DI)", "codigo_autorizacao_di"),
        ("Situação Voo", "situacao_voo"),
    ],
)
def test_normalize_name(raw, expected):
    assert normalize_name(raw) == expected


@pytest.mark.parametrize(
    "path, expected",
    [
        ("data/raw/vra/VRA_2026_09.csv", "2026-09"),
        ("gs://bucket/raw/vra/VRA_2026_9.csv", "2026-09"),
        ("VRA_20269.csv", "2026-09"),
        ("VRA_2025_12.csv", "2025-12"),
    ],
)
def test_ref_month_from_file(path, expected):
    assert ref_month_from_file(path) == expected


def test_ref_month_from_invalid_file():
    with pytest.raises(ValueError):
        ref_month_from_file("flights.csv")


def test_read_file_skips_preamble_and_bom(spark, fixtures):
    df = read_vra_file(spark, str(fixtures / "VRA_2026_09.csv"))
    assert df.count() == 6  # 6 data rows; the "Atualizado em" line and the header are excluded
    assert "icao_empresa_aerea" in df.columns  # BOM removed from the first column name
    assert {r.ref_month for r in df.select("ref_month").collect()} == {"2026-09"}


def test_list_csv_files(spark, fixtures):
    files = list_csv_files(spark, str(fixtures))
    assert len(files) == 3
    assert all(f.endswith(".csv") for f in files)


def test_list_csv_files_missing_folder(spark, tmp_path):
    assert list_csv_files(spark, str(tmp_path / "does_not_exist")) == []
