from pathlib import Path
from unittest.mock import MagicMock

import pytest

from ingest import ingest_member_file, stream_hd_rows, stream_xlsx_rows
from validate import VALIDATION_QUERIES

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
SQL_DIR = ROOT_DIR / "sql"


def _find_sample(filename: str) -> Path:
    matches = list(DATA_DIR.rglob(filename))
    if not matches:
        raise FileNotFoundError(f"Sample file {filename} not found under {DATA_DIR}")
    return matches[0]


def test_aus_xlsx_captures_dirty_date_and_null_dob():
    rows = list(stream_xlsx_rows(_find_sample("AUS.xlsx"), "AUS"))
    assert len(rows) == 3
    assert rows[0]["DOB_RAW"] == "NULL"
    assert rows[1]["ENROLLMENT_RAW"] == "2021-13-13"


def test_usa_xlsx_extracts_integer_dates_and_defaults_account_type():
    rows = list(stream_xlsx_rows(_find_sample("USA.xlsx"), "USA"))
    assert len(rows) == 3
    assert rows[0]["ENROLLMENT_RAW"] == "6152022"
    assert rows[0]["ACCOUNT_TYPE"] == "I"


def test_hd_feed_parses_pipe_layout_and_normalizes_countries(tmp_path):
    valid_rows = list(stream_hd_rows(_find_sample("sample_hd.dat")))
    assert len(valid_rows) == 5
    countries = [r["SOURCE_COUNTRY"] for r in valid_rows]
    assert countries == ["USA", "IND", "PHIL", "CAN", "AUS"]

    bad_hd = tmp_path / "bad.dat"
    bad_hd.write_text("|H|Member_Name|Member_Id|\n|D|OnlyOneCol|\n")
    with pytest.raises(ValueError, match="Column count mismatch"):
        list(stream_hd_rows(bad_hd))


def test_ingestion_idempotency_skips_already_loaded_file(tmp_path):
    mock_cursor = MagicMock()
    mock_cursor.fetchone.return_value = (1,)
    loaded = ingest_member_file(mock_cursor, _find_sample("IND.xlsx"), tmp_path)
    assert loaded == 0


def test_sql_scripts_contain_required_business_rules():
    stg_sql = (SQL_DIR / "03_transform_staging.sql").read_text(encoding="utf-8")
    route_sql = (SQL_DIR / "04_route_country_targets.sql").read_text(encoding="utf-8")
    json_sql = (SQL_DIR / "05_flatten_redemptions.sql").read_text(encoding="utf-8")

    assert "DATEDIFF('day', FLIGHT_DATE, CURRENT_DATE()) > 90" in stg_sql
    assert "QUARANTINE_MEMBERS" in stg_sql
    assert "PARTITION BY MEMBER_ID" in route_sql
    assert "DELETE FROM TARGET_MEMBERS_" in route_sql
    assert "LATERAL FLATTEN" in json_sql
    assert len(VALIDATION_QUERIES) == 4
