import csv
import gzip
import hashlib
import uuid
from pathlib import Path

import openpyxl

from logger import get_logger

logger = get_logger(__name__)

CANONICAL_COLS = [
    "MEMBER_ID",
    "MEMBER_NAME",
    "TIER_CODE",
    "DOB_RAW",
    "ENROLLMENT_RAW",
    "FLIGHT_RAW",
    "ACCOUNT_TYPE",
    "AGENT_NAME",
    "STATE",
    "IS_ACTIVE",
    "SOURCE_COUNTRY",
    "SOURCE_FILE",
    "BATCH_ID",
]

HEADER_MAP = {
    "unique id": "MEMBER_ID",
    "id": "MEMBER_ID",
    "member_id": "MEMBER_ID",
    "member name": "MEMBER_NAME",
    "member_name": "MEMBER_NAME",
    "name": "MEMBER_NAME",
    "tier type": "TIER_CODE",
    "tiercode": "TIER_CODE",
    "tier_code": "TIER_CODE",
    "date of birth": "DOB_RAW",
    "dob": "DOB_RAW",
    "date of enrollment": "ENROLLMENT_RAW",
    "enrollmentdate": "ENROLLMENT_RAW",
    "enrollment_date": "ENROLLMENT_RAW",
    "date of flight": "FLIGHT_RAW",
    "flight date": "FLIGHT_RAW",
    "flightdate": "FLIGHT_RAW",
    "last_flight_date": "FLIGHT_RAW",
    "individual or corporate": "ACCOUNT_TYPE",
    "agent_name": "AGENT_NAME",
    "state": "STATE",
    "country": "SOURCE_COUNTRY",
    "is_active": "IS_ACTIVE",
}

COUNTRY_ALIASES = {"AU": "AUS", "PH": "PHIL", "CA": "CAN", "IN": "IND", "US": "USA"}


def normalize_country(code: str) -> str:
    cleaned = code.strip().upper()
    return COUNTRY_ALIASES.get(cleaned, cleaned)


def compute_sha256(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def is_already_loaded(cursor, file_name: str, file_hash: str) -> bool:
    cursor.execute(
        "SELECT 1 FROM PIPELINE_LOAD_AUDIT WHERE FILE_NAME = %s AND FILE_HASH = %s AND STATUS = 'SUCCESS'",
        (file_name, file_hash),
    )
    return cursor.fetchone() is not None


def record_audit(cursor, file_name: str, file_hash: str, feed_type: str, count: int, status: str) -> None:
    cursor.execute(
        """
        MERGE INTO PIPELINE_LOAD_AUDIT t
        USING (SELECT %s AS FILE_NAME, %s AS FILE_HASH) s
        ON t.FILE_NAME = s.FILE_NAME AND t.FILE_HASH = s.FILE_HASH
        WHEN MATCHED THEN UPDATE SET RECORDS_LOADED = %s, STATUS = %s, PROCESSED_AT = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN INSERT (FILE_NAME, FILE_HASH, FEED_TYPE, RECORDS_LOADED, STATUS)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (file_name, file_hash, count, status, file_name, file_hash, feed_type, count, status),
    )


def _format_cell(val) -> str:
    if val is None:
        return ""
    if hasattr(val, "strftime"):
        return val.strftime("%Y-%m-%d")
    return str(val).strip()


def stream_xlsx_rows(path: Path, country: str, batch_id: str = ""):
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    ws = wb.active
    rows = ws.iter_rows(values_only=True)
    raw_headers = next(rows)
    mapped_headers = [HEADER_MAP.get(str(h).strip().lower(), "") for h in raw_headers]

    for row in rows:
        if not any(row):
            continue
        record = {col: "" for col in CANONICAL_COLS}
        record["ACCOUNT_TYPE"] = "I"
        record["IS_ACTIVE"] = "A"
        record["SOURCE_COUNTRY"] = normalize_country(country)
        record["SOURCE_FILE"] = path.name
        record["BATCH_ID"] = batch_id
        for idx, val in enumerate(row):
            target_col = mapped_headers[idx]
            if target_col:
                record[target_col] = _format_cell(val)
        yield record
    wb.close()


def stream_csv_rows(path: Path, country: str, batch_id: str = ""):
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            record = {col: "" for col in CANONICAL_COLS}
            record["ACCOUNT_TYPE"] = "I"
            record["IS_ACTIVE"] = "A"
            record["SOURCE_COUNTRY"] = normalize_country(country)
            record["SOURCE_FILE"] = path.name
            record["BATCH_ID"] = batch_id
            for raw_k, val in row.items():
                target_col = HEADER_MAP.get(raw_k.strip().lower(), "")
                if target_col and val is not None:
                    record[target_col] = val.strip()
            yield record


def stream_hd_rows(path: Path, batch_id: str = ""):
    header_cols: list[str] = []
    with path.open("r", encoding="utf-8") as f:
        for line_no, raw_line in enumerate(f, start=1):
            stripped = raw_line.strip().strip("|")
            if not stripped:
                continue
            parts = [p.strip() for p in stripped.split("|")]
            rec_type = parts[0].upper()

            if rec_type == "H":
                header_cols = [HEADER_MAP.get(col.lower(), "") for col in parts[1:]]
            elif rec_type == "D":
                if not header_cols:
                    raise ValueError(f"Detail record before Header at line {line_no} in {path.name}")
                if len(parts) - 1 != len(header_cols):
                    raise ValueError(
                        f"Column count mismatch at line {line_no} in {path.name}: "
                        f"expected {len(header_cols)}, got {len(parts) - 1}"
                    )
                record = {col: "" for col in CANONICAL_COLS}
                record["ACCOUNT_TYPE"] = "I"
                record["IS_ACTIVE"] = "A"
                record["SOURCE_FILE"] = path.name
                record["BATCH_ID"] = batch_id
                for idx, val in enumerate(parts[1:]):
                    target_col = header_cols[idx]
                    if target_col:
                        record[target_col] = val
                record["SOURCE_COUNTRY"] = normalize_country(record["SOURCE_COUNTRY"])
                yield record


def ingest_member_file(cursor, path: Path, tmp_dir: Path, batch_size: int = 50_000) -> int:
    file_hash = compute_sha256(path)
    if is_already_loaded(cursor, path.name, file_hash):
        logger.info("Skipping already loaded file: %s", path.name)
        return 0

    tmp_dir.mkdir(parents=True, exist_ok=True)
    batch_id = f"{file_hash[:12]}_{uuid.uuid4().hex[:8]}"
    stage_prefix = f"@SKYPOINTS_INT_STAGE/{batch_id}"

    suffix = path.suffix.lower()
    if suffix == ".xlsx":
        row_iter = stream_xlsx_rows(path, path.stem.upper(), batch_id)
    elif suffix == ".csv":
        row_iter = stream_csv_rows(path, path.stem.upper(), batch_id)
    elif suffix == ".dat":
        row_iter = stream_hd_rows(path, batch_id)
    else:
        raise ValueError(f"Unsupported member file format: {path.name}")

    total_rows = 0
    batch_idx = 0
    buffer = []

    def stage_batch(records: list[dict], idx: int) -> None:
        chunk_file = tmp_dir / f"{path.stem}_batch{idx:04d}.csv.gz"
        with gzip.open(chunk_file, "wt", newline="", encoding="utf-8") as gz:
            writer = csv.DictWriter(gz, fieldnames=CANONICAL_COLS)
            writer.writeheader()
            writer.writerows(records)
        cursor.execute(f"PUT file://{chunk_file.resolve().as_posix()} {stage_prefix} OVERWRITE=TRUE")
        chunk_file.unlink(missing_ok=True)
        logger.info("Staged batch %d (%d rows) for %s", idx, len(records), path.name)

    try:
        for rec in row_iter:
            buffer.append(rec)
            total_rows += 1
            if len(buffer) >= batch_size:
                stage_batch(buffer, batch_idx)
                batch_idx += 1
                buffer.clear()

        if buffer:
            stage_batch(buffer, batch_idx)

        cursor.execute(
            f"""
            COPY INTO RAW_MEMBERS_LANDING ({", ".join(CANONICAL_COLS)})
            FROM {stage_prefix}/
            ON_ERROR = 'CONTINUE'
            """
        )
        record_audit(cursor, path.name, file_hash, "MEMBER_FEED", total_rows, "SUCCESS")
        logger.info("Ingested %d total rows across %d batch(es) from %s", total_rows, batch_idx + 1, path.name)
        return total_rows
    except Exception:
        cursor.execute("DELETE FROM RAW_MEMBERS_LANDING WHERE BATCH_ID = %s", (batch_id,))
        raise
    finally:
        cursor.execute(f"REMOVE {stage_prefix}/")


def ingest_json_file(cursor, path: Path) -> int:
    file_hash = compute_sha256(path)
    if is_already_loaded(cursor, path.name, file_hash):
        logger.info("Skipping already loaded JSON feed: %s", path.name)
        return 0

    cursor.execute(f"PUT file://{path.resolve().as_posix()} @REDEMPTION_JSON_STAGE OVERWRITE=TRUE")
    cursor.execute(
        f"""
        COPY INTO RAW_REDEMPTIONS_JSON (RAW_PAYLOAD, SOURCE_FILE)
        FROM (SELECT $1, '{path.name}' FROM @REDEMPTION_JSON_STAGE/{path.name})
        """
    )
    record_audit(cursor, path.name, file_hash, "JSON_FEED", 1, "SUCCESS")
    logger.info("Ingested JSON feed: %s", path.name)
    return 1
