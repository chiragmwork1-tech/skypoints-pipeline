from pathlib import Path

import snowflake.connector

from config import SnowflakeConfig
from ingest import ingest_json_file, ingest_member_file
from logger import get_logger
from validate import run_validations

logger = get_logger(__name__)
ROOT_DIR = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT_DIR / "sql"
DATA_DIR = ROOT_DIR / "data"
TMP_DIR = ROOT_DIR / "tmp_chunks"


def execute_sql_script(cursor, sql_path: Path) -> None:
    logger.info("Executing SQL script: %s", sql_path.name)
    statements = [s.strip() for s in sql_path.read_text(encoding="utf-8").split(";") if s.strip()]
    for stmt in statements:
        cursor.execute(stmt)


def run_pipeline() -> None:
    cfg = SnowflakeConfig()
    cfg.validate()

    conn = snowflake.connector.connect(
        account=cfg.account,
        user=cfg.user,
        password=cfg.password,
        warehouse=cfg.warehouse,
        database=cfg.database,
        schema=cfg.schema,
        role=cfg.role,
        enable_server_session_keep_alive_auto_detection=True,
    )
    try:
        with conn.cursor() as cur:
            execute_sql_script(cur, SQL_DIR / "01_ddl_raw_and_quarantine.sql")
            execute_sql_script(cur, SQL_DIR / "02_ddl_staging_and_targets.sql")

            member_files = sorted(
                p for p in DATA_DIR.rglob("*") if p.is_file() and p.suffix.lower() in {".xlsx", ".csv", ".dat"}
            )
            for member_file in member_files:
                ingest_member_file(cur, member_file, TMP_DIR)

            for json_file in sorted(DATA_DIR.rglob("*.json")):
                ingest_json_file(cur, json_file)

            execute_sql_script(cur, SQL_DIR / "03_transform_staging.sql")
            execute_sql_script(cur, SQL_DIR / "04_route_country_targets.sql")
            execute_sql_script(cur, SQL_DIR / "05_flatten_redemptions.sql")

            run_validations(cur)
        logger.info("Pipeline completed successfully.")
    finally:
        conn.close()


if __name__ == "__main__":
    run_pipeline()
