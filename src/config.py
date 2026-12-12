import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class SnowflakeConfig:
    account: str = os.getenv("SNOWFLAKE_ACCOUNT", "")
    user: str = os.getenv("SNOWFLAKE_USER", "")
    password: str = os.getenv("SNOWFLAKE_PASSWORD", "")
    warehouse: str = os.getenv("SNOWFLAKE_WAREHOUSE", "SKYPOINTS_WH")
    database: str = os.getenv("SNOWFLAKE_DATABASE", "SKYPOINTS_DB")
    schema: str = os.getenv("SNOWFLAKE_SCHEMA", "SKYPOINTS_SCHEMA")
    role: str = os.getenv("SNOWFLAKE_ROLE", "SKYPOINTS_ETL_ROLE")

    def validate(self) -> None:
        missing = [k for k in ("account", "user", "password") if not getattr(self, k)]
        if missing:
            raise ValueError(f"Missing required Snowflake env vars: {missing}")
