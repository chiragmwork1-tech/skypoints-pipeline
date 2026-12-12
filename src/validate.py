from logger import get_logger

logger = get_logger(__name__)

VALIDATION_QUERIES = {
    "mandatory_fields_null": """
        SELECT COUNT(*) FROM STG_MEMBERS
        WHERE MEMBER_ID IS NULL OR MEMBER_NAME IS NULL OR TIER_CODE IS NULL
           OR ENROLLMENT_DATE IS NULL OR FLIGHT_DATE IS NULL OR SOURCE_COUNTRY IS NULL
    """,
    "duplicate_member_across_targets": """
        SELECT COUNT(*) FROM (
            SELECT MEMBER_ID FROM (
                SELECT MEMBER_ID FROM TARGET_MEMBERS_IND
                UNION ALL SELECT MEMBER_ID FROM TARGET_MEMBERS_USA
                UNION ALL SELECT MEMBER_ID FROM TARGET_MEMBERS_AUS
                UNION ALL SELECT MEMBER_ID FROM TARGET_MEMBERS_PHIL
                UNION ALL SELECT MEMBER_ID FROM TARGET_MEMBERS_CAN
            )
            GROUP BY MEMBER_ID HAVING COUNT(*) > 1
        )
    """,
    "duplicate_redemption_txn_id": """
        SELECT COUNT(*) FROM (
            SELECT TXN_ID FROM REDEMPTIONS_FACT GROUP BY TXN_ID HAVING COUNT(*) > 1
        )
    """,
    "invalid_age_or_stale_flag": """
        SELECT COUNT(*) FROM STG_MEMBERS
        WHERE STALE_MEMBER IS NULL OR (AGE IS NOT NULL AND (AGE < 0 OR AGE > 120))
    """,
}


def run_validations(cursor) -> None:
    for check_name, query in VALIDATION_QUERIES.items():
        cursor.execute(query)
        failures = cursor.fetchone()[0]
        if failures > 0:
            raise AssertionError(f"Data quality check failed [{check_name}]: {failures} bad rows")
        logger.info("DQ check passed: %s", check_name)

    cursor.execute("SELECT ERROR_REASON, COUNT(*) FROM QUARANTINE_MEMBERS GROUP BY ERROR_REASON")
    quarantined = cursor.fetchall()
    logger.info("Quarantine summary: %s", quarantined)
