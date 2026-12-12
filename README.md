# SkyPoints Data Engineering Pipeline (`skypoints-etl-pipeline`)

## Overview
**SkyPoints ETL Pipeline** is an incremental, idempotent, production-grade data engineering solution built with **Python** and **Snowflake**. It ingests heterogeneous daily member profile feeds (`.xlsx`, `.csv`, and pipe-delimited Header/Detail `.dat` files) alongside semi-structured partner airline redemption JSON feeds into `SKYPOINTS_DB.SKYPOINTS_SCHEMA`.

The pipeline standardizes diverse source schemas, isolates malformed records into a quarantine table without aborting valid batches, computes derived member attributes (`AGE` and `STALE_MEMBER`), resolves cross-country member relocations using a **latest-record-wins** rule, and flattens nested redemption transactions into a queryable star-schema view.

---

## Key Engineering Features & How It Works

### 1. Scalable Micro-Batch Ingestion (`src/ingest.py`)
* **Constant Memory Footprint:** Reads `.xlsx` files using `openpyxl(..., read_only=True)`, `.csv` files via `csv.DictReader`, and pipe-delimited `H/D` feeds line-by-line so multi-gigabyte files never exhaust Python memory.
* **Parallel Snowflake Bulk Loading:** Streams normalized records into `50,000`-row compressed `.csv.gz` micro-batches, uploads them to `@SKYPOINTS_INT_STAGE/<batch_id>/` via `PUT`, and executes a single parallel `COPY INTO RAW_MEMBERS_LANDING` command across Snowflake compute threads.
* **Atomic Batch Rollback:** Every ingested batch is tagged with a unique `BATCH_ID`. If a file fails validation mid-stream, any rows associated with that `BATCH_ID` are deleted and temporary stage files are purged automatically.

### 2. End-to-End Idempotency & Incremental Processing
* **File-Level Deduplication (`PIPELINE_LOAD_AUDIT`):** Computes a `SHA-256` checksum for every incoming file. Re-running the pipeline skips already-processed files automatically unless file contents change.
* **Watermark-Driven Staging (`sql/03_transform_staging.sql`):** Tracks `MAX(UPDATED_AT)` in `STG_MEMBERS` to process only newly landed rows (`WHERE LOAD_TS > $LAST_STG_TS`) and upserts via deterministic `MERGE` statements.

### 3. Data Quality & Quarantine Isolation (`QUARANTINE_MEMBERS`)
* Raw landing columns are stored as `VARCHAR` so dirty source records never crash ingestion.
* During staging transformation, rows failing validation are routed to `QUARANTINE_MEMBERS` with an explicit `ERROR_REASON`:
  * `MISSING_MEMBER_ID` / `MISSING_MEMBER_NAME`
  * `INVALID_TIER_CODE` (enforces `PLT`, `GLD`, `SLV`)
  * `UNSUPPORTED_COUNTRY` (enforces `IND`, `USA`, `AUS`, `PHIL`, `CAN`)
  * `INVALID_ENROLLMENT_DATE` / `INVALID_FLIGHT_DATE` / `INVALID_DOB_FORMAT` (e.g., catches `2021-13-13` in `AUS.xlsx`)
  * `FLIGHT_BEFORE_ENROLLMENT`

### 4. Derived Metrics & Cross-Country Routing (`sql/03` & `sql/04`)
* **Derived Columns:**
  * `AGE`: Exact age in years calculated from `DOB` relative to `CURRENT_DATE()`.
  * `STALE_MEMBER`: Boolean flag set to `TRUE` when `DATEDIFF('day', FLIGHT_DATE, CURRENT_DATE()) > 90`.
* **Latest-Record-Wins Country Routing:** Deduplicates members globally using `ROW_NUMBER() OVER (PARTITION BY MEMBER_ID ORDER BY FLIGHT_DATE DESC, ENROLLMENT_DATE DESC, UPDATED_AT DESC) = 1`. When a member moves to a new country, `MERGE` upserts them into their new country table (`TARGET_MEMBERS_IND`, `USA`, `AUS`, `PHIL`, `CAN`) and `DELETE` removes their stale record from previous country tables.

### 5. Semi-Structured JSON Flattening (`sql/05_flatten_redemptions.sql`)
* Loads daily partner JSON feeds into a `VARIANT` column (`RAW_REDEMPTIONS_JSON`).
* Explodes nested `redemptions[]` arrays via `LATERAL FLATTEN(input => RAW_PAYLOAD:redemptions)` and merges transactions into `REDEMPTIONS_FACT` keyed on `TXN_ID`.
* Exposes `VW_MEMBER_REDEMPTIONS`, joining flattened redemption transactions back to active member profiles across all country target tables on `MEMBER_ID`.

### 6. Billions-Scale Readiness
* **Table Clustering:** `STG_MEMBERS` (`CLUSTER BY (SOURCE_COUNTRY, MEMBER_ID)`) and `REDEMPTIONS_FACT` (`CLUSTER BY (MEMBER_ID, TXN_DATE)`) minimize micro-partition scans at billion-row scale.
* **Snowpipe-Compatible Stages:** Internal stages (`@SKYPOINTS_INT_STAGE`, `@REDEMPTION_JSON_STAGE`) and `COPY INTO` patterns translate directly to continuous auto-ingest Snowpipe pipelines.

---

## System Architecture

```text
+-----------------------------------------------------------------------------------+
|                                 SOURCE FEEDS                                      |
|  [AUS.xlsx]    [IND.xlsx]    [USA.xlsx]    [sample_hd.dat]    [redemptions.json]  |
+-------+-------------+-------------+---------------+-------------------+-----------+
        |             |             |               |                   |
        +------+------+------+------+-------+-------+                   |
               |                                                        |
               v                                                        v
+-----------------------------------+                     +-------------------------+
|  PYTHON STREAMING INGESTOR        |                     | SNOWFLAKE INTERNAL      |
|  - Schema & country harmonizer    |                     | STAGE                   |
|  - SHA-256 audit check            |                     | (@REDEMPTION_JSON_STAGE)|
|  - 50k-row .csv.gz micro-batches  |                     +------------+------------+
+--------------+--------------------+                                  |
               | PUT + Parallel COPY INTO                              | COPY INTO (VARIANT)
               v                                                       v
+-----------------------------------------------------------------------------------+
|                         LAYER 1: RAW LANDING (SKYPOINTS_SCHEMA)                   |
|  [RAW_MEMBERS_LANDING]  (VARCHAR cols + BATCH_ID + LOAD_TS)                       |
|  [RAW_REDEMPTIONS_JSON] (RAW_PAYLOAD VARIANT + SOURCE_FILE + LOAD_TS)             |
|  [PIPELINE_LOAD_AUDIT]  (FILE_NAME + FILE_HASH SHA-256 checkpoint)                |
+--------------+-------------------------------------------------------+------------+
               |                                                       |
               | Incremental Watermark & Date/Rule Validation          | LATERAL FLATTEN
               +---------------------------+                           |
               | (Invalid Rows)            | (Valid Rows)              |
               v                           v                           v
+------------------------------+  +-------------------------+  +--------------------+
|     QUARANTINE / DLQ         |  |    LAYER 2: STAGING     |  |  REDEMPTIONS_FACT  |
|  [QUARANTINE_MEMBERS]        |  |  [STG_MEMBERS]          |  |  (TXN_ID, PARTNER, |
|  - Captures bad dates        |  |  - Typed dates          |  |   MILES_REDEEMED,  |
|    ('2021-13-13'), bad tiers |  |  - AGE (from DOB)       |  |   STATUS)          |
|  - Logs ERROR_REASON         |  |  - STALE_MEMBER (>90d)  |  +---------+----------+
+------------------------------+  +------------+------------+            |
                                               |                         |
                          Latest Record Wins   |                         | Left Join on
                          (QUALIFY ROW_NUMBER) |                         | MEMBER_ID
                                               v                         |
+------------------------------------------------------------------------+----------+
|                    LAYER 3: CURATED TARGETS & REPORTING VIEW                      |
|                                                                                   |
|  [TARGET_MEMBERS_IND]  [TARGET_MEMBERS_USA]  [TARGET_MEMBERS_AUS]                 |
|  [TARGET_MEMBERS_PHIL] [TARGET_MEMBERS_CAN]                                       |
|                                      |                                            |
|                                      v                                            |
|                         [VW_MEMBER_REDEMPTIONS]                                   |
+-----------------------------------------------------------------------------------+

# Install locked dependencies into .venv using uv
uv sync

Run Code Linter & Automated Tests
# Check code formatting and import sorting
uv run ruff check src tests

# Run unit and business-logic tests
uv run pytest -v

Execute the End-to-End Pipeline

# Run 1: Initial full load (creates tables, ingests all 5 feeds, transforms, routes & validates)
uv run python src/pipeline.py

# Run 2: Verify idempotency (skips already-loaded SHA-256 files, zero duplicate rows)
uv run python src/pipeline.py
