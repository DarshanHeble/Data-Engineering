"""
============================================
ETL Pipeline: Retail Sales (Domain 9)
Student: Darshan Hebe
Roll Number: 2547119
Course: Data Engineering (MCA506-4)
CHRIST (Deemed to be University), Bangalore
============================================

This DAG implements an end-to-end ETL pipeline for
retail sales data from BigMart stores across India.
It extracts data from CSV, applies domain-specific
transformations, and loads analytics-ready reporting
tables into MySQL.
"""

from datetime import datetime, timedelta
import io
import logging
import pandas as pd
from sqlalchemy import create_engine, text

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.hooks.base import BaseHook

# ============================================
# Default Arguments
# ============================================
default_args = {
    "owner": "2547119",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

# ============================================
# Constants
# ============================================
CSV_PATH = "/home/darshan/Work/github/Data Engineering/CIA 1 B/data/domain_9_retail_sales.csv"
ROLL_NUMBER = "2547119"


# ============================================
# Helper Functions
# ============================================
def get_engine():
    """
    Creates a SQLAlchemy engine using the Airflow
    'mysql_default' connection configured in the UI.
    """
    conn = BaseHook.get_connection("mysql_default")
    url = (
        f"mysql+pymysql://{conn.login}:{conn.password}"
        f"@{conn.host}:{conn.port}/{conn.schema}"
    )
    return create_engine(url)


def on_success_callback(context):
    """Callback function executed when the DAG succeeds."""
    logging.info(
        "✅ DAG %s completed successfully at %s",
        context["dag"].dag_id,
        datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    )


def on_failure_callback(context):
    """Callback function executed when a task fails."""
    logging.error(
        "❌ Task %s in DAG %s failed. Exception: %s",
        context["task_instance"].task_id,
        context["dag"].dag_id,
        context.get("exception", "Unknown"),
    )


# ============================================
# Task 1: Extract CSV
# ============================================
def extract_csv(**context):
    """
    Extract retail sales data from the CSV file.
    Reads the domain-specific dataset and logs the
    row count. Pushes row count to XCom for
    downstream tasks.
    """
    logging.info("=" * 50)
    logging.info("TASK: Extract CSV - Starting")
    logging.info("=" * 50)

    df = pd.read_csv(CSV_PATH)

    logging.info("CSV file loaded: %s", CSV_PATH)
    logging.info("Rows extracted: %d", len(df))
    logging.info("Columns: %s", list(df.columns))
    logging.info("Data types:\n%s", df.dtypes.to_string())

    # Push row count via XCom
    context["ti"].xcom_push(key="raw_row_count", value=len(df))
    context["ti"].xcom_push(key="column_count", value=len(df.columns))

    logging.info("✅ CSV extraction completed successfully")
    return "CSV Extract Successful"


# ============================================
# Task 2: Extract MySQL (Connectivity Check)
# ============================================
def extract_mysql(**context):
    """
    Verify MySQL database connectivity and ensure
    the required schemas (raw, staging, reporting)
    exist. This acts as a pre-flight check before
    the Load phase.
    """
    logging.info("=" * 50)
    logging.info("TASK: Extract MySQL - Starting")
    logging.info("=" * 50)

    engine = get_engine()

    with engine.connect() as con:
        # Basic connectivity test
        result = con.execute(text("SELECT 1"))
        logging.info("MySQL connectivity: OK (SELECT 1 = %s)", result.scalar())

        # Check that required schemas exist
        schemas = con.execute(
            text("SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA "
                 "WHERE SCHEMA_NAME IN ('raw', 'staging', 'reporting')")
        ).fetchall()
        schema_names = [row[0] for row in schemas]
        logging.info("Available schemas: %s", schema_names)

        if len(schema_names) < 3:
            missing = set(["raw", "staging", "reporting"]) - set(schema_names)
            logging.warning("Missing schemas: %s", missing)

    context["ti"].xcom_push(key="mysql_status", value="Connected")
    context["ti"].xcom_push(key="schemas_found", value=schema_names)

    logging.info("✅ MySQL extraction/connectivity check completed")
    return "MySQL Connected"


# ============================================
# Task 3: Transform Data
# ============================================
def transform_data(**context):
    """
    Clean and transform retail sales data with
    domain-specific business rules:

    1. Remove test/dummy records (customer_id contains 'TEST')
    2. Handle missing customer_id → 'WALK_IN'
    3. Handle missing product_id → 'UNKNOWN'
    4. Handle missing quantity → fill with 1 (minimum order)
    5. Fix negative discount_amt → replace with 0
    6. Compute total_amount = quantity × unit_price
    7. Compute net_amount = total_amount - discount_amt
    8. Compute discount_pct = (discount_amt / total_amount) × 100
    9. Standardize text fields (category, brand)
    10. Parse sale_date to datetime format
    """
    logging.info("=" * 50)
    logging.info("TASK: Transform Data - Starting")
    logging.info("=" * 50)

    df = pd.read_csv(CSV_PATH)
    initial_rows = len(df)
    logging.info("Initial row count: %d", initial_rows)

    # -----------------------------------------
    # Step 1: Remove test/dummy records
    # -----------------------------------------
    test_mask = df["customer_id"].astype(str).str.contains("TEST", na=False)
    test_count = test_mask.sum()
    df = df[~test_mask].copy()
    logging.info(
        "Removed %d test records (TEST customer IDs). "
        "Remaining rows: %d",
        test_count,
        len(df),
    )

    # -----------------------------------------
    # Step 2: Handle missing customer_id
    # -----------------------------------------
    missing_cust = df["customer_id"].isna().sum()
    df["customer_id"] = df["customer_id"].fillna("WALK_IN")
    logging.info(
        "Filled %d missing customer_id values with 'WALK_IN'",
        missing_cust,
    )

    # -----------------------------------------
    # Step 3: Handle missing product_id
    # -----------------------------------------
    missing_prod = df["product_id"].isna().sum()
    df["product_id"] = df["product_id"].fillna("UNKNOWN")
    logging.info(
        "Filled %d missing product_id values with 'UNKNOWN'",
        missing_prod,
    )

    # -----------------------------------------
    # Step 4: Handle missing quantity
    # -----------------------------------------
    missing_qty = df["quantity"].isna().sum()
    df["quantity"] = df["quantity"].fillna(1)
    df["quantity"] = df["quantity"].astype(int)
    logging.info(
        "Filled %d missing quantity values with 1 (minimum order)",
        missing_qty,
    )

    # -----------------------------------------
    # Step 5: Fix negative discount_amt
    # -----------------------------------------
    negative_disc = (df["discount_amt"] < 0).sum()
    df.loc[df["discount_amt"] < 0, "discount_amt"] = 0
    logging.info(
        "Fixed %d negative discount_amt values (set to 0)",
        negative_disc,
    )

    # -----------------------------------------
    # Step 6: Compute total_amount
    # -----------------------------------------
    df["total_amount"] = df["quantity"] * df["unit_price"]
    logging.info("Computed total_amount = quantity × unit_price")

    # -----------------------------------------
    # Step 7: Compute net_amount
    # -----------------------------------------
    df["net_amount"] = df["total_amount"] - df["discount_amt"]
    logging.info("Computed net_amount = total_amount - discount_amt")

    # -----------------------------------------
    # Step 8: Compute discount_pct
    # -----------------------------------------
    df["discount_pct"] = round(
        (df["discount_amt"] / df["total_amount"]) * 100, 2
    )
    df["discount_pct"] = df["discount_pct"].fillna(0)
    logging.info("Computed discount_pct = (discount_amt / total_amount) × 100")

    # -----------------------------------------
    # Step 9: Standardize text fields
    # -----------------------------------------
    df["category"] = df["category"].str.title()
    df["brand"] = df["brand"].str.upper()
    df["product_name"] = df["product_name"].str.strip()
    df["store_name"] = df["store_name"].str.strip()
    df["city"] = df["city"].str.title()
    df["region"] = df["region"].str.title()
    df["payment_mode"] = df["payment_mode"].str.upper()
    logging.info("Standardized text fields (category, brand, city, etc.)")

    # -----------------------------------------
    # Step 10: Parse dates
    # -----------------------------------------
    df["sale_date"] = pd.to_datetime(df["sale_date"])
    df["sale_month"] = df["sale_date"].dt.month_name()
    df["sale_day"] = df["sale_date"].dt.day_name()
    logging.info("Parsed sale_date to datetime, extracted month and day names")

    # -----------------------------------------
    # Summary
    # -----------------------------------------
    final_rows = len(df)
    logging.info("=" * 50)
    logging.info("TRANSFORMATION SUMMARY")
    logging.info("  Initial rows    : %d", initial_rows)
    logging.info("  Test rows removed: %d", test_count)
    logging.info("  Final rows      : %d", final_rows)
    logging.info("  Columns added   : total_amount, net_amount, discount_pct, sale_month, sale_day")
    logging.info("=" * 50)

    # Push to XCom
    context["ti"].xcom_push(key="transformed_rows", value=final_rows)
    context["ti"].xcom_push(key="test_rows_removed", value=int(test_count))
    context["ti"].xcom_push(key="data", value=df.to_json())

    logging.info("✅ Data transformation completed successfully")
    return "Transformation Complete"


# ============================================
# Task 4: Check Data Quality (Branch)
# ============================================
def check_data_quality(**context):
    """
    Branch operator to check if transformed data
    meets quality thresholds before loading.
    Routes to 'load_reporting' if data is valid,
    or 'notify_completion' if data is empty/invalid.
    """
    transformed_rows = context["ti"].xcom_pull(
        task_ids="transform_data", key="transformed_rows"
    )

    logging.info("Data quality check: %d transformed rows", transformed_rows)

    if transformed_rows and transformed_rows > 0:
        logging.info("✅ Data quality passed — proceeding to load")
        return "load_reporting"
    else:
        logging.warning("⚠️ No data to load — skipping to notification")
        return "notify_completion"


# ============================================
# Task 5: Load Reporting
# ============================================
def load_reporting(**context):
    """
    Load transformed retail sales data into MySQL
    across three layers:

    1. RAW layer (raw.retail_raw) — cleaned source data
    2. STAGING layer (staging.retail_staging) — enriched
       data with computed columns
    3. REPORTING layer (reporting.category_sales_report) —
       aggregated KPIs by product category
    """
    logging.info("=" * 50)
    logging.info("TASK: Load Reporting - Starting")
    logging.info("=" * 50)

    engine = get_engine()

    # Pull transformed data from XCom
    json_data = context["ti"].xcom_pull(
        task_ids="transform_data", key="data"
    )
    df = pd.read_json(io.StringIO(json_data))

    # -------------------------------------------
    # RAW LAYER
    # -------------------------------------------
    raw_columns = [
        "sale_id", "store_id", "store_name", "cashier_id",
        "customer_id", "product_id", "product_name", "category",
        "brand", "quantity", "unit_price", "discount_amt",
        "sale_date", "sale_time", "payment_mode", "city", "region",
    ]
    raw_df = df[raw_columns].copy()
    raw_df.to_sql(
        "retail_raw",
        engine,
        schema="raw",
        if_exists="replace",
        index=False,
    )
    logging.info(
        "✅ RAW layer loaded: %d rows → raw.retail_raw",
        len(raw_df),
    )

    # -------------------------------------------
    # STAGING LAYER
    # -------------------------------------------
    staging_columns = [
        "sale_id", "store_id", "store_name", "cashier_id",
        "customer_id", "product_id", "product_name", "category",
        "brand", "quantity", "unit_price", "discount_amt",
        "total_amount", "net_amount", "discount_pct",
        "sale_date", "sale_time", "sale_month", "sale_day",
        "payment_mode", "city", "region",
    ]
    staging_df = df[staging_columns].copy()
    staging_df.to_sql(
        "retail_staging",
        engine,
        schema="staging",
        if_exists="replace",
        index=False,
    )
    logging.info(
        "✅ STAGING layer loaded: %d rows → staging.retail_staging",
        len(staging_df),
    )

    # -------------------------------------------
    # REPORTING LAYER — Category Sales Report
    # -------------------------------------------
    report_df = (
        staging_df.groupby("category")
        .agg(
            total_sales_count=("sale_id", "count"),
            total_quantity_sold=("quantity", "sum"),
            total_revenue=("net_amount", "sum"),
            average_order_value=("net_amount", "mean"),
            average_discount_pct=("discount_pct", "mean"),
        )
        .reset_index()
    )
    report_df["total_revenue"] = report_df["total_revenue"].round(2)
    report_df["average_order_value"] = report_df["average_order_value"].round(2)
    report_df["average_discount_pct"] = report_df["average_discount_pct"].round(2)

    report_df.to_sql(
        "category_sales_report",
        engine,
        schema="reporting",
        if_exists="replace",
        index=False,
    )
    logging.info(
        "✅ REPORTING layer loaded: %d rows → reporting.category_sales_report",
        len(report_df),
    )

    # -------------------------------------------
    # REPORTING LAYER — Store Performance Report
    # -------------------------------------------
    store_report_df = (
        staging_df.groupby(["store_id", "store_name", "city", "region"])
        .agg(
            total_transactions=("sale_id", "count"),
            total_revenue=("net_amount", "sum"),
            total_quantity=("quantity", "sum"),
            avg_transaction_value=("net_amount", "mean"),
        )
        .reset_index()
    )
    store_report_df["total_revenue"] = store_report_df["total_revenue"].round(2)
    store_report_df["avg_transaction_value"] = store_report_df["avg_transaction_value"].round(2)

    store_report_df.to_sql(
        "store_performance_report",
        engine,
        schema="reporting",
        if_exists="replace",
        index=False,
    )
    logging.info(
        "✅ REPORTING layer loaded: %d rows → reporting.store_performance_report",
        len(store_report_df),
    )

    # Push report counts via XCom
    context["ti"].xcom_push(key="report_rows", value=len(report_df))
    context["ti"].xcom_push(key="store_report_rows", value=len(store_report_df))
    context["ti"].xcom_push(key="raw_rows", value=len(raw_df))
    context["ti"].xcom_push(key="staging_rows", value=len(staging_df))

    logging.info("✅ All layers loaded successfully")
    return "Load Successful"


# ============================================
# Task 6: Notify Completion
# ============================================
def notify_completion(**context):
    """
    Final notification task that logs a summary
    of the entire ETL pipeline execution.
    Pulls XCom values from all upstream tasks
    to create a comprehensive completion report.
    """
    logging.info("=" * 50)
    logging.info("TASK: Notify Completion - Starting")
    logging.info("=" * 50)

    # Pull XCom values
    raw_row_count = context["ti"].xcom_pull(
        task_ids="extract_csv", key="raw_row_count"
    )
    transformed_rows = context["ti"].xcom_pull(
        task_ids="transform_data", key="transformed_rows"
    )
    test_removed = context["ti"].xcom_pull(
        task_ids="transform_data", key="test_rows_removed"
    )
    report_rows = context["ti"].xcom_pull(
        task_ids="load_reporting", key="report_rows"
    )
    store_report_rows = context["ti"].xcom_pull(
        task_ids="load_reporting", key="store_report_rows"
    )

    logging.info("=" * 50)
    logging.info("   RETAIL SALES ETL PIPELINE — SUMMARY")
    logging.info("   Roll Number: %s", ROLL_NUMBER)
    logging.info("=" * 50)
    logging.info("   Raw rows extracted     : %s", raw_row_count)
    logging.info("   Test rows removed      : %s", test_removed)
    logging.info("   Transformed rows       : %s", transformed_rows)
    logging.info("   Category report rows   : %s", report_rows)
    logging.info("   Store report rows      : %s", store_report_rows)
    logging.info("=" * 50)
    logging.info("   ✅ ETL Pipeline Completed Successfully!")
    logging.info("=" * 50)

    print("=" * 50)
    print("  Retail Sales ETL Completed Successfully")
    print(f"  Roll Number: {ROLL_NUMBER}")
    print(f"  Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 50)

    return "Success"


# ============================================
# DAG Definition
# ============================================
with DAG(
    dag_id="etl_retail_2547119",
    default_args=default_args,
    description="Retail Sales ETL Pipeline — Darshan Hebe (2547119)",
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",  # Daily at 6 AM
    catchup=False,
    tags=["Retail", "ETL", "2547119"],
    on_success_callback=on_success_callback,
    on_failure_callback=on_failure_callback,
    doc_md="""
    ## Retail Sales ETL Pipeline
    **Student**: Darshan Hebe (2547119)
    **Domain**: Retail Sales (Domain 9)
    **Course**: Data Engineering (MCA506-4)

    ### Pipeline Architecture
    ```
    [extract_csv] ──┐
                    ├──► [transform_data] ──► [check_quality] ──► [load_reporting] ──► [notify_completion]
    [extract_mysql] ┘
    ```

    ### Description
    This pipeline extracts retail sales data from BigMart stores,
    applies domain-specific transformations (cleaning, enrichment,
    KPI computation), and loads analytics-ready reports into MySQL.
    """,
) as dag:

    # -----------------------------------------
    # Task 1: Extract CSV
    # -----------------------------------------
    extract_csv_task = PythonOperator(
        task_id="extract_csv",
        python_callable=extract_csv,
        doc_md="""
        ## Extract CSV
        Reads the Retail Sales CSV file from the data volume.
        - Source: `/home/darshan/Work/github/Data Engineering/CIA 1 B/data/domain_9_retail_sales.csv`
        - Logs row count and column details
        - Pushes `raw_row_count` to XCom
        """,
    )

    # -----------------------------------------
    # Task 2: Extract MySQL (Connectivity Check)
    # -----------------------------------------
    extract_mysql_task = PythonOperator(
        task_id="extract_mysql",
        python_callable=extract_mysql,
        doc_md="""
        ## Extract MySQL
        Verifies MySQL database connectivity and schema availability.
        - Tests connection with `SELECT 1`
        - Checks for raw, staging, reporting schemas
        - Pushes `mysql_status` to XCom
        """,
    )

    # -----------------------------------------
    # Task 3: Transform Data
    # -----------------------------------------
    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
        doc_md="""
        ## Transform Data
        Applies retail-specific business rules:
        1. Removes test records (TEST customer IDs)
        2. Fills missing customer_id with 'WALK_IN'
        3. Fills missing product_id with 'UNKNOWN'
        4. Fills missing quantity with 1
        5. Fixes negative discount amounts
        6. Computes total_amount, net_amount, discount_pct
        7. Standardizes text fields
        8. Parses dates and extracts month/day
        """,
    )

    # -----------------------------------------
    # Task 4: Check Data Quality (Branch)
    # -----------------------------------------
    check_quality_task = BranchPythonOperator(
        task_id="check_data_quality",
        python_callable=check_data_quality,
        doc_md="""
        ## Check Data Quality
        BranchPythonOperator that validates transformed data.
        - If rows > 0 → routes to `load_reporting`
        - If rows = 0 → routes to `notify_completion`
        """,
    )

    # -----------------------------------------
    # Task 5: Load Reporting
    # -----------------------------------------
    load_task = PythonOperator(
        task_id="load_reporting",
        python_callable=load_reporting,
        doc_md="""
        ## Load Reporting
        Loads data into three MySQL layers:
        1. **Raw** (`raw.retail_raw`) — cleaned source data
        2. **Staging** (`staging.retail_staging`) — enriched data
        3. **Reporting** (`reporting.category_sales_report`) — category KPIs
        4. **Reporting** (`reporting.store_performance_report`) — store KPIs
        """,
    )

    # -----------------------------------------
    # Task 6: Notify Completion
    # -----------------------------------------
    notify_task = PythonOperator(
        task_id="notify_completion",
        python_callable=notify_completion,
        trigger_rule="none_failed_min_one_success",
        doc_md="""
        ## Notify Completion
        Logs a comprehensive summary of the ETL run:
        - Raw rows extracted
        - Test rows removed
        - Transformed rows
        - Report rows loaded
        """,
    )

    # -----------------------------------------
    # Task Dependencies
    # -----------------------------------------
    [extract_csv_task, extract_mysql_task] >> transform_task >> check_quality_task
    check_quality_task >> load_task >> notify_task
    check_quality_task >> notify_task
