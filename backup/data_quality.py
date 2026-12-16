
"""
Northwind Data Quality Check Module
------------------------------------
Read-only quality checks for Oracle staging tables.

Checks:
1. Null Check
2. Duplicate Check
3. Whitespace Check
4. Referential Integrity Check
5. Business Rule Check

Output:
- Overall Summary
- Summary by Check
- DQC Detail
- DQC Issues

The module does not modify staging data.
"""

import pandas as pd

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.storagelevel import StorageLevel

from config.settings import (
    JDBC_URL,
    JDBC_DRIVER,
    JDBC_JAR,
    STAGING_SCHEMA,
    SPARK_APP_NAME,
    DQC_REPORT_PATH,
    get_jdbc_properties,
)

from config.logging_config import get_logger


logger = get_logger("data_quality")


# ==========================================================
# 1. TABLE MAPPING
# ==========================================================

STAGING_TABLES = {
    "CATEGORIES": "STG_SPARK_CATEGORIES",
    "CUSTOMERS": "STG_SPARK_CUSTOMERS",
    "EMPLOYEES": "STG_SPARK_EMPLOYEES",
    "ORDERS": "STG_SPARK_ORDERS",
    "ORDER_DETAILS": "STG_SPARK_ORDER_DETAILS",
    "PRODUCTS": "STG_SPARK_PRODUCTS",
    "SHIPPERS": "STG_SPARK_SHIPPERS",
    "SUPPLIERS": "STG_SPARK_SUPPLIERS",
}


# ==========================================================
# 2. REQUIRED COLUMNS FOR NULL CHECK
# ==========================================================

REQUIRED_COLUMNS = {
    "CATEGORIES": [
        "CATEGORY_ID",
        "CATEGORY_NAME",
    ],
    "CUSTOMERS": [
        "CUSTOMER_ID",
        "CUSTOMER_CODE",
        "COMPANY_NAME",
    ],
    "EMPLOYEES": [
        "EMPLOYEE_ID",
        "LASTNAME",
        "FIRSTNAME",
    ],
    "ORDERS": [
        "ORDER_ID",
        "CUSTOMER_ID",
        "EMPLOYEE_ID",
        "ORDER_DATE",
    ],
    "ORDER_DETAILS": [
        "ORDER_ID",
        "PRODUCT_ID",
        "UNIT_PRICE",
        "QUANTITY",
        "DISCOUNT",
    ],
    "PRODUCTS": [
        "PRODUCT_ID",
        "PRODUCT_NAME",
        "SUPPLIER_ID",
        "CATEGORY_ID",
        "UNIT_PRICE",
        "DISCONTINUED",
    ],
    "SHIPPERS": [
        "SHIPPER_ID",
        "COMPANY_NAME",
    ],
    "SUPPLIERS": [
        "SUPPLIER_ID",
        "COMPANY_NAME",
    ],
}


# ==========================================================
# 3. PRIMARY KEY DEFINITIONS
# ==========================================================

PRIMARY_KEYS = {
    "CATEGORIES": ["CATEGORY_ID"],
    "CUSTOMERS": ["CUSTOMER_ID"],
    "EMPLOYEES": ["EMPLOYEE_ID"],
    "ORDERS": ["ORDER_ID"],
    "ORDER_DETAILS": ["ORDER_ID", "PRODUCT_ID"],
    "PRODUCTS": ["PRODUCT_ID"],
    "SHIPPERS": ["SHIPPER_ID"],
    "SUPPLIERS": ["SUPPLIER_ID"],
}


# ==========================================================
# 4. REFERENTIAL RELATIONSHIPS
# ==========================================================

RELATIONSHIPS = [
    ("ORDERS", "CUSTOMER_ID", "CUSTOMERS", "CUSTOMER_ID"),
    ("ORDERS", "EMPLOYEE_ID", "EMPLOYEES", "EMPLOYEE_ID"),
    ("ORDERS", "SHIP_VIA", "SHIPPERS", "SHIPPER_ID"),
    ("ORDER_DETAILS", "ORDER_ID", "ORDERS", "ORDER_ID"),
    ("ORDER_DETAILS", "PRODUCT_ID", "PRODUCTS", "PRODUCT_ID"),
    ("PRODUCTS", "SUPPLIER_ID", "SUPPLIERS", "SUPPLIER_ID"),
    ("PRODUCTS", "CATEGORY_ID", "CATEGORIES", "CATEGORY_ID"),
    ("EMPLOYEES", "REPORTS_TO", "EMPLOYEES", "EMPLOYEE_ID"),
]


# ==========================================================
# 5. BUSINESS RULE DEFINITIONS
# ==========================================================

def get_business_checks():
    """
    Menghasilkan aturan pemeriksaan bisnis.

    Rentang DISCOUNT mengikuti asumsi Northwind:
    nilai diskon berada pada rentang 0 sampai 1.
    """

    return [
        (
            "ORDER_DETAILS",
            "UNIT_PRICE",
            F.col("UNIT_PRICE") < 0,
        ),
        (
            "ORDER_DETAILS",
            "QUANTITY",
            F.col("QUANTITY") <= 0,
        ),
        (
            "ORDER_DETAILS",
            "DISCOUNT",
            (F.col("DISCOUNT") < 0)
            | (F.col("DISCOUNT") > 1),
        ),
        (
            "ORDERS",
            "FREIGHT",
            F.col("FREIGHT") < 0,
        ),
        (
            "PRODUCTS",
            "UNIT_PRICE",
            F.col("UNIT_PRICE") < 0,
        ),
    ]


# ==========================================================
# 6. CONFIGURATION VALIDATION
# ==========================================================

def validate_dqc_config():
    """Memastikan konfigurasi DQC tersedia."""

    required_config = {
        "JDBC_URL": JDBC_URL,
        "JDBC_DRIVER": JDBC_DRIVER,
        "STAGING_SCHEMA": STAGING_SCHEMA,
        "DQC_REPORT_PATH": DQC_REPORT_PATH,
    }

    missing = [
        name
        for name, value in required_config.items()
        if not value
    ]

    if missing:
        raise ValueError(
            f"Missing DQC configuration: {missing}"
        )

    from pathlib import Path

    if not Path(JDBC_JAR).exists():
        raise FileNotFoundError(
            f"Oracle JDBC driver not found: {JDBC_JAR}"
        )

    logger.info("DQC configuration validated.")


# ==========================================================
# 7. SPARK SESSION
# ==========================================================

def create_spark_session():
    """Membuat SparkSession untuk DQC."""

    import os
    import sys

    python_path = sys.executable
    jdbc_jar_path = str(JDBC_JAR)

    os.environ["PYSPARK_PYTHON"] = python_path
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

    spark = (
        SparkSession.builder
        .appName(SPARK_APP_NAME)
        .master("local[2]")
        .config("spark.jars", jdbc_jar_path)
        .config("spark.driver.extraClassPath", jdbc_jar_path)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.pyspark.python", python_path)
        .config("spark.pyspark.driver.python", python_path)
        .config("spark.python.worker.reuse", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info("SparkSession initialized for DQC.")

    return spark


# ==========================================================
# 8. LOAD STAGING TABLES
# ==========================================================

def load_staging_tables(
    spark: SparkSession
) -> dict:
    """
    Membaca seluruh tabel staging.

    DataFrame di-persist agar dapat digunakan kembali
    oleh seluruh pemeriksaan DQC.
    """

    staging_dfs = {}

    logger.info("Loading staging tables for DQC.")

    jdbc_properties = get_jdbc_properties("staging")

    for source_name, target_name in STAGING_TABLES.items():

        target = f"{STAGING_SCHEMA}.{target_name}"

        df = (
            spark.read
            .format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", target)
            .option("user", jdbc_properties["user"])
            .option("password", jdbc_properties["password"])
            .option("driver", JDBC_DRIVER)
            .load()
        )

        df = df.persist(StorageLevel.MEMORY_AND_DISK)

        row_count = df.count()

        staging_dfs[source_name] = df

        logger.info(
            "%s loaded: %s rows",
            target_name,
            row_count,
        )

    return staging_dfs


# ==========================================================
# 9. NULL CHECK
# ==========================================================

def run_null_check(
    staging_dfs: dict
) -> DataFrame:
    """Memeriksa NULL pada kolom wajib."""

    results = []

    for table_name, columns in REQUIRED_COLUMNS.items():

        df = staging_dfs[table_name]

        for column in columns:

            null_count = (
                df.filter(F.col(column).isNull())
                .count()
            )

            results.append((
                table_name,
                column,
                null_count,
                "PASS" if null_count == 0 else "FAIL",
            ))

    schema = [
        "TABLE_NAME",
        "COLUMN_NAME",
        "NULL_COUNT",
        "STATUS",
    ]

    result_df = staging_dfs["CATEGORIES"].sparkSession.createDataFrame(
        results,
        schema,
    )

    logger.info("Null Check completed.")

    return result_df


# ==========================================================
# 10. DUPLICATE CHECK
# ==========================================================

def run_duplicate_check(
    staging_dfs: dict
) -> DataFrame:
    """
    Menghitung jumlah kelompok key yang duplikat,
    bukan jumlah seluruh baris yang terlibat.
    """

    results = []

    for table_name, keys in PRIMARY_KEYS.items():

        df = staging_dfs[table_name]

        duplicate_count = (
            df.groupBy(*keys)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        results.append((
            table_name,
            ", ".join(keys),
            duplicate_count,
            "PASS" if duplicate_count == 0 else "FAIL",
        ))

    schema = [
        "TABLE_NAME",
        "KEY_COLUMNS",
        "DUPLICATE_COUNT",
        "STATUS",
    ]

    result_df = staging_dfs["CATEGORIES"].sparkSession.createDataFrame(
        results,
        schema,
    )

    logger.info("Duplicate Check completed.")

    return result_df


# ==========================================================
# 11. WHITESPACE CHECK
# ==========================================================

def run_whitespace_check(
    staging_dfs: dict
) -> DataFrame:
    """
    Mendeteksi spasi di awal atau akhir string.

    Tidak melakukan trim atau mengubah data staging.
    """

    results = []

    for table_name, df in staging_dfs.items():

        string_columns = [
            field.name
            for field in df.schema.fields
            if isinstance(field.dataType, T.StringType)
        ]

        for column in string_columns:

            invalid_count = (
                df.filter(
                    F.col(column).isNotNull()
                    & (
                        F.col(column)
                        != F.trim(F.col(column))
                    )
                )
                .count()
            )

            results.append((
                table_name,
                column,
                invalid_count,
                "PASS" if invalid_count == 0 else "FAIL",
            ))

    schema = [
        "TABLE_NAME",
        "COLUMN_NAME",
        "WHITESPACE_COUNT",
        "STATUS",
    ]

    result_df = staging_dfs["CATEGORIES"].sparkSession.createDataFrame(
        results,
        schema,
    )

    logger.info("Whitespace Check completed.")

    return result_df


# ==========================================================
# 12. REFERENTIAL INTEGRITY CHECK
# ==========================================================

def run_referential_check(
    staging_dfs: dict
) -> DataFrame:
    """Memeriksa orphan key antar tabel."""

    results = []

    for (
        child_table,
        child_column,
        parent_table,
        parent_column,
    ) in RELATIONSHIPS:

        child_df = staging_dfs[child_table]
        parent_df = staging_dfs[parent_table]

        parent_keys = (
            parent_df
            .select(
                F.col(parent_column).alias("REF_KEY")
            )
            .distinct()
        )

        child_keys = (
            child_df
            .filter(F.col(child_column).isNotNull())
            .select(
                F.col(child_column).alias("REF_KEY")
            )
            .distinct()
        )

        orphan_count = (
            child_keys
            .join(
                parent_keys,
                on="REF_KEY",
                how="left_anti",
            )
            .count()
        )

        results.append((
            child_table,
            child_column,
            parent_table,
            parent_column,
            orphan_count,
            "PASS" if orphan_count == 0 else "FAIL",
        ))

    schema = [
        "CHILD_TABLE",
        "CHILD_COLUMN",
        "PARENT_TABLE",
        "PARENT_COLUMN",
        "ORPHAN_COUNT",
        "STATUS",
    ]

    result_df = staging_dfs["CATEGORIES"].sparkSession.createDataFrame(
        results,
        schema,
    )

    logger.info("Referential Integrity Check completed.")

    return result_df


# ==========================================================
# 13. BUSINESS RULE CHECK
# ==========================================================

def run_business_check(
    staging_dfs: dict
) -> DataFrame:
    """Memeriksa nilai yang melanggar aturan bisnis."""

    results = []

    for table_name, column_name, condition in get_business_checks():

        df = staging_dfs[table_name]

        invalid_count = (
            df.filter(condition)
            .count()
        )

        results.append((
            table_name,
            column_name,
            invalid_count,
            "PASS" if invalid_count == 0 else "FAIL",
        ))

    schema = [
        "TABLE_NAME",
        "COLUMN_NAME",
        "INVALID_COUNT",
        "STATUS",
    ]

    result_df = staging_dfs["CATEGORIES"].sparkSession.createDataFrame(
        results,
        schema,
    )

    logger.info("Business Rule Check completed.")

    return result_df


# ==========================================================
# 14. COMBINE DQC RESULTS
# ==========================================================

def combine_dqc_results(
    df_null: DataFrame,
    df_duplicate: DataFrame,
    df_whitespace: DataFrame,
    df_referential: DataFrame,
    df_business: DataFrame,
) -> DataFrame:
    """Menggabungkan seluruh hasil pemeriksaan."""

    df_null_standard = df_null.select(
        "TABLE_NAME",
        F.lit("NULL_CHECK").alias("CHECK_TYPE"),
        "COLUMN_NAME",
        F.col("NULL_COUNT").alias("ISSUE_COUNT"),
        "STATUS",
    )

    df_duplicate_standard = df_duplicate.select(
        "TABLE_NAME",
        F.lit("DUPLICATE_CHECK").alias("CHECK_TYPE"),
        F.col("KEY_COLUMNS").alias("COLUMN_NAME"),
        F.col("DUPLICATE_COUNT").alias("ISSUE_COUNT"),
        "STATUS",
    )

    df_whitespace_standard = df_whitespace.select(
        "TABLE_NAME",
        F.lit("WHITESPACE_CHECK").alias("CHECK_TYPE"),
        "COLUMN_NAME",
        F.col("WHITESPACE_COUNT").alias("ISSUE_COUNT"),
        "STATUS",
    )

    df_referential_standard = df_referential.select(
        F.col("CHILD_TABLE").alias("TABLE_NAME"),
        F.lit("REFERENTIAL_CHECK").alias("CHECK_TYPE"),
        F.concat(
            F.col("CHILD_COLUMN"),
            F.lit(" -> "),
            F.col("PARENT_TABLE"),
            F.lit("."),
            F.col("PARENT_COLUMN"),
        ).alias("COLUMN_NAME"),
        F.col("ORPHAN_COUNT").alias("ISSUE_COUNT"),
        "STATUS",
    )

    df_business_standard = df_business.select(
        "TABLE_NAME",
        F.lit("BUSINESS_RULE").alias("CHECK_TYPE"),
        "COLUMN_NAME",
        F.col("INVALID_COUNT").alias("ISSUE_COUNT"),
        "STATUS",
    )

    return (
        df_null_standard
        .unionByName(df_duplicate_standard)
        .unionByName(df_whitespace_standard)
        .unionByName(df_referential_standard)
        .unionByName(df_business_standard)
    )




# ==========================================================
# 16. RECORD-LEVEL DQC ISSUES
# ==========================================================

def _json_struct(df: DataFrame, columns: list[str]):
    """Mengubah kolom menjadi JSON agar composite key tidak ambigu."""
    return F.to_json(
        F.struct(*[F.col(c).alias(c) for c in columns]),
        options={"ignoreNullFields": "false"},
    )


def _build_record_issue(
    df: DataFrame,
    table_name: str,
    check_type: str,
    column_name: str,
    condition,
    issue_description: str,
    original_column: str | None = None,
    cleaned_expression=None,
) -> DataFrame:
    """Membentuk detail record bermasalah dengan skema seragam."""
    keys = PRIMARY_KEYS[table_name]
    original_value = (
        F.col(original_column).cast("string")
        if original_column and original_column in df.columns
        else F.lit(None).cast("string")
    )
    cleaned_value = (
        cleaned_expression.cast("string")
        if cleaned_expression is not None
        else F.lit(None).cast("string")
    )

    return (
        df.filter(condition)
        .select(
            F.lit(table_name).alias("TABLE_NAME"),
            _json_struct(df, keys).alias("BUSINESS_KEY"),
            F.lit(check_type).alias("CHECK_TYPE"),
            F.lit(column_name).alias("COLUMN_NAME"),
            original_value.alias("ORIGINAL_VALUE"),
            cleaned_value.alias("CLEANED_VALUE"),
            F.lit(issue_description).alias("ISSUE_DESCRIPTION"),
            F.to_json(
                F.struct(*[F.col(c).alias(c) for c in df.columns]),
                options={"ignoreNullFields": "false"},
            ).alias("ROW_DATA"),
        )
    )


def generate_record_level_issues(staging_dfs: dict) -> DataFrame:
    """Mengambil seluruh baris yang melanggar kelima kategori aturan DQC."""
    issue_dfs = []

    # 1. NULL CHECK
    for table_name, columns in REQUIRED_COLUMNS.items():
        df = staging_dfs[table_name]
        for column in columns:
            issue_dfs.append(_build_record_issue(
                df, table_name, "NULL_CHECK", column,
                F.col(column).isNull(),
                f"Required column {column} is NULL.",
                original_column=column,
            ))

    # 2. DUPLICATE CHECK: tampilkan semua anggota kelompok duplikat.
    for table_name, keys in PRIMARY_KEYS.items():
        df = staging_dfs[table_name]
        duplicate_keys = (
            df.groupBy(*keys).count()
            .filter(F.col("count") > 1)
            .select(*keys)
        )
        condition = None
        for key in keys:
            part = df[key].eqNullSafe(duplicate_keys[key])
            condition = part if condition is None else (condition & part)
        # Join dengan null-safe equality mempertahankan kelompok key NULL.
        src_alias = df.alias("src")
        dup_alias = duplicate_keys.alias("dup")
        join_condition = None
        for key in keys:
            key_condition = F.col(f"src.{key}").eqNullSafe(
                F.col(f"dup.{key}")
            )
            join_condition = (
                key_condition
                if join_condition is None
                else (join_condition & key_condition)
            )
        duplicate_rows = (
            src_alias.join(dup_alias, join_condition, "inner")
            .select("src.*")
        )
        issue_dfs.append(_build_record_issue(
            duplicate_rows, table_name, "DUPLICATE_CHECK", ", ".join(keys),
            F.lit(True), "Record belongs to a duplicated business key.",
        ))

    # 3. WHITESPACE CHECK
    for table_name, df in staging_dfs.items():
        string_columns = [
            field.name for field in df.schema.fields
            if isinstance(field.dataType, T.StringType)
        ]
        for column in string_columns:
            condition = (
                F.col(column).isNotNull()
                & (F.col(column) != F.trim(F.col(column)))
            )
            issue_dfs.append(_build_record_issue(
                df, table_name, "WHITESPACE_CHECK", column, condition,
                "Leading and/or trailing whitespace detected.",
                original_column=column,
                cleaned_expression=F.trim(F.col(column)),
            ))

    # 4. REFERENTIAL INTEGRITY: tampilkan child rows dengan orphan FK.
    for child_table, child_column, parent_table, parent_column in RELATIONSHIPS:
        child_df = staging_dfs[child_table]
        parent_df = staging_dfs[parent_table]
        parent_keys = parent_df.select(
            F.col(parent_column).alias("__PARENT_KEY")
        ).distinct()
        orphan_rows = (
            child_df.filter(F.col(child_column).isNotNull())
            .join(
                parent_keys,
                F.col(child_column) == F.col("__PARENT_KEY"),
                "left_anti",
            )
        )
        issue_dfs.append(_build_record_issue(
            orphan_rows, child_table, "REFERENTIAL_CHECK", child_column,
            F.lit(True),
            f"Value not found in {parent_table}.{parent_column}.",
            original_column=child_column,
        ))

    # 5. BUSINESS RULE CHECK
    for table_name, column_name, condition in get_business_checks():
        df = staging_dfs[table_name]
        issue_dfs.append(_build_record_issue(
            df, table_name, "BUSINESS_RULE", column_name, condition,
            f"Business rule violated for {column_name}.",
            original_column=column_name,
        ))

    if not issue_dfs:
        raise RuntimeError("No DQC record issue DataFrames were generated.")

    result = issue_dfs[0]
    for issue_df in issue_dfs[1:]:
        result = result.unionByName(issue_df)

    return result.orderBy("TABLE_NAME", "CHECK_TYPE", "COLUMN_NAME", "BUSINESS_KEY")


# ==========================================================
# 15. GENERATE SUMMARY
# ==========================================================

def generate_dqc_summary(
    df_dqc_detail: DataFrame
) -> tuple:
    """Membuat overall summary dan summary per check."""

    df_dqc_summary = df_dqc_detail.agg(
        F.count("*").alias("TOTAL_CHECKS"),

        F.sum(
            F.when(
                F.col("STATUS") == "PASS", 1
            ).otherwise(0)
        ).alias("TOTAL_PASS"),

        F.sum(
            F.when(
                F.col("STATUS") == "FAIL", 1
            ).otherwise(0)
        ).alias("TOTAL_FAIL"),

        F.sum("ISSUE_COUNT").alias("TOTAL_ISSUES"),
    )

    df_dqc_summary_by_type = (
        df_dqc_detail
        .groupBy("CHECK_TYPE")
        .agg(
            F.count("*").alias("TOTAL_CHECKS"),

            F.sum(
                F.when(
                    F.col("STATUS") == "PASS", 1
                ).otherwise(0)
            ).alias("PASS_COUNT"),

            F.sum(
                F.when(
                    F.col("STATUS") == "FAIL", 1
                ).otherwise(0)
            ).alias("FAIL_COUNT"),

            F.sum("ISSUE_COUNT").alias("TOTAL_ISSUES"),
        )
        .orderBy("CHECK_TYPE")
    )

    return df_dqc_summary, df_dqc_summary_by_type


# ==========================================================
# 17. GENERATE DQC ISSUES
# ==========================================================

def generate_dqc_issues(
    df_dqc_detail: DataFrame
) -> DataFrame:
    """Mengambil pemeriksaan yang berstatus FAIL."""

    return (
        df_dqc_detail
        .filter(F.col("STATUS") == "FAIL")
        .orderBy("TABLE_NAME", "CHECK_TYPE")
    )


# ==========================================================
# 18. EXPORT DQC REPORT
# ==========================================================

def export_dqc_report(
    df_dqc_summary: DataFrame,
    df_dqc_summary_by_type: DataFrame,
    df_dqc_detail: DataFrame,
    df_dqc_issues: DataFrame,
    df_dqc_record_issues: DataFrame,
):
    """Mengekspor hasil DQC ke dalam lima sheet Excel."""

    DQC_REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)

    logger.info("Starting DQC report export.")

    # Konversi DataFrame kecil menjadi Pandas.
    # Coalesce mengurangi jumlah partisi menjadi satu.
    pdf_summary = df_dqc_summary.coalesce(1).toPandas()

    pdf_summary_by_type = (
        df_dqc_summary_by_type.coalesce(1).toPandas()
    )

    pdf_detail = df_dqc_detail.coalesce(1).toPandas()

    pdf_issues = df_dqc_issues.coalesce(1).toPandas()

    pdf_record_issues = (
        df_dqc_record_issues.coalesce(1).toPandas()
    )

    # Export ke Excel
    with pd.ExcelWriter(
        DQC_REPORT_PATH,
        engine="openpyxl",
    ) as writer:

        pdf_summary.to_excel(
            writer,
            sheet_name="Overall Summary",
            index=False,
        )

        pdf_summary_by_type.to_excel(
            writer,
            sheet_name="Summary by Check",
            index=False,
        )

        pdf_detail.to_excel(
            writer,
            sheet_name="DQC Detail",
            index=False,
        )

        pdf_issues.to_excel(
            writer,
            sheet_name="DQC Issues",
            index=False,
        )

        pdf_record_issues.to_excel(
            writer,
            sheet_name="DQC Record Issues",
            index=False,
        )

    logger.info(
        "DQC report exported successfully: %s",
        DQC_REPORT_PATH,
    )


# ==========================================================
# 19. RUN DQC
# ==========================================================

def run_dqc(spark: SparkSession) -> dict:
    """
    Menjalankan seluruh proses DQC.

    DQC bersifat read-only.
    Status FAIL dilaporkan tetapi tidak otomatis
    menghentikan proses pipeline.
    """

    validate_dqc_config()

    staging_dfs = {}

    try:
        logger.info("=" * 60)
        logger.info("NORTHWIND DATA QUALITY CHECK")
        logger.info("=" * 60)

        # STEP 1: Load staging
        staging_dfs = load_staging_tables(spark)

        # STEP 2: Individual checks
        df_null = run_null_check(staging_dfs)

        df_duplicate = run_duplicate_check(
            staging_dfs
        )

        df_whitespace = run_whitespace_check(
            staging_dfs
        )

        df_referential = run_referential_check(
            staging_dfs
        )

        df_business = run_business_check(
            staging_dfs
        )

        # STEP 3: Combine results
        df_dqc_detail = combine_dqc_results(
            df_null,
            df_duplicate,
            df_whitespace,
            df_referential,
            df_business,
        )

        # STEP 4: Summary
        (
            df_dqc_summary,
            df_dqc_summary_by_type,
        ) = generate_dqc_summary(df_dqc_detail)

        # STEP 5: Issues
        df_dqc_issues = generate_dqc_issues(
            df_dqc_detail
        )

        # STEP 6: Record-level issue details
        df_dqc_record_issues = generate_record_level_issues(
            staging_dfs
        )

        record_issue_count = df_dqc_record_issues.count()
        logger.info(
            "DQC record-level issues detected: %s",
            record_issue_count,
        )

        # STEP 6: Display summary in log
        summary = df_dqc_summary.first().asDict()

        logger.info(
            "TOTAL CHECKS : %s",
            summary["TOTAL_CHECKS"],
        )

        logger.info(
            "TOTAL PASS   : %s",
            summary["TOTAL_PASS"],
        )

        logger.info(
            "TOTAL FAIL   : %s",
            summary["TOTAL_FAIL"],
        )

        logger.info(
            "TOTAL ISSUES : %s",
            summary["TOTAL_ISSUES"],
        )

        # STEP 7: Export report
        export_dqc_report(
            df_dqc_summary,
            df_dqc_summary_by_type,
            df_dqc_detail,
            df_dqc_issues,
            df_dqc_record_issues,
        )

        logger.info("DQC process completed.")

        return {
            "summary": summary,
            "df_null_results": df_null,
            "df_duplicate_results": df_duplicate,
            "df_whitespace_results": df_whitespace,
            "df_referential_results": df_referential,
            "df_business_results": df_business,
            "df_dqc_detail": df_dqc_detail,
            "df_dqc_summary": df_dqc_summary,
            "df_dqc_summary_by_type": df_dqc_summary_by_type,
            "df_dqc_issues": df_dqc_issues,
            "df_dqc_record_issues": df_dqc_record_issues,
            "report_path": DQC_REPORT_PATH,
        }

    except Exception:
        logger.exception("DQC process failed.")
        raise

    finally:
        for df in staging_dfs.values():
            df.unpersist()


# ==========================================================
# 20. MAIN ENTRY POINT
# ==========================================================

def main():

    spark = None

    try:
        validate_dqc_config()

        spark = create_spark_session()

        results = run_dqc(spark)

        logger.info(
            "DQC completed with %s total checks.",
            results["summary"]["TOTAL_CHECKS"],
        )

    except Exception:
        logger.exception(
            "Northwind DQC module failed."
        )
        raise

    finally:
        if spark is not None:
            spark.stop()
            logger.info("SparkSession stopped.")


if __name__ == "__main__":
    main()
