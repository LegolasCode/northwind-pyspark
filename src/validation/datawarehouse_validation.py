"""Post-load validation for the Northwind Spark Data Warehouse.

Run from the project root:
    python -m src.validation.datawarehouse_validation

This module is read-only: it reads the seven DW tables and writes CSV reports.
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.settings import (
    DW_SCHEMA,
    JDBC_JAR,
    JDBC_URL,
    LOG_DIR,
    SPARK_APP_NAME,
    get_jdbc_properties,
)

from config.logging_config import get_logger


logger = get_logger("validation")


TABLES = {
    "CUSTOMER": "D_SPARK_CUSTOMER",
    "PRODUCT": "D_SPARK_PRODUCT",
    "EMPLOYEE": "D_SPARK_EMPLOYEE",
    "SUPPLIER": "D_SPARK_SUPPLIER",
    "SHIPPER": "D_SPARK_SHIPPER",
    "DATE": "D_SPARK_DATE",
    "FACT": "FT_SPARK_ORDER_DETAIL",
}

DIMENSION_KEYS = {
    "CUSTOMER": "CUSTOMER_SK",
    "PRODUCT": "PRODUCT_SK",
    "EMPLOYEE": "EMPLOYEE_SK",
    "SUPPLIER": "SUPPLIER_SK",
    "SHIPPER": "SHIPPER_SK",
    "DATE": "DATE_SK",
}

DIMENSION_BUSINESS_KEYS = {
    "CUSTOMER": "CUSTOMER_ID",
    "PRODUCT": "PRODUCT_ID",
    "EMPLOYEE": "EMPLOYEE_ID",
    "SUPPLIER": "SUPPLIER_ID",
    "SHIPPER": "SHIPPER_ID",
}

REQUIRED_FACT_COLUMNS = [
    "ORDER_ID", "CUSTOMER_SK", "PRODUCT_SK", "EMPLOYEE_SK",
    "ORDER_DATE_SK", "EXTRACT_DATE_SK", "SUPPLIER_SK",
    "UNIT_PRICE", "QUANTITY", "DISCOUNT",
]

FACT_DIMENSION_RELATIONSHIPS = [
    ("CUSTOMER_SK", "CUSTOMER", "CUSTOMER_SK", False),
    ("PRODUCT_SK", "PRODUCT", "PRODUCT_SK", False),
    ("EMPLOYEE_SK", "EMPLOYEE", "EMPLOYEE_SK", False),
    ("SUPPLIER_SK", "SUPPLIER", "SUPPLIER_SK", False),
    ("SHIPPER_SK", "SHIPPER", "SHIPPER_SK", True),
    ("ORDER_DATE_SK", "DATE", "DATE_SK", False),
    ("REQUIRED_DATE_SK", "DATE", "DATE_SK", True),
    ("SHIPPED_DATE_SK", "DATE", "DATE_SK", True),
    ("EXTRACT_DATE_SK", "DATE", "DATE_SK", False),
]


def setup_logger() -> logging.Logger:
    logger = logging.getLogger("northwind_etl.validation")
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        ))
        logger.addHandler(handler)
    return logger


logger = setup_logger()


def create_spark_session() -> SparkSession:
    jar_path = Path(JDBC_JAR).resolve()
    if not jar_path.exists():
        raise FileNotFoundError(f"Oracle JDBC driver tidak ditemukan: {jar_path}")

    spark = (
        SparkSession.builder
        .appName(f"{SPARK_APP_NAME}_DataWarehouseValidation")
        .config("spark.jars", str(jar_path))
        .config("spark.driver.extraClassPath", str(jar_path))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_dw_tables(spark: SparkSession) -> dict[str, DataFrame]:
    properties = get_jdbc_properties("dw")
    frames: dict[str, DataFrame] = {}

    for key, table_name in TABLES.items():
        full_name = f"{DW_SCHEMA}.{table_name}"
        logger.info("Membaca %s", full_name)
        frames[key] = spark.read.jdbc(
            url=JDBC_URL,
            table=full_name,
            properties=properties,
        )

    logger.info("Seluruh tujuh tabel Data Warehouse berhasil dibaca.")
    return frames


def add_result(results: list[dict[str, Any]], category: str,
               name: str, detail: str, issue_count: int) -> None:
    results.append({
        "CHECK_CATEGORY": category,
        "CHECK_NAME": name,
        "DETAIL": detail,
        "ISSUE_COUNT": int(issue_count),
        "STATUS": "PASS" if issue_count == 0 else "FAIL",
    })


def validate_table_structure(dw_dfs: dict[str, DataFrame]) -> pd.DataFrame:
    rows = []
    for key, df in dw_dfs.items():
        count = df.count()
        rows.append({
            "TABLE_NAME": TABLES[key],
            "ROW_COUNT": count,
            "COLUMN_COUNT": len(df.columns),
            "STATUS": "PASS" if count > 0 else "FAIL",
        })
        logger.info("%s: %s rows, %s columns", TABLES[key], count, len(df.columns))
    return pd.DataFrame(rows)


def validate_surrogate_keys(dw_dfs: dict[str, DataFrame], results: list[dict]) -> pd.DataFrame:
    rows = []
    for key, column in DIMENSION_KEYS.items():
        df = dw_dfs[key]
        null_count = df.filter(F.col(column).isNull()).count()
        duplicate_count = (
            df.groupBy(column).count().filter(F.col("count") > 1).count()
        )
        status = "PASS" if null_count == 0 and duplicate_count == 0 else "FAIL"
        rows.append({
            "TABLE_NAME": TABLES[key], "KEY_COLUMN": column,
            "TOTAL_ROWS": df.count(), "NULL_COUNT": null_count,
            "DUPLICATE_COUNT": duplicate_count, "STATUS": status,
        })
        results.append({
            "CHECK_CATEGORY": "SURROGATE KEY",
            "CHECK_NAME": TABLES[key], "DETAIL": column,
            "ISSUE_COUNT": null_count + duplicate_count, "STATUS": status,
        })
    return pd.DataFrame(rows)


def validate_required_nulls(dw_dfs: dict[str, DataFrame], results: list[dict]) -> pd.DataFrame:
    df = dw_dfs["FACT"]
    rows = []
    for column in REQUIRED_FACT_COLUMNS:
        count = df.filter(F.col(column).isNull()).count()
        rows.append({
            "TABLE_NAME": TABLES["FACT"], "COLUMN_NAME": column,
            "NULL_COUNT": count, "STATUS": "PASS" if count == 0 else "FAIL",
        })
        add_result(results, "REQUIRED NULL", TABLES["FACT"], column, count)
    return pd.DataFrame(rows)


def validate_business_keys(dw_dfs: dict[str, DataFrame], results: list[dict]) -> pd.DataFrame:
    rows = []
    for key, column in DIMENSION_BUSINESS_KEYS.items():
        count = dw_dfs[key].filter(F.col(column).isNull()).count()
        rows.append({
            "TABLE_NAME": TABLES[key], "BUSINESS_KEY": column,
            "NULL_COUNT": count, "STATUS": "PASS" if count == 0 else "FAIL",
        })
        add_result(results, "BUSINESS KEY", TABLES[key], column, count)
    return pd.DataFrame(rows)


def validate_fact_grain(df_fact: DataFrame, results: list[dict]) -> tuple[int, int, int]:
    total_rows = df_fact.count()
    duplicates = (
        df_fact.groupBy("ORDER_ID", "PRODUCT_SK")
        .count().filter(F.col("count") > 1)
    )
    duplicate_groups = duplicates.count()
    unique_grains = df_fact.select("ORDER_ID", "PRODUCT_SK").distinct().count()
    issue_count = total_rows - unique_grains
    add_result(results, "FACT GRAIN", TABLES["FACT"], "ORDER_ID + PRODUCT_SK", issue_count)
    if duplicate_groups:
        logger.error("Ditemukan duplicate fact grain:")
        duplicates.show(20, truncate=False)
    logger.info("Fact rows=%s, unique grain=%s, duplicate groups=%s", total_rows, unique_grains, duplicate_groups)
    return total_rows, unique_grains, duplicate_groups


def validate_referential_integrity(dw_dfs: dict[str, DataFrame], results: list[dict]) -> pd.DataFrame:
    fact = dw_dfs["FACT"]
    rows = []
    for fact_col, dim_name, dim_col, nullable in FACT_DIMENSION_RELATIONSHIPS:
        fact_keys = fact.select(F.col(fact_col).alias("_FK")).distinct()
        if nullable:
            fact_keys = fact_keys.filter(F.col("_FK").isNotNull())
        dim_keys = (
            dw_dfs[dim_name].select(F.col(dim_col).alias("_SK"))
            .filter(F.col("_SK").isNotNull()).distinct()
        )
        orphan_keys = fact_keys.join(
            dim_keys, fact_keys["_FK"] == dim_keys["_SK"], "left_anti"
        )
        count = orphan_keys.count()
        rows.append({
            "FACT_COLUMN": fact_col, "DIMENSION_TABLE": TABLES[dim_name],
            "ORPHAN_KEY_COUNT": count, "STATUS": "PASS" if count == 0 else "FAIL",
        })
        add_result(results, "REFERENTIAL INTEGRITY", fact_col, TABLES[dim_name], count)
        if count:
            logger.error("Orphan keys pada %s:", fact_col)
            orphan_keys.show(20, truncate=False)
    return pd.DataFrame(rows)


def validate_date_dimension(df_date: DataFrame, results: list[dict]) -> tuple[int, int]:
    checked = (
        df_date
        .withColumn("_EXPECTED_DATE_SK", F.date_format(F.col("FULL_DATE"), "yyyyMMdd").cast("long"))
        .withColumn("_ACTUAL_DATE_SK", F.col("DATE_SK").cast("long"))
    )
    invalid = checked.filter(
        F.col("FULL_DATE").isNull() | F.col("DATE_SK").isNull()
        | (F.col("_EXPECTED_DATE_SK") != F.col("_ACTUAL_DATE_SK"))
    )
    invalid_count = invalid.count()
    duplicate_count = (
        df_date.groupBy("FULL_DATE").count().filter(F.col("count") > 1).count()
    )
    add_result(results, "DATE VALIDATION", TABLES["DATE"], "DATE_SK vs FULL_DATE (YYYYMMDD)", invalid_count)
    add_result(results, "DATE DUPLICATE", TABLES["DATE"], "FULL_DATE", duplicate_count)
    if invalid_count:
        invalid.select("DATE_SK", "FULL_DATE", "_EXPECTED_DATE_SK").show(20, truncate=False)
    return invalid_count, duplicate_count


def validate_measurements(df_fact: DataFrame, results: list[dict]) -> pd.DataFrame:
    rules = [
        ("UNIT_PRICE", "UNIT_PRICE >= 0", F.col("UNIT_PRICE").isNull() | (F.col("UNIT_PRICE") < 0)),
        ("QUANTITY", "QUANTITY > 0", F.col("QUANTITY").isNull() | (F.col("QUANTITY") <= 0)),
        ("DISCOUNT", "0 <= DISCOUNT <= 1", F.col("DISCOUNT").isNull() | (F.col("DISCOUNT") < 0) | (F.col("DISCOUNT") > 1)),
    ]
    rows = []
    for column, rule, condition in rules:
        count = df_fact.filter(condition).count()
        rows.append({"COLUMN": column, "INVALID_COUNT": count, "RULE": rule,
                     "STATUS": "PASS" if count == 0 else "FAIL"})
        add_result(results, "MEASUREMENT", column, rule, count)
    return pd.DataFrame(rows)


def validate_supplier_consistency(spark: SparkSession, dw_dfs: dict[str, DataFrame], results: list[dict]):
    """
    Memvalidasi konsistensi SUPPLIER_SK pada fact
    berdasarkan relasi PRODUCT_ID dan SUPPLIER_ID
    dari Curated PRODUCTS.
    """

    from pyspark.sql import functions as F
    from config.settings import CURATED_DIR
    from config.settings import CURATED_PATH

    logger.info("Starting supplier consistency validation")

    products_path = CURATED_PATH / "PRODUCTS"

    # 1. Membaca curated PRODUCTS
    df_curated_products = spark.read.parquet(
        str(products_path)
    )

    # 2. Mengambil mapping Product-Supplier
    df_product_supplier = (
        df_curated_products
        .select("PRODUCT_ID", "SUPPLIER_ID")
        .dropDuplicates()
    )

    # 3. Mengambil mapping Product SK
    df_product_dimension = (
        dw_dfs["PRODUCT"]
        .select("PRODUCT_ID", "PRODUCT_SK")
    )

    # 4. Mengambil mapping Supplier SK
    df_supplier_dimension = (
        dw_dfs["SUPPLIER"]
        .select("SUPPLIER_ID", "SUPPLIER_SK")
    )

    # 5. Membentuk expected Product-Supplier mapping
    df_expected = (
        df_product_supplier
        .join(
            df_product_dimension,
            on="PRODUCT_ID",
            how="inner"
        )
        .join(
            df_supplier_dimension,
            on="SUPPLIER_ID",
            how="inner"
        )
        .select(
            "PRODUCT_SK",
            F.col("SUPPLIER_SK").alias("EXPECTED_SUPPLIER_SK")
        )
    )

    # 6. Membandingkan dengan Fact
    df_fact = dw_dfs["FACT"].select(
        "PRODUCT_SK",
        "SUPPLIER_SK"
    )

    df_validation = (
        df_fact
        .join(
            df_expected,
            on="PRODUCT_SK",
            how="left"
        )
    )

    # 7. Mengidentifikasi ketidaksesuaian
    df_issues = df_validation.filter(
        F.col("EXPECTED_SUPPLIER_SK").isNull()
        | (F.col("SUPPLIER_SK") != F.col("EXPECTED_SUPPLIER_SK"))
    )

    issue_count = df_issues.count()

    status = "PASS" if issue_count == 0 else "FAIL"

    results.append({
        "CHECK_NAME": "SUPPLIER_CONSISTENCY",
        "CHECK_TYPE": "REFERENTIAL_INTEGRITY",
        "TOTAL_RECORDS": df_fact.count(),
        "ISSUE_COUNT": issue_count,
        "STATUS": status,
        "DESCRIPTION": (
            "Validates fact SUPPLIER_SK against "
            "Curated Product-Supplier mapping."
        )
    })

    logger.info(
        f"Supplier consistency: {status} | "
        f"Issues: {issue_count}"
    )

    if issue_count > 0:
        df_issues.show(20, truncate=False)

    return issue_count, df_issues


def export_reports(results: list[dict], table_summary: pd.DataFrame,
                   pk_summary: pd.DataFrame, null_summary: pd.DataFrame,
                   business_key_summary: pd.DataFrame,
                   referential_summary: pd.DataFrame,
                   measurement_summary: pd.DataFrame) -> tuple[Path, Path]:
    output_dir = Path(LOG_DIR)
    output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    validation_df = pd.DataFrame(results)
    validation_path = output_dir / f"datawarehouse_validation_{timestamp}.csv"
    table_path = output_dir / f"datawarehouse_table_summary_{timestamp}.csv"
    validation_df.to_csv(validation_path, index=False)
    table_summary.to_csv(table_path, index=False)

    # Detailed CSVs retain the same per-check breakdown as the notebook.
    details = {
        "datawarehouse_pk_summary": pk_summary,
        "datawarehouse_required_nulls": null_summary,
        "datawarehouse_business_keys": business_key_summary,
        "datawarehouse_referential_integrity": referential_summary,
        "datawarehouse_measurements": measurement_summary,
    }
    for prefix, frame in details.items():
        frame.to_csv(output_dir / f"{prefix}_{timestamp}.csv", index=False)

    return validation_path, table_path


def run_validation() -> dict[str, Any]:
    spark = create_spark_session()
    try:
        dw_dfs = load_dw_tables(spark)
        results: list[dict[str, Any]] = []

        table_summary = validate_table_structure(dw_dfs)
        # Empty DW tables are failures even if the read itself succeeded.
        for _, row in table_summary.iterrows():
            if row["STATUS"] == "FAIL":
                add_result(results, "TABLE LOAD", row["TABLE_NAME"], "Table must contain records", 1)
            else:
                add_result(results, "TABLE LOAD", row["TABLE_NAME"], "Table readable and non-empty", 0)

        pk_summary = validate_surrogate_keys(dw_dfs, results)
        null_summary = validate_required_nulls(dw_dfs, results)
        business_key_summary = validate_business_keys(dw_dfs, results)
        fact_stats = validate_fact_grain(dw_dfs["FACT"], results)
        referential_summary = validate_referential_integrity(dw_dfs, results)
        date_stats = validate_date_dimension(dw_dfs["DATE"], results)
        measurement_summary = validate_measurements(dw_dfs["FACT"], results)
        supplier_count, _ = validate_supplier_consistency(spark, dw_dfs, results)

        validation_df = pd.DataFrame(results)
        total = len(validation_df)
        passed = int((validation_df["STATUS"] == "PASS").sum())
        failed = int((validation_df["STATUS"] == "FAIL").sum())
        overall = "PASS" if failed == 0 else "FAIL"

        validation_path, table_path = export_reports(
            results, table_summary, pk_summary, null_summary,
            business_key_summary, referential_summary, measurement_summary,
        )

        logger.info("=" * 60)
        logger.info("DATA WAREHOUSE VALIDATION SUMMARY")
        logger.info("Total checks: %s | PASS: %s | FAIL: %s | Overall: %s", total, passed, failed, overall)
        logger.info("Fact rows: %s | Unique grain: %s | Duplicate groups: %s", *fact_stats)
        logger.info("Invalid date keys: %s | Duplicate full dates: %s", *date_stats)
        logger.info("Inconsistent supplier records: %s", supplier_count)
        logger.info("Validation report: %s", validation_path.resolve())
        logger.info("Table summary: %s", table_path.resolve())

        return {
            "status": overall,
            "total_checks": total,
            "passed_checks": passed,
            "failed_checks": failed,
            "validation_report": str(validation_path.resolve()),
            "table_summary": str(table_path.resolve()),
            "df_validation_report": validation_df,
            "df_table_summary": table_summary,
        }
    finally:
        spark.stop()


def main() -> None:
    result = run_validation()
    if result["status"] != "PASS":
        logger.error("Data Warehouse Validation menemukan kegagalan. Periksa CSV report.")
        raise SystemExit(1)
    logger.info("Data Warehouse Validation selesai: seluruh pemeriksaan PASS.")


if __name__ == "__main__":
    main()
