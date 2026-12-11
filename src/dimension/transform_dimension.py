
"""
Northwind Dimension Transformation Module
-------------------------------------------
Build and load six dimension tables from Curated Parquet
into Oracle Data Warehouse.

Dimensions:
1. D_SPARK_DATE
2. D_SPARK_CUSTOMER
3. D_SPARK_EMPLOYEE
4. D_SPARK_SUPPLIER
5. D_SPARK_SHIPPER
6. D_SPARK_PRODUCT

Load strategy:
- Full Refresh Loading
- Oracle table structures are preserved
- Oracle generates surrogate keys for five entity dimensions
"""

import os
import sys

from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from config.settings import (
    JDBC_URL,
    JDBC_DRIVER,
    JDBC_JAR,
    DW_SCHEMA,
    DW_USER,
    DW_PASSWORD,
    SPARK_APP_NAME,
    CURATED_PATH,
    ORACLE_HOST, 
    ORACLE_PORT, 
    ORACLE_SERVICE
)

from config.logging_config import get_logger


logger = get_logger("dimension")


# ==========================================================
# 1. CONFIGURATION
# ==========================================================

CURATED_TABLES = [
    "CUSTOMERS",
    "EMPLOYEES",
    "ORDERS",
    "PRODUCTS",
    "CATEGORIES",
    "SHIPPERS",
    "SUPPLIERS",
]

DIMENSION_TABLES = [
    "D_SPARK_DATE",
    "D_SPARK_CUSTOMER",
    "D_SPARK_EMPLOYEE",
    "D_SPARK_SUPPLIER",
    "D_SPARK_SHIPPER",
    "D_SPARK_PRODUCT",
]

# Business key untuk validasi source
DIMENSION_KEYS = {
    "CUSTOMERS": "CUSTOMER_ID",
    "EMPLOYEES": "EMPLOYEE_ID",
    "SUPPLIERS": "SUPPLIER_ID",
    "SHIPPERS": "SHIPPER_ID",
    "PRODUCTS": "PRODUCT_ID",
}

DW_PROPERTIES = {
    "user": DW_USER,
    "password": DW_PASSWORD,
    "driver": JDBC_DRIVER,
}


# ==========================================================
# 2. CONFIGURATION VALIDATION
# ==========================================================

def validate_dimension_config():
    """Memvalidasi konfigurasi dimension loading."""

    required_config = {
        "JDBC_URL": JDBC_URL,
        "JDBC_DRIVER": JDBC_DRIVER,
        "DW_SCHEMA": DW_SCHEMA,
        "DW_USER": DW_USER,
        "DW_PASSWORD": DW_PASSWORD,
        "CURATED_PATH": CURATED_PATH,
    }

    missing = [
        key
        for key, value in required_config.items()
        if not value
    ]

    if missing:
        raise ValueError(
            f"Missing dimension configuration: {missing}"
        )

    if not Path(JDBC_JAR).exists():
        raise FileNotFoundError(
            f"Oracle JDBC driver not found: {JDBC_JAR}"
        )

    if not Path(CURATED_PATH).exists():
        raise FileNotFoundError(
            f"Curated directory not found: {CURATED_PATH}"
        )

    logger.info("Dimension configuration validated.")


# ==========================================================
# 3. SPARK SESSION
# ==========================================================

def create_spark_session():
    """Membuat SparkSession untuk dimension transformation."""

    python_path = sys.executable
    jdbc_jar_path = str(JDBC_JAR)

    os.environ["PYSPARK_PYTHON"] = python_path
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

    spark = (
        SparkSession.builder
        .appName(f"{SPARK_APP_NAME}_Dimension")
        .master("local[*]")
        .config("spark.jars", jdbc_jar_path)
        .config("spark.driver.extraClassPath", jdbc_jar_path)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.pyspark.python", python_path)
        .config("spark.pyspark.driver.python", python_path)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info(
        "SparkSession initialized. Version: %s",
        spark.version,
    )

    return spark


# ==========================================================
# 4. READ CURATED DATA
# ==========================================================

def read_curated_tables(
    spark: SparkSession,
) -> dict:
    """Membaca seluruh Curated Parquet yang dibutuhkan."""

    cleaned_dfs = {}

    logger.info("Reading curated datasets.")

    for table_name in CURATED_TABLES:

        input_path = Path(CURATED_PATH) / table_name

        if not input_path.exists():
            raise FileNotFoundError(
                f"Curated data not found: {input_path}"
            )

        df = spark.read.parquet(str(input_path))

        cleaned_dfs[table_name] = df

        row_count = df.count()

        logger.info(
            "%s | %s rows loaded from Curated",
            table_name,
            row_count,
        )

    logger.info(
        "Successfully read %s curated datasets.",
        len(cleaned_dfs),
    )

    return cleaned_dfs


# ==========================================================
# 5. DIMENSION SOURCE VALIDATION
# ==========================================================

def validate_dimension_sources(
    cleaned_dfs: dict,
) -> list:
    """
    Memastikan business key setiap source dimensi
    tidak NULL dan tidak duplikat.
    """

    validation_results = []

    logger.info("Starting dimension source validation.")

    for table_name, key_column in DIMENSION_KEYS.items():

        df = cleaned_dfs[table_name]

        null_count = (
            df.filter(
                F.col(key_column).isNull()
            )
            .count()
        )

        duplicate_count = (
            df.groupBy(key_column)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        status = (
            "PASS"
            if null_count == 0 and duplicate_count == 0
            else "FAIL"
        )

        result = {
            "TABLE_NAME": table_name,
            "KEY_COLUMN": key_column,
            "NULL_COUNT": null_count,
            "DUPLICATE_COUNT": duplicate_count,
            "STATUS": status,
        }

        validation_results.append(result)

        logger.info(
            "%s | NULL: %s | Duplicate: %s | %s",
            table_name,
            null_count,
            duplicate_count,
            status,
        )

    failed_results = [
        result
        for result in validation_results
        if result["STATUS"] == "FAIL"
    ]

    if failed_results:
        raise ValueError(
            f"Dimension source validation failed: {failed_results}"
        )

    logger.info("All dimension source keys are valid.")

    return validation_results


# ==========================================================
# 6. READ ORACLE DIMENSION TABLE
# ==========================================================

def read_dimension_table(
    spark: SparkSession,
    target_table: str,
) -> DataFrame:
    """Membaca tabel dimensi dari Oracle."""

    if target_table not in DIMENSION_TABLES:
        raise ValueError(
            f"Unknown dimension table: {target_table}"
        )

    full_table_name = f"{DW_SCHEMA}.{target_table}"

    return (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", full_table_name)
        .option("user", DW_USER)
        .option("password", DW_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .load()
    )


# ==========================================================
# 7. INITIAL LOAD PROTECTION
# ==========================================================

def clear_dimension_target(target_table: str):
    """
    Menghapus seluruh data pada tabel dimensi
    tanpa menghapus struktur tabel Oracle.
    """

    if target_table not in DIMENSION_TABLES:
        raise ValueError(
            f"Unknown dimension table: {target_table}"
        )

    import oracledb

    connection = oracledb.connect(
        user=DW_USER,
        password=DW_PASSWORD,
        dsn=(
            f"{ORACLE_HOST}:{ORACLE_PORT}/"
            f"{ORACLE_SERVICE}"
        )
    )

    try:
        cursor = connection.cursor()

        cursor.execute(
            f"DELETE FROM {DW_SCHEMA}.{target_table}"
        )

        deleted_rows = cursor.rowcount

        connection.commit()

        logger.info(
            "%s | Deleted rows: %s",
            target_table,
            deleted_rows
        )

        return deleted_rows

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


# ==========================================================
# 8. LOAD DIMENSION
# ==========================================================

def load_dimension(
    spark: SparkSession,
    df: DataFrame,
    target_table: str,
) -> dict:
    """
    Memuat satu dimension table.

    Target harus kosong.
    Data dimuat menggunakan APPEND agar struktur Oracle
    dan definisi surrogate key tetap dipertahankan.
    """
    source_count = df.count()

    target = f"{DW_SCHEMA}.{target_table}"

    logger.info(
        "Loading %s | Source rows: %s",
        target_table,
        source_count,
    )

    (
        df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", target)
        .option("user", DW_USER)
        .option("password", DW_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .option("batchsize", "1000")
        .mode("append")
        .save()
    )

    target_df = read_dimension_table(
        spark,
        target_table,
    )

    target_count = target_df.count()

    status = (
        "PASS"
        if source_count == target_count
        else "FAIL"
    )

    result = {
        "TABLE_NAME": target_table,
        "SOURCE_COUNT": source_count,
        "TARGET_COUNT": target_count,
        "STATUS": status,
    }

    logger.info(
        "%s | Source: %s | Target: %s | %s",
        target_table,
        source_count,
        target_count,
        status,
    )

    if status == "FAIL":
        raise RuntimeError(
            f"Dimension row count mismatch: {target_table}"
        )

    return result


# ==========================================================
# 9. TRANSFORM DATE DIMENSION
# ==========================================================

def transform_date_dimension(
    spark: SparkSession,
    cleaned_dfs: dict,
) -> DataFrame:
    """
    Membentuk kalender kontinu dari tanggal paling awal
    sampai tanggal paling akhir atau tanggal hari ini.
    """

    df_orders = cleaned_dfs["ORDERS"]

    date_df = (
        df_orders.select(
            F.col("ORDER_DATE")
            .cast("date")
            .alias("FULL_DATE")
        )
        .unionByName(
            df_orders.select(
                F.col("REQUIRED_DATE")
                .cast("date")
                .alias("FULL_DATE")
            )
        )
        .unionByName(
            df_orders.select(
                F.col("SHIPPED_DATE")
                .cast("date")
                .alias("FULL_DATE")
            )
        )
        .filter(
            F.col("FULL_DATE").isNotNull()
        )
    )

    date_range = date_df.agg(
        F.min("FULL_DATE").alias("MIN_DATE"),
        F.max("FULL_DATE").alias("MAX_DATE"),
    ).first()

    min_date = date_range["MIN_DATE"]
    source_max_date = date_range["MAX_DATE"]

    if min_date is None or source_max_date is None:
        raise ValueError(
            "Cannot generate Date Dimension: "
            "no valid dates found in ORDERS."
        )

    max_date = max(
        source_max_date,
        date.today(),
    )

    logger.info(
        "Date Dimension range: %s to %s",
        min_date,
        max_date,
    )

    # Generate kalender secara kontinu.
    df_date = (
        spark.range(1)
        .select(
            F.explode(
                F.sequence(
                    F.lit(min_date).cast("date"),
                    F.lit(max_date).cast("date"),
                )
            ).alias("FULL_DATE")
        )
    )

    # Membentuk atribut Date Dimension.
    df_date = df_date.select(
        F.date_format(
            "FULL_DATE",
            "yyyyMMdd",
        ).cast("long").alias("DATE_SK"),

        F.col("FULL_DATE"),

        F.dayofmonth(
            "FULL_DATE"
        ).alias("DAY_NUMBER"),

        F.date_format(
            "FULL_DATE",
            "EEEE",
        ).alias("DAY_NAME"),

        F.month(
            "FULL_DATE"
        ).alias("MONTH_NUMBER"),

        F.date_format(
            "FULL_DATE",
            "MMMM",
        ).alias("MONTH_NAME"),

        F.quarter(
            "FULL_DATE"
        ).alias("QUARTER_NUMBER"),

        F.year(
            "FULL_DATE"
        ).alias("YEAR_NUMBER"),
    )

    logger.info(
        "Generated Date Dimension: %s records",
        df_date.count(),
    )

    return df_date


# ==========================================================
# 10. TRANSFORM CUSTOMER DIMENSION
# ==========================================================

def transform_customer_dimension(
    cleaned_dfs: dict,
) -> DataFrame:

    return cleaned_dfs["CUSTOMERS"].select(
        "CUSTOMER_ID",
        "CUSTOMER_CODE",
        "COMPANY_NAME",
        "CONTACT_NAME",
        "CONTACT_TITLE",
        "ADDRESS",
        "CITY",
        "REGION",
        "POSTAL_CODE",
        "COUNTRY",
        "PHONE",
        "FAX",
    )


# ==========================================================
# 11. TRANSFORM EMPLOYEE DIMENSION
# ==========================================================

def transform_employee_dimension(
    cleaned_dfs: dict,
) -> DataFrame:

    return cleaned_dfs["EMPLOYEES"].select(
        "EMPLOYEE_ID",
        "LASTNAME",
        "FIRSTNAME",
        "TITLE",
        "TITLE_OF_COURTESY",
        "BIRTHDATE",
        "HIREDATE",
        "ADDRESS",
        "CITY",
        "REGION",
        "POSTAL_CODE",
        "COUNTRY",
        "HOME_PHONE",
        "EXTENSION",
        "PHOTO",
        "NOTES",
        "REPORTS_TO",
    )


# ==========================================================
# 12. TRANSFORM SUPPLIER DIMENSION
# ==========================================================

def transform_supplier_dimension(
    cleaned_dfs: dict,
) -> DataFrame:

    return cleaned_dfs["SUPPLIERS"].select(
        "SUPPLIER_ID",
        "COMPANY_NAME",
        "CONTACT_NAME",
        "CONTACT_TITLE",
        "ADDRESS",
        "CITY",
        "REGION",
        "POSTAL_CODE",
        "COUNTRY",
        "PHONE",
        "FAX",
        "HOME_PAGE",
    )


# ==========================================================
# 13. TRANSFORM SHIPPER DIMENSION
# ==========================================================

def transform_shipper_dimension(
    cleaned_dfs: dict,
) -> DataFrame:

    return cleaned_dfs["SHIPPERS"].select(
        "SHIPPER_ID",
        "COMPANY_NAME",
        "PHONE",
    )


# ==========================================================
# 14. TRANSFORM PRODUCT DIMENSION
# ==========================================================

def transform_product_dimension(
    cleaned_dfs: dict,
) -> DataFrame:
    """
    Menggabungkan PRODUCTS dengan CATEGORIES.

    Informasi kategori didenormalisasi ke dalam
    Product Dimension. Tidak membuat Category Dimension.
    """

    df_products = cleaned_dfs["PRODUCTS"]
    df_categories = cleaned_dfs["CATEGORIES"]

    df_product = (
        df_products.alias("p")
        .join(
            df_categories.alias("c"),
            F.col("p.CATEGORY_ID")
            == F.col("c.CATEGORY_ID"),
            "left",
        )
        .select(
            F.col("p.PRODUCT_ID"),
            F.col("p.PRODUCT_NAME"),
            F.col("p.CATEGORY_ID"),
            F.col("c.CATEGORY_NAME"),
            F.col("c.DESCRIPTION").alias(
                "CATEGORY_DESCRIPTION"
            ),
            F.col("p.DISCONTINUED"),
        )
    )

    return df_product


# ==========================================================
# 15. VALIDATE DIMENSION ROW COUNTS
# ==========================================================

def validate_dimension_counts(
    spark: SparkSession,
    expected_counts: dict,
) -> list:
    """Memvalidasi jumlah baris seluruh target dimension."""

    results = []

    logger.info("Starting dimension count validation.")

    for target_table in DIMENSION_TABLES:

        target_df = read_dimension_table(
            spark,
            target_table,
        )

        target_count = target_df.count()
        expected_count = expected_counts[target_table]

        status = (
            "PASS"
            if target_count == expected_count
            else "FAIL"
        )

        results.append({
            "TABLE_NAME": target_table,
            "EXPECTED_COUNT": expected_count,
            "TARGET_COUNT": target_count,
            "STATUS": status,
        })

        logger.info(
            "%s | Expected: %s | Actual: %s | %s",
            target_table,
            expected_count,
            target_count,
            status,
        )

    failed = [
        result
        for result in results
        if result["STATUS"] == "FAIL"
    ]

    if failed:
        raise RuntimeError(
            f"Dimension count validation failed: {failed}"
        )

    return results


# ==========================================================
# 16. VALIDATE SURROGATE KEYS
# ==========================================================

def validate_surrogate_keys(
    spark: SparkSession,
) -> list:
    """
    Memastikan Oracle menghasilkan surrogate key
    untuk lima entity dimensions.
    """

    surrogate_key_mapping = {
        "D_SPARK_CUSTOMER": "CUSTOMER_SK",
        "D_SPARK_PRODUCT": "PRODUCT_SK",
        "D_SPARK_EMPLOYEE": "EMPLOYEE_SK",
        "D_SPARK_SUPPLIER": "SUPPLIER_SK",
        "D_SPARK_SHIPPER": "SHIPPER_SK",
    }

    results = []

    logger.info("Starting surrogate key validation.")

    for table_name, sk_column in surrogate_key_mapping.items():

        df = read_dimension_table(
            spark,
            table_name,
        )

        invalid_count = (
            df.filter(
                F.col(sk_column).isNull()
            )
            .count()
        )

        status = (
            "PASS"
            if invalid_count == 0
            else "FAIL"
        )

        results.append({
            "TABLE_NAME": table_name,
            "SK_COLUMN": sk_column,
            "NULL_COUNT": invalid_count,
            "STATUS": status,
        })

        logger.info(
            "%s | %s NULL: %s | %s",
            table_name,
            sk_column,
            invalid_count,
            status,
        )

    failed = [
        result
        for result in results
        if result["STATUS"] == "FAIL"
    ]

    if failed:
        raise RuntimeError(
            f"Surrogate key validation failed: {failed}"
        )

    return results


# ==========================================================
# 17. RUN DIMENSION TRANSFORMATION
# ==========================================================

def run_dimension_transformation(
    spark: SparkSession,
) -> dict:
    """Menjalankan seluruh proses dimension transformation."""

    logger.info("=" * 65)
    logger.info("NORTHWIND DIMENSION TRANSFORMATION")
    logger.info("=" * 65)

    # STEP 1: Read Curated
    cleaned_dfs = read_curated_tables(spark)

    # STEP 2: Validate business keys
    source_validation = validate_dimension_sources(
        cleaned_dfs
    )

    # STEP 3: Transform six dimensions
    dimension_dfs = {
        "D_SPARK_DATE": transform_date_dimension(
            spark,
            cleaned_dfs,
        ),

        "D_SPARK_CUSTOMER": transform_customer_dimension(
            cleaned_dfs,
        ),

        "D_SPARK_EMPLOYEE": transform_employee_dimension(
            cleaned_dfs,
        ),

        "D_SPARK_SUPPLIER": transform_supplier_dimension(
            cleaned_dfs,
        ),

        "D_SPARK_SHIPPER": transform_shipper_dimension(
            cleaned_dfs,
        ),

        "D_SPARK_PRODUCT": transform_product_dimension(
            cleaned_dfs,
        ),
    }

    # STEP 4: Clear existing dimension records.
    for target_table in DIMENSION_TABLES:
        clear_dimension_target(target_table)

    # STEP 5: Load dimensions
    load_results = []
    expected_counts = {}

    for target_table in DIMENSION_TABLES:

        df = dimension_dfs[target_table]

        expected_counts[target_table] = df.count()

        result = load_dimension(
            spark,
            df,
            target_table,
        )

        load_results.append(result)

    # STEP 6: Validate row counts
    count_validation = validate_dimension_counts(
        spark,
        expected_counts,
    )

    # STEP 7: Validate generated surrogate keys
    surrogate_validation = validate_surrogate_keys(
        spark
    )

    logger.info(
        "Dimension transformation completed successfully."
    )

    return {
        "source_validation": source_validation,
        "load_results": load_results,
        "count_validation": count_validation,
        "surrogate_validation": surrogate_validation,
    }


# ==========================================================
# 18. MAIN ENTRY POINT
# ==========================================================

def main():

    spark = None

    try:
        validate_dimension_config()

        spark = create_spark_session()

        results = run_dimension_transformation(
            spark
        )

        logger.info(
            "Successfully loaded %s dimension tables.",
            len(results["load_results"]),
        )

    except Exception:
        logger.exception(
            "Dimension transformation failed."
        )
        raise

    finally:
        if spark is not None:
            spark.stop()
            logger.info("SparkSession stopped.")


if __name__ == "__main__":
    main()
