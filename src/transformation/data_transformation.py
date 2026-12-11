
"""
Northwind Data Transformation Module
-------------------------------------
Read Oracle staging tables, perform whitespace cleaning,
validate row counts, and save curated data as Parquet.

Transformation:
- Trim leading and trailing whitespace
- Preserve NULL values
- Preserve original row counts
- Generate whitespace cleaning report

Source:
- Oracle MG_STAGING

Target:
- Curated Parquet
"""

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.storagelevel import StorageLevel

from config.settings import (
    JDBC_URL,
    JDBC_DRIVER,
    JDBC_JAR,
    STAGING_SCHEMA,
    STAGING_USER,
    STAGING_PASSWORD,
    SPARK_APP_NAME,
    CURATED_PATH,
)

from config.logging_config import get_logger


logger = get_logger("transformation")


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
# 2. CONFIGURATION
# ==========================================================

def validate_transformation_config():
    """Memvalidasi konfigurasi transformation."""

    required_config = {
        "JDBC_URL": JDBC_URL,
        "JDBC_DRIVER": JDBC_DRIVER,
        "STAGING_SCHEMA": STAGING_SCHEMA,
        "STAGING_USER": STAGING_USER,
        "STAGING_PASSWORD": STAGING_PASSWORD,
        "CURATED_PATH": CURATED_PATH,
    }

    missing = [
        name
        for name, value in required_config.items()
        if not value
    ]

    if missing:
        raise ValueError(
            f"Missing transformation configuration: {missing}"
        )

    if not Path(JDBC_JAR).exists():
        raise FileNotFoundError(
            f"Oracle JDBC driver not found: {JDBC_JAR}"
        )

    if len(STAGING_TABLES) != 8:
        raise ValueError(
            "Expected exactly 8 staging tables."
        )

    Path(CURATED_PATH).mkdir(
        parents=True,
        exist_ok=True,
    )

    logger.info("Transformation configuration validated.")


# ==========================================================
# 3. SPARK SESSION
# ==========================================================

def create_spark_session():
    """Membuat SparkSession untuk transformation."""

    python_path = sys.executable
    jdbc_jar_path = str(JDBC_JAR)

    os.environ["PYSPARK_PYTHON"] = python_path
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

    spark = (
        SparkSession.builder
        .appName(f"{SPARK_APP_NAME}_Transformation")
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
# 4. READ STAGING TABLES
# ==========================================================

def read_staging_table(
    spark: SparkSession,
    table_name: str,
) -> DataFrame:
    """Membaca satu tabel dari Oracle staging."""

    if table_name not in STAGING_TABLES:
        raise ValueError(
            f"Unknown staging table: {table_name}"
        )

    oracle_table = STAGING_TABLES[table_name]
    full_table_name = f"{STAGING_SCHEMA}.{oracle_table}"

    logger.info(
        "Reading staging table: %s",
        full_table_name,
    )

    df = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", full_table_name)
        .option("user", STAGING_USER)
        .option("password", STAGING_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .option("fetchsize", "1000")
        .load()
    )

    return df


def load_staging_tables(
    spark: SparkSession,
) -> dict:
    """Membaca seluruh delapan tabel staging."""

    staging_dfs = {}

    logger.info("Starting staging data extraction.")

    try:
        for table_name in STAGING_TABLES:

            df = read_staging_table(
                spark,
                table_name,
            )

            df = df.persist(
                StorageLevel.MEMORY_AND_DISK
            )

            row_count = df.count()

            staging_dfs[table_name] = df

            logger.info(
                "%s loaded: %s rows",
                table_name,
                row_count,
            )

        logger.info(
            "All %s staging tables loaded.",
            len(staging_dfs),
        )

        return staging_dfs

    except Exception:
        for df in staging_dfs.values():
            df.unpersist()

        logger.exception(
            "Failed to load staging tables."
        )
        raise


# ==========================================================
# 5. STAGING DATA VALIDATION
# ==========================================================

def validate_staging_data(staging_dfs: dict) -> list:
    """
    Memastikan seluruh tabel staging berhasil dibaca
    dan memiliki data.
    """

    validation_results = []

    logger.info("Starting staging validation.")

    for table_name in STAGING_TABLES:

        if table_name not in staging_dfs:
            raise ValueError(
                f"Missing staging DataFrame: {table_name}"
            )

        df = staging_dfs[table_name]
        actual_count = df.count()

        status = (
            "PASS"
            if actual_count > 0
            else "FAIL"
        )

        validation_results.append({
            "TABLE_NAME": table_name,
            "ROW_COUNT": actual_count,
            "STATUS": status,
        })

        logger.info(
            "%s | Rows: %s | %s",
            table_name,
            actual_count,
            status,
        )

    failed_results = [
        result
        for result in validation_results
        if result["STATUS"] == "FAIL"
    ]

    if failed_results:
        raise RuntimeError(
            f"Staging validation failed: {failed_results}"
        )

    return validation_results


# ==========================================================
# 6. WHITESPACE CLEANING
# ==========================================================

def clean_whitespace(
    staging_dfs: dict,
) -> dict:
    """
    Menghapus whitespace di awal dan akhir
    seluruh kolom bertipe StringType.

    Nilai NULL tetap NULL.
    """

    cleaned_dfs = {}

    logger.info("Starting whitespace cleaning.")

    for table_name, df in staging_dfs.items():

        cleaned_df = df

        string_columns = [
            field.name
            for field in df.schema.fields
            if isinstance(field.dataType, T.StringType)
        ]

        for column_name in string_columns:

            cleaned_df = cleaned_df.withColumn(
                column_name,
                F.trim(F.col(column_name)),
            )

        cleaned_dfs[table_name] = cleaned_df

        logger.info(
            "%s | String columns cleaned: %s",
            table_name,
            len(string_columns),
        )

    logger.info("Whitespace cleaning completed.")

    return cleaned_dfs


# ==========================================================
# 7. TRANSFORMATION ROW COUNT VALIDATION
# ==========================================================

def validate_transformation(
    staging_dfs: dict,
    cleaned_dfs: dict,
) -> list:
    """
    Memastikan proses whitespace cleaning
    tidak mengubah jumlah baris.
    """

    validation_results = []

    logger.info(
        "Starting transformation row count validation."
    )

    for table_name in staging_dfs:

        before_count = staging_dfs[table_name].count()
        after_count = cleaned_dfs[table_name].count()

        status = (
            "PASS"
            if before_count == after_count
            else "FAIL"
        )

        validation_results.append({
            "TABLE_NAME": table_name,
            "BEFORE_COUNT": before_count,
            "AFTER_COUNT": after_count,
            "STATUS": status,
        })

        logger.info(
            "%s | Before: %s | After: %s | %s",
            table_name,
            before_count,
            after_count,
            status,
        )

    failed_results = [
        result
        for result in validation_results
        if result["STATUS"] == "FAIL"
    ]

    if failed_results:
        raise RuntimeError(
            f"Transformation validation failed: {failed_results}"
        )

    logger.info(
        "All transformation row count checks passed."
    )

    return validation_results


# ==========================================================
# 8. WHITESPACE CLEANING REPORT
# ==========================================================

def generate_whitespace_report(
    staging_dfs: dict,
    cleaned_dfs: dict,
) -> DataFrame:
    """
    Menghitung jumlah nilai yang berubah
    akibat whitespace cleaning.

    Menggunakan satu aggregation action per tabel,
    bukan satu count action per kolom.
    """

    report_dfs = []

    logger.info(
        "Generating whitespace cleaning report."
    )

    for table_name, original_df in staging_dfs.items():

        string_columns = [
            field.name
            for field in original_df.schema.fields
            if isinstance(field.dataType, T.StringType)
        ]

        if not string_columns:
            continue

        aggregate_expressions = []

        for column_name in string_columns:

            changed_condition = (
                F.col(column_name).isNotNull()
                & (
                    F.col(column_name)
                    != F.trim(F.col(column_name))
                )
            )

            aggregate_expressions.append(
                F.sum(
                    F.when(changed_condition, 1)
                    .otherwise(0)
                ).alias(column_name)
            )

        counts = (
            original_df
            .agg(*aggregate_expressions)
            .first()
        )

        for column_name in string_columns:

            changed_count = counts[column_name] or 0

            report_dfs.append((
                table_name,
                column_name,
                int(changed_count),
            ))

            if changed_count > 0:
                logger.info(
                    "Whitespace cleaned | %s.%s | Values: %s",
                    table_name,
                    column_name,
                    changed_count,
                )

    schema = T.StructType([
        T.StructField(
            "TABLE_NAME",
            T.StringType(),
            False,
        ),
        T.StructField(
            "COLUMN_NAME",
            T.StringType(),
            False,
        ),
        T.StructField(
            "CLEANED_COUNT",
            T.LongType(),
            False,
        ),
    ])

    report_df = staging_dfs["CATEGORIES"].sparkSession.createDataFrame(
        report_dfs,
        schema,
    )

    logger.info(
        "Whitespace cleaning report generated."
    )

    return report_df


# ==========================================================
# 9. SAVE CURATED DATA
# ==========================================================

def save_curated_data(
    cleaned_dfs: dict,
) -> list:
    """
    Menyimpan hasil transformation sebagai Parquet.

    Menggunakan overwrite karena setiap eksekusi
    merupakan Full Refresh untuk curated dataset.
    """

    curated_results = []

    base_path = Path(CURATED_PATH)

    logger.info(
        "Starting curated data storage: %s",
        base_path,
    )

    for table_name, df in cleaned_dfs.items():

        output_path = base_path / table_name

        source_count = df.count()

        logger.info(
            "Saving %s to %s",
            table_name,
            output_path,
        )

        (
            df.write
            .mode("overwrite")
            .parquet(str(output_path))
        )

        # Membaca kembali hasil penyimpanan.
        saved_df = (
            df.sparkSession.read
            .parquet(str(output_path))
        )

        saved_count = saved_df.count()

        status = (
            "PASS"
            if source_count == saved_count
            else "FAIL"
        )

        curated_results.append({
            "TABLE_NAME": table_name,
            "SOURCE_COUNT": source_count,
            "SAVED_COUNT": saved_count,
            "OUTPUT_PATH": str(output_path),
            "STATUS": status,
        })

        logger.info(
            "%s | Source: %s | Saved: %s | %s",
            table_name,
            source_count,
            saved_count,
            status,
        )

        if status == "FAIL":
            raise RuntimeError(
                f"Curated validation failed: {table_name}"
            )

    logger.info(
        "All curated datasets saved successfully."
    )

    return curated_results


# ==========================================================
# 10. DATA PREVIEW
# ==========================================================

def preview_transformed_data(
    cleaned_dfs: dict,
    limit: int = 10,
):
    """
    Menampilkan sampel hasil transformation.

    Preview tidak mengubah data.
    """

    preview_tables = [
        "CUSTOMERS",
        "ORDERS",
        "SUPPLIERS",
    ]

    for table_name in preview_tables:

        logger.info(
            "Transformation preview: %s",
            table_name,
        )

        cleaned_dfs[table_name].show(
            limit,
            truncate=False,
        )


# ==========================================================
# 11. RUN TRANSFORMATION
# ==========================================================

def run_transformation(
    spark: SparkSession,
) -> dict:
    """Menjalankan seluruh proses data transformation."""

    staging_dfs = {}

    try:
        validate_transformation_config()

        logger.info("=" * 60)
        logger.info("NORTHWIND DATA TRANSFORMATION")
        logger.info("=" * 60)

        # STEP 1: Read staging
        staging_dfs = load_staging_tables(spark)

        # STEP 2: Validate staging
        staging_validation = validate_staging_data(
            staging_dfs
        )

        # STEP 3: Clean whitespace
        cleaned_dfs = clean_whitespace(
            staging_dfs
        )

        # STEP 4: Validate transformation
        transformation_validation = validate_transformation(
            staging_dfs,
            cleaned_dfs,
        )

        # STEP 5: Generate whitespace report
        whitespace_report = generate_whitespace_report(
            staging_dfs,
            cleaned_dfs,
        )

        # STEP 6: Save curated data
        curated_results = save_curated_data(
            cleaned_dfs
        )

        # STEP 7: Preview transformed data
        preview_transformed_data(
            cleaned_dfs
        )

        logger.info(
            "Data transformation completed successfully."
        )

        return {
            "staging_validation": staging_validation,
            "transformation_validation": transformation_validation,
            "whitespace_report": whitespace_report,
            "curated_results": curated_results,
            "cleaned_dfs": cleaned_dfs,
        }

    except Exception:
        logger.exception(
            "Data transformation process failed."
        )
        raise

    finally:
        # Melepas cache staging setelah seluruh proses selesai.
        for df in staging_dfs.values():
            df.unpersist()


# ==========================================================
# 12. MAIN ENTRY POINT
# ==========================================================

def main():

    spark = None

    try:
        validate_transformation_config()

        spark = create_spark_session()

        results = run_transformation(spark)

        logger.info(
            "Transformation completed for %s tables.",
            len(results["curated_results"]),
        )

    except Exception:
        logger.exception(
            "Northwind transformation module failed."
        )
        raise

    finally:
        if spark is not None:
            spark.stop()
            logger.info("SparkSession stopped.")


if __name__ == "__main__":
    main()