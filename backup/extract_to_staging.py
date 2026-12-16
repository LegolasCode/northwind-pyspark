
"""
Northwind Extraction Module
----------------------------
Extract data from Oracle source and perform Full Refresh
to Oracle staging tables.
"""

import re
import oracledb

from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.storagelevel import StorageLevel

from config.settings import (
    ORACLE_HOST,
    ORACLE_PORT,
    ORACLE_SERVICE,
    JDBC_URL,
    JDBC_DRIVER,
    JDBC_JAR,
    SOURCE_SCHEMA,
    SOURCE_USER,
    SOURCE_PASSWORD,
    STAGING_SCHEMA,
    STAGING_USER,
    STAGING_PASSWORD,
    SPARK_APP_NAME,
    get_jdbc_properties,
)

from config.logging_config import get_logger


logger = get_logger("extraction")


# ==========================================================
# 1. TABLE MAPPING
# ==========================================================

TABLE_MAPPING = {
    "CATEGORIES": "STG_SPARK_CATEGORIES",
    "CUSTOMERS": "STG_SPARK_CUSTOMERS",
    "EMPLOYEES": "STG_SPARK_EMPLOYEES",
    "ORDERS": "STG_SPARK_ORDERS",
    "ORDER_DETAILS": "STG_SPARK_ORDER_DETAILS",
    "PRODUCTS": "STG_SPARK_PRODUCTS",
    "SHIPPERS": "STG_SPARK_SHIPPERS",
    "SUPPLIERS": "STG_SPARK_SUPPLIERS",
}


# Urutan penghapusan: tabel anak terlebih dahulu.
# Sesuaikan apabila DDL staging memiliki foreign key
# dengan relasi yang berbeda.
DELETE_ORDER = [
    "STG_SPARK_ORDER_DETAILS",
    "STG_SPARK_ORDERS",
    "STG_SPARK_PRODUCTS",
    "STG_SPARK_CUSTOMERS",
    "STG_SPARK_EMPLOYEES",
    "STG_SPARK_SHIPPERS",
    "STG_SPARK_SUPPLIERS",
    "STG_SPARK_CATEGORIES",
]


SOURCE_JDBC_PROPERTIES = {
    "user": SOURCE_USER,
    "password": SOURCE_PASSWORD,
    "driver": JDBC_DRIVER,
    "fetchsize": "1000",
}

STAGING_JDBC_PROPERTIES = get_jdbc_properties("staging")
STAGING_JDBC_PROPERTIES["batchsize"] = "1000"


# ==========================================================
# 2. CONFIGURATION VALIDATION
# ==========================================================

def validate_extraction_config():
    """Memastikan konfigurasi extraction tersedia."""

    required_config = {
        "ORACLE_HOST": ORACLE_HOST,
        "ORACLE_PORT": ORACLE_PORT,
        "ORACLE_SERVICE": ORACLE_SERVICE,
        "JDBC_URL": JDBC_URL,
        "SOURCE_SCHEMA": SOURCE_SCHEMA,
        "SOURCE_USER": SOURCE_USER,
        "SOURCE_PASSWORD": SOURCE_PASSWORD,
        "STAGING_SCHEMA": STAGING_SCHEMA,
        "STAGING_USER": STAGING_USER,
        "STAGING_PASSWORD": STAGING_PASSWORD,
    }

    missing = [
        name
        for name, value in required_config.items()
        if not value
    ]

    if missing:
        raise ValueError(
            f"Missing extraction configuration: {missing}"
        )

    jdbc_jar_path = str(JDBC_JAR)

    from pathlib import Path

    if not Path(jdbc_jar_path).exists():
        raise FileNotFoundError(
            f"Oracle JDBC driver not found: {jdbc_jar_path}"
        )

    if set(TABLE_MAPPING.values()) != set(DELETE_ORDER):
        raise ValueError(
            "DELETE_ORDER must contain exactly all staging tables."
        )

    logger.info("Extraction configuration validated.")


# ==========================================================
# 3. SPARK SESSION
# ==========================================================

def create_spark_session():
    """Membuat SparkSession untuk proses extraction."""

    import os
    import sys

    python_path = sys.executable
    jdbc_jar_path = str(JDBC_JAR)

    os.environ["PYSPARK_PYTHON"] = python_path
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

    spark = (
        SparkSession.builder
        .appName(SPARK_APP_NAME)
        .master("local[*]")
        .config("spark.jars", jdbc_jar_path)
        .config("spark.driver.extraClassPath", jdbc_jar_path)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.pyspark.python", python_path)
        .config("spark.pyspark.driver.python", python_path)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info("SparkSession initialized.")

    return spark


# ==========================================================
# 4. EXTRACT SOURCE TABLE
# ==========================================================

def extract_table(
    spark: SparkSession,
    table_name: str
) -> DataFrame:
    """Membaca satu tabel dari Oracle source."""

    if table_name not in TABLE_MAPPING:
        raise ValueError(
            f"Unknown source table: {table_name}"
        )

    source_table = f"{SOURCE_SCHEMA}.{table_name}"

    logger.info("Extracting source table: %s", source_table)

    df = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", source_table)
        .option("user", SOURCE_USER)
        .option("password", SOURCE_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .option("fetchsize", "1000")
        .load()
    )

    return df


# ==========================================================
# 5. CLEAR STAGING TABLES
# ==========================================================

def clear_staging_tables():
    """
    Menghapus seluruh data lama pada staging.

    Menggunakan DELETE, bukan DROP atau TRUNCATE,
    agar struktur tabel tetap dipertahankan.
    """

    dsn = oracledb.makedsn(
        ORACLE_HOST,
        int(ORACLE_PORT),
        service_name=ORACLE_SERVICE
    )

    logger.warning(
        "Starting FULL REFRESH: clearing staging tables."
    )

    connection = None

    try:
        connection = oracledb.connect(
            user=STAGING_USER,
            password=STAGING_PASSWORD,
            dsn=dsn
        )

        cursor = connection.cursor()

        for table_name in DELETE_ORDER:

            # Nama tabel berasal dari daftar internal,
            # bukan input bebas dari pengguna.
            if not re.fullmatch(
                r"[A-Z][A-Z0-9_]*",
                table_name
            ):
                raise ValueError(
                    f"Invalid staging table name: {table_name}"
                )

            sql = (
                f"DELETE FROM "
                f"{STAGING_SCHEMA}.{table_name}"
            )

            cursor.execute(sql)

            logger.info(
                "Cleared %s rows from %s",
                cursor.rowcount,
                table_name
            )

        connection.commit()

        logger.info(
            "All staging tables cleared successfully."
        )

    except Exception:
        if connection is not None:
            connection.rollback()

        logger.exception(
            "Failed to clear staging tables."
        )
        raise

    finally:
        if connection is not None:
            connection.close()


# ==========================================================
# 6. LOAD DATA TO STAGING
# ==========================================================

def load_to_staging(
    df: DataFrame,
    target_table: str
):
    """Memuat DataFrame ke Oracle staging."""

    if target_table not in TABLE_MAPPING.values():
        raise ValueError(
            f"Unknown staging table: {target_table}"
        )

    target = f"{STAGING_SCHEMA}.{target_table}"

    logger.info("Loading data to %s", target)

    (
        df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", target)
        .option("user", STAGING_USER)
        .option("password", STAGING_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .option("batchsize", "1000")
        .mode("append")
        .save()
    )

    logger.info(
        "Successfully loaded data to %s",
        target
    )


# ==========================================================
# 7. READ STAGING TABLE
# ==========================================================

def read_staging_table(
    spark: SparkSession,
    table_name: str
) -> DataFrame:
    """Membaca kembali tabel staging untuk validasi."""

    if table_name not in TABLE_MAPPING.values():
        raise ValueError(
            f"Unknown staging table: {table_name}"
        )

    target = f"{STAGING_SCHEMA}.{table_name}"

    return (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", target)
        .option("user", STAGING_USER)
        .option("password", STAGING_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .load()
    )


# ==========================================================
# 8. VALIDATE SOURCE VS STAGING
# ==========================================================

def validate_staging(
    spark: SparkSession,
    source_counts: dict
) -> list:
    """
    Membandingkan jumlah baris source yang sudah
    diekstrak dengan jumlah baris staging.
    """

    validation_results = []

    logger.info("Starting source-staging validation.")

    for source_table, target_table in TABLE_MAPPING.items():

        source_count = source_counts[source_table]

        staging_df = read_staging_table(
            spark,
            target_table
        )

        staging_count = staging_df.count()

        status = (
            "PASS"
            if source_count == staging_count
            else "FAIL"
        )

        validation_results.append({
            "SOURCE_TABLE": source_table,
            "STAGING_TABLE": target_table,
            "SOURCE_COUNT": source_count,
            "STAGING_COUNT": staging_count,
            "STATUS": status,
        })

        logger.info(
            "%s | Source: %s | Staging: %s | %s",
            source_table,
            source_count,
            staging_count,
            status
        )

    return validation_results


# ==========================================================
# 9. RUN FULL REFRESH EXTRACTION
# ==========================================================

def run_extraction(spark: SparkSession) -> list:
    """
    Menjalankan proses Full Refresh:

    1. Extract seluruh source table.
    2. Persist DataFrame dan hitung source count.
    3. Clear seluruh staging table.
    4. Load seluruh DataFrame ke staging.
    5. Validasi jumlah baris.
    """

    validate_extraction_config()

    extracted_data = {}
    source_counts = {}

    try:
        # ----------------------------------------------
        # STEP 1: EXTRACT & PRE-CHECK
        # ----------------------------------------------

        logger.info(
            "Starting extraction pre-check."
        )

        for source_table in TABLE_MAPPING:

            df = extract_table(
                spark,
                source_table
            )

            # Cache agar hasil ekstraksi yang dihitung
            # dapat digunakan kembali saat proses loading.
            df = df.persist(
                StorageLevel.MEMORY_AND_DISK
            )

            source_count = df.count()

            extracted_data[source_table] = df
            source_counts[source_table] = source_count

            logger.info(
                "Extracted %s rows from %s",
                source_count,
                source_table
            )

        # ----------------------------------------------
        # STEP 2: CLEAR STAGING
        # ----------------------------------------------

        clear_staging_tables()

        # ----------------------------------------------
        # STEP 3: LOAD TO STAGING
        # ----------------------------------------------

        logger.info(
            "Starting Full Refresh loading."
        )

        for source_table, target_table in TABLE_MAPPING.items():

            df = extracted_data[source_table]

            load_to_staging(
                df,
                target_table
            )

        # ----------------------------------------------
        # STEP 4: VALIDATION
        # ----------------------------------------------

        validation_results = validate_staging(
            spark,
            source_counts
        )

        failed_results = [
            result
            for result in validation_results
            if result["STATUS"] != "PASS"
        ]

        if failed_results:
            logger.error(
                "Extraction validation failed: %s table(s).",
                len(failed_results)
            )

            raise RuntimeError(
                "Source-staging validation failed."
            )

        logger.info(
            "Full Refresh extraction completed successfully."
        )

        return validation_results

    except Exception:
        logger.exception(
            "Full Refresh extraction process failed."
        )
        raise

    finally:
        # Melepas cache seluruh DataFrame.
        for df in extracted_data.values():
            df.unpersist()


# ==========================================================
# 10. MAIN ENTRY POINT
# ==========================================================

def main():

    spark = None

    try:
        validate_extraction_config()

        spark = create_spark_session()

        results = run_extraction(spark)

        logger.info(
            "Extraction completed. Validated tables: %s",
            len(results)
        )

    except Exception:
        logger.exception(
            "Northwind extraction pipeline failed."
        )
        raise

    finally:
        if spark is not None:
            spark.stop()
            logger.info("SparkSession stopped.")


if __name__ == "__main__":
    main()
