
"""
Northwind Fact Transformation Module
------------------------------------
Build FT_SPARK_ORDER_DETAIL from Curated Parquet
and Oracle Dimension tables using a validated Full Refresh load.

Source:
- Curated ORDERS
- Curated ORDER_DETAILS
- Curated PRODUCTS
- Oracle Dimension Tables

Target:
- MG_DATAWAREHOUSE.FT_SPARK_ORDER_DETAIL

Fact grain:
- One row per ORDER_ID and PRODUCT_ID.
"""

import os
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

from config.settings import (
    JDBC_URL,
    JDBC_DRIVER,
    JDBC_JAR,
    DW_SCHEMA,
    DW_USER,
    DW_PASSWORD,
    CURATED_PATH,
    SPARK_APP_NAME,
    get_jdbc_properties,
)

from config.logging_config import get_logger


logger = get_logger("fact")


# ==========================================================
# 1. CONFIGURATION
# ==========================================================

TARGET_FACT_TABLE = "FT_SPARK_ORDER_DETAIL"

CURATED_TABLES = [
    "ORDERS",
    "ORDER_DETAILS",
    "PRODUCTS",
]

DIMENSION_TABLES = {
    "CUSTOMER": "D_SPARK_CUSTOMER",
    "PRODUCT": "D_SPARK_PRODUCT",
    "EMPLOYEE": "D_SPARK_EMPLOYEE",
    "SUPPLIER": "D_SPARK_SUPPLIER",
    "SHIPPER": "D_SPARK_SHIPPER",
    "DATE": "D_SPARK_DATE",
}

FACT_REQUIRED_COLUMNS = [
    "ORDER_ID",
    "CUSTOMER_SK",
    "PRODUCT_SK",
    "EMPLOYEE_SK",
    "ORDER_DATE_SK",
    "UNIT_PRICE",
    "QUANTITY",
    "DISCOUNT",
    "EXTRACT_DATE_SK",
    "SUPPLIER_SK",
]


# ==========================================================
# 2. CONFIGURATION VALIDATION
# ==========================================================

def validate_fact_config():
    """Memvalidasi konfigurasi fact transformation."""

    required_config = {
        "JDBC_URL": JDBC_URL,
        "JDBC_DRIVER": JDBC_DRIVER,
        "DW_SCHEMA": DW_SCHEMA,
        "DW_USER": DW_USER,
        "DW_PASSWORD": DW_PASSWORD,
        "CURATED_PATH": CURATED_PATH,
    }

    missing = [
        name
        for name, value in required_config.items()
        if not value
    ]

    if missing:
        raise ValueError(
            f"Missing fact configuration: {missing}"
        )

    if not Path(JDBC_JAR).exists():
        raise FileNotFoundError(
            f"Oracle JDBC driver not found: {JDBC_JAR}"
        )

    curated_path = Path(CURATED_PATH)

    for table_name in CURATED_TABLES:
        table_path = curated_path / table_name

        if not table_path.exists():
            raise FileNotFoundError(
                f"Curated table not found: {table_path}"
            )

    logger.info("Fact configuration validated.")


# ==========================================================
# 3. SPARK SESSION
# ==========================================================

def create_spark_session():
    """Membuat SparkSession untuk fact transformation."""

    python_path = sys.executable
    jdbc_jar_path = str(JDBC_JAR)

    os.environ["PYSPARK_PYTHON"] = python_path
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

    spark = (
        SparkSession.builder
        .appName(f"{SPARK_APP_NAME}_Fact")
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

def load_curated_data(
    spark: SparkSession,
) -> dict:
    """Membaca tiga tabel Curated yang diperlukan."""

    curated_dfs = {}
    base_path = Path(CURATED_PATH)

    logger.info("Reading curated data.")

    for table_name in CURATED_TABLES:

        input_path = base_path / table_name

        df = (
            spark.read
            .parquet(str(input_path))
        )

        curated_dfs[table_name] = df

        row_count = df.count()

        logger.info(
            "Curated %s loaded: %s rows",
            table_name,
            row_count,
        )

    return curated_dfs


# ==========================================================
# 5. SOURCE VALIDATION
# ==========================================================

def validate_fact_sources(
    curated_dfs: dict,
):
    """
    Memvalidasi business key sumber fact:
    - Tidak boleh NULL.
    - Tidak boleh duplikat.
    """

    source_checks = {
        "ORDERS": {
            "key": ["ORDER_ID"],
        },
        "ORDER_DETAILS": {
            "key": ["ORDER_ID", "PRODUCT_ID"],
        },
        "PRODUCTS": {
            "key": ["PRODUCT_ID"],
        },
    }

    results = []

    logger.info("Starting fact source validation.")

    for table_name, config in source_checks.items():

        df = curated_dfs[table_name]
        key_columns = config["key"]

        null_condition = None

        for column_name in key_columns:

            condition = F.col(column_name).isNull()

            null_condition = (
                condition
                if null_condition is None
                else null_condition | condition
            )

        null_count = (
            df.filter(null_condition)
            .count()
        )

        duplicate_count = (
            df.groupBy(*key_columns)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        status = (
            "PASS"
            if null_count == 0 and duplicate_count == 0
            else "FAIL"
        )

        results.append({
            "TABLE_NAME": table_name,
            "NULL_COUNT": null_count,
            "DUPLICATE_COUNT": duplicate_count,
            "STATUS": status,
        })

        logger.info(
            "%s | NULL: %s | Duplicate: %s | %s",
            table_name,
            null_count,
            duplicate_count,
            status,
        )

        if status == "FAIL":
            raise ValueError(
                f"Fact source validation failed: {table_name}"
            )

    logger.info("All fact sources passed validation.")

    return results


# ==========================================================
# 6. BUILD ORDER BASE
# ==========================================================

def build_order_base(
    curated_dfs: dict,
) -> DataFrame:
    """Join ORDERS dan ORDER_DETAILS."""

    df_orders = curated_dfs["ORDERS"]
    df_order_details = curated_dfs["ORDER_DETAILS"]

    df_order_base = (
        df_orders.alias("o")
        .join(
            df_order_details.alias("od"),
            F.col("o.ORDER_ID") == F.col("od.ORDER_ID"),
            "inner",
        )
        .select(
            F.col("o.ORDER_ID").alias("ORDER_ID"),
            F.col("o.CUSTOMER_ID").alias("CUSTOMER_ID"),
            F.col("o.EMPLOYEE_ID").alias("EMPLOYEE_ID"),
            F.col("o.ORDER_DATE").alias("ORDER_DATE"),
            F.col("o.REQUIRED_DATE").alias("REQUIRED_DATE"),
            F.col("o.SHIPPED_DATE").alias("SHIPPED_DATE"),
            F.col("o.SHIP_VIA").alias("SHIP_VIA"),

            F.col("od.PRODUCT_ID").alias("PRODUCT_ID"),
            F.col("od.UNIT_PRICE").alias("UNIT_PRICE"),
            F.col("od.QUANTITY").alias("QUANTITY"),
            F.col("od.DISCOUNT").alias("DISCOUNT"),
        )
    )

    logger.info(
        "Order base created: %s rows",
        df_order_base.count(),
    )

    return df_order_base


# ==========================================================
# 7. JOIN PRODUCT ATTRIBUTES
# ==========================================================

def build_fact_stage(
    df_order_base: DataFrame,
    df_products: DataFrame,
) -> DataFrame:
    """
    Mengambil SUPPLIER_ID dan QUANTITY_PER_UNIT
    dari PRODUCTS.
    """

    product_source = df_products.select(
        "PRODUCT_ID",
        "SUPPLIER_ID",
        "QUANTITY_PER_UNIT",
    )

    df_fact_stage = (
        df_order_base.alias("f")
        .join(
            product_source.alias("p"),
            F.col("f.PRODUCT_ID") == F.col("p.PRODUCT_ID"),
            "left",
        )
        .select(
            F.col("f.*"),
            F.col("p.SUPPLIER_ID").alias("SUPPLIER_ID"),
            F.col("p.QUANTITY_PER_UNIT").alias(
                "QUANTITY_PER_UNIT"
            ),
        )
    )

    logger.info(
        "Fact stage created: %s rows",
        df_fact_stage.count(),
    )

    return df_fact_stage


# ==========================================================
# 8. READ DIMENSION TABLES
# ==========================================================

def load_dimension_tables(
    spark: SparkSession,
) -> dict:
    """Membaca keenam dimension dari Oracle DW."""

    dimension_dfs = {}
    dw_properties = get_jdbc_properties("dw")

    logger.info("Reading dimension tables.")

    for dimension_name, table_name in DIMENSION_TABLES.items():

        full_table_name = f"{DW_SCHEMA}.{table_name}"

        df = (
            spark.read
            .jdbc(
                url=JDBC_URL,
                table=full_table_name,
                properties=dw_properties,
            )
        )

        dimension_dfs[dimension_name] = df

        logger.info(
            "%s loaded: %s rows",
            dimension_name,
            df.count(),
        )

    return dimension_dfs


# ==========================================================
# 9. DIMENSION VALIDATION
# ==========================================================

def validate_dimension_tables(
    dimension_dfs: dict,
):
    """
    Memastikan business key dan surrogate key:
    - Tidak NULL.
    - Tidak duplikat.
    """

    dimension_checks = {
        "CUSTOMER": ("CUSTOMER_ID", "CUSTOMER_SK"),
        "PRODUCT": ("PRODUCT_ID", "PRODUCT_SK"),
        "EMPLOYEE": ("EMPLOYEE_ID", "EMPLOYEE_SK"),
        "SUPPLIER": ("SUPPLIER_ID", "SUPPLIER_SK"),
        "SHIPPER": ("SHIPPER_ID", "SHIPPER_SK"),
        "DATE": ("DATE_SK", "DATE_SK"),
    }

    logger.info("Starting dimension validation.")

    for name, (bk, sk) in dimension_checks.items():

        df = dimension_dfs[name]

        null_bk = (
            df.filter(F.col(bk).isNull())
            .count()
        )

        null_sk = (
            df.filter(F.col(sk).isNull())
            .count()
        )

        duplicate_bk = (
            df.groupBy(bk)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        duplicate_sk = (
            df.groupBy(sk)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        status = (
            "PASS"
            if (
                null_bk == 0
                and null_sk == 0
                and duplicate_bk == 0
                and duplicate_sk == 0
            )
            else "FAIL"
        )

        logger.info(
            "%s | NULL BK: %s | NULL SK: %s | "
            "DUP BK: %s | DUP SK: %s | %s",
            name,
            null_bk,
            null_sk,
            duplicate_bk,
            duplicate_sk,
            status,
        )

        if status == "FAIL":
            raise ValueError(
                f"Dimension validation failed: {name}"
            )

    logger.info("All dimensions passed validation.")


# ==========================================================
# 10. PREPARE DIMENSION DATAFRAMES
# ==========================================================

def prepare_dimension_dataframes(
    dimension_dfs: dict,
) -> dict:
    """Memilih kolom yang diperlukan untuk lookup."""

    return {
        "CUSTOMER": dimension_dfs["CUSTOMER"].select(
            "CUSTOMER_ID",
            "CUSTOMER_SK",
        ),

        "PRODUCT": dimension_dfs["PRODUCT"].select(
            "PRODUCT_ID",
            "PRODUCT_SK",
        ),

        "EMPLOYEE": dimension_dfs["EMPLOYEE"].select(
            "EMPLOYEE_ID",
            "EMPLOYEE_SK",
        ),

        "SUPPLIER": dimension_dfs["SUPPLIER"].select(
            "SUPPLIER_ID",
            "SUPPLIER_SK",
        ),

        "SHIPPER": dimension_dfs["SHIPPER"].select(
            "SHIPPER_ID",
            "SHIPPER_SK",
        ),

        "DATE": dimension_dfs["DATE"].select(
            F.col("DATE_SK").cast("long").alias("DATE_SK"),
            F.to_date(F.col("FULL_DATE")).alias("FULL_DATE"),
        ),
    }


# ==========================================================
# 11. ENSURE EXTRACT DATE EXISTS
# ==========================================================

def ensure_extract_date(
    spark: SparkSession,
    dimension_dfs: dict,
) -> tuple:
    """
    Memastikan tanggal extract tersedia pada D_SPARK_DATE.

    Jika belum tersedia, tanggal baru ditambahkan
    menggunakan JDBC append.
    """

    extract_date = date.today()
    extract_date_sk = int(
        extract_date.strftime("%Y%m%d")
    )

    logger.info(
        "Checking extract date: %s | DATE_SK: %s",
        extract_date,
        extract_date_sk,
    )

    dim_date = (
        dimension_dfs["DATE"]
        .select(
            F.col("DATE_SK").cast("long").alias("DATE_SK"),
            F.to_date("FULL_DATE").alias("FULL_DATE"),
        )
    )

    date_exists = (
        dim_date
        .filter(F.col("DATE_SK") == extract_date_sk)
        .count()
    )

    if date_exists == 0:

        logger.info(
            "Extract date not found. Inserting new date."
        )

        df_new_date = (
            spark.range(1)
            .select(
                F.lit(extract_date_sk)
                .cast("long")
                .alias("DATE_SK"),

                F.to_date(
                    F.lit(extract_date.isoformat())
                ).alias("FULL_DATE"),

                F.lit(extract_date.day)
                .cast("integer")
                .alias("DAY_NUMBER"),

                F.lit(extract_date.strftime("%A"))
                .alias("DAY_NAME"),

                F.lit(extract_date.month)
                .cast("integer")
                .alias("MONTH_NUMBER"),

                F.lit(extract_date.strftime("%B"))
                .alias("MONTH_NAME"),

                F.lit(
                    (extract_date.month - 1) // 3 + 1
                )
                .cast("integer")
                .alias("QUARTER_NUMBER"),

                F.lit(extract_date.year)
                .cast("integer")
                .alias("YEAR_NUMBER"),
            )
        )

        (
            df_new_date
            .coalesce(1)
            .write
            .mode("append")
            .jdbc(
                url=JDBC_URL,
                table=f"{DW_SCHEMA}.D_SPARK_DATE",
                properties=get_jdbc_properties("dw"),
            )
        )

        logger.info("Extract date inserted.")

    else:
        logger.info("Extract date already exists.")

    # Read ulang date dimension setelah pengecekan/insert.
    dimension_dfs["DATE"] = (
        spark.read
        .jdbc(
            url=JDBC_URL,
            table=f"{DW_SCHEMA}.D_SPARK_DATE",
            properties=get_jdbc_properties("dw"),
        )
    )

    dim_date = (
        dimension_dfs["DATE"]
        .select(
            F.col("DATE_SK").cast("long").alias("DATE_SK"),
            F.to_date("FULL_DATE").alias("FULL_DATE"),
        )
    )

    date_count = (
        dim_date
        .filter(F.col("DATE_SK") == extract_date_sk)
        .count()
    )

    if date_count != 1:
        raise ValueError(
            f"Extract date validation failed. "
            f"Expected 1 row, found {date_count}."
        )

    logger.info("Extract date validation passed.")

    return extract_date, extract_date_sk, dim_date


# ==========================================================
# 12. NON-DATE DIMENSION LOOKUP
# ==========================================================

def perform_dimension_lookup(
    df_fact_stage: DataFrame,
    dim_dfs: dict,
) -> DataFrame:
    """Melakukan lookup lima dimension non-date."""

    duplicate_columns = [
        column_name
        for column_name in set(df_fact_stage.columns)
        if df_fact_stage.columns.count(column_name) > 1
    ]

    if duplicate_columns:
        raise ValueError(
            f"Duplicate columns found: {duplicate_columns}"
        )

    # CUSTOMER LOOKUP
    df_fact_lookup = (
        df_fact_stage.alias("f")
        .join(
            dim_dfs["CUSTOMER"].alias("dc"),
            F.col("f.CUSTOMER_ID")
            == F.col("dc.CUSTOMER_ID"),
            "left",
        )
        .select(
            "f.*",
            F.col("dc.CUSTOMER_SK").alias("CUSTOMER_SK"),
        )
    )

    # PRODUCT LOOKUP
    df_fact_lookup = (
        df_fact_lookup.alias("f")
        .join(
            dim_dfs["PRODUCT"].alias("dp"),
            F.col("f.PRODUCT_ID")
            == F.col("dp.PRODUCT_ID"),
            "left",
        )
        .select(
            "f.*",
            F.col("dp.PRODUCT_SK").alias("PRODUCT_SK"),
        )
    )

    # EMPLOYEE LOOKUP
    df_fact_lookup = (
        df_fact_lookup.alias("f")
        .join(
            dim_dfs["EMPLOYEE"].alias("de"),
            F.col("f.EMPLOYEE_ID")
            == F.col("de.EMPLOYEE_ID"),
            "left",
        )
        .select(
            "f.*",
            F.col("de.EMPLOYEE_SK").alias("EMPLOYEE_SK"),
        )
    )

    # SUPPLIER LOOKUP
    df_fact_lookup = (
        df_fact_lookup.alias("f")
        .join(
            dim_dfs["SUPPLIER"].alias("ds"),
            F.col("f.SUPPLIER_ID")
            == F.col("ds.SUPPLIER_ID"),
            "left",
        )
        .select(
            "f.*",
            F.col("ds.SUPPLIER_SK").alias("SUPPLIER_SK"),
        )
    )

    # SHIPPER LOOKUP
    df_fact_lookup = (
        df_fact_lookup.alias("f")
        .join(
            dim_dfs["SHIPPER"].alias("dh"),
            F.col("f.SHIP_VIA")
            == F.col("dh.SHIPPER_ID"),
            "left",
        )
        .select(
            "f.*",
            F.col("dh.SHIPPER_SK").alias("SHIPPER_SK"),
        )
    )

    logger.info(
        "Non-date dimension lookup completed: %s rows",
        df_fact_lookup.count(),
    )

    return df_fact_lookup


# ==========================================================
# 13. DATE DIMENSION LOOKUP
# ==========================================================

def perform_date_lookup(
    df_fact_lookup: DataFrame,
    dim_date: DataFrame,
) -> DataFrame:
    """Melakukan lookup tiga role tanggal."""

    # ORDER DATE
    df_fact_dates = (
        df_fact_lookup.alias("f")
        .join(
            dim_date.alias("d_order"),
            F.to_date(F.col("f.ORDER_DATE"))
            == F.col("d_order.FULL_DATE"),
            "left",
        )
        .select(
            "f.*",
            F.col("d_order.DATE_SK").alias("ORDER_DATE_SK"),
        )
    )

    # REQUIRED DATE
    df_fact_dates = (
        df_fact_dates.alias("f")
        .join(
            dim_date.alias("d_required"),
            F.to_date(F.col("f.REQUIRED_DATE"))
            == F.col("d_required.FULL_DATE"),
            "left",
        )
        .select(
            "f.*",
            F.col("d_required.DATE_SK").alias(
                "REQUIRED_DATE_SK"
            ),
        )
    )

    # SHIPPED DATE
    df_fact_dates = (
        df_fact_dates.alias("f")
        .join(
            dim_date.alias("d_shipped"),
            F.to_date(F.col("f.SHIPPED_DATE"))
            == F.col("d_shipped.FULL_DATE"),
            "left",
        )
        .select(
            "f.*",
            F.col("d_shipped.DATE_SK").alias(
                "SHIPPED_DATE_SK"
            ),
        )
    )

    logger.info(
        "Date dimension lookup completed: %s rows",
        df_fact_dates.count(),
    )

    return df_fact_dates


# ==========================================================
# 14. LOOKUP VALIDATION
# ==========================================================

def validate_surrogate_key_lookup(
    df_fact_dates: DataFrame,
):
    """
    Mandatory SK:
    CUSTOMER_SK, PRODUCT_SK, EMPLOYEE_SK,
    SUPPLIER_SK, ORDER_DATE_SK.

    Optional SK:
    SHIPPER_SK, REQUIRED_DATE_SK, SHIPPED_DATE_SK.
    Jika source key/date tersedia, SK wajib ditemukan.
    """

    mandatory_sk_columns = [
        "CUSTOMER_SK",
        "PRODUCT_SK",
        "EMPLOYEE_SK",
        "SUPPLIER_SK",
        "ORDER_DATE_SK",
    ]

    mandatory_condition = None

    for column_name in mandatory_sk_columns:

        condition = F.col(column_name).isNull()

        mandatory_condition = (
            condition
            if mandatory_condition is None
            else mandatory_condition | condition
        )

    optional_condition = (
        (
            F.col("SHIP_VIA").isNotNull()
            & F.col("SHIPPER_SK").isNull()
        )
        |
        (
            F.col("REQUIRED_DATE").isNotNull()
            & F.col("REQUIRED_DATE_SK").isNull()
        )
        |
        (
            F.col("SHIPPED_DATE").isNotNull()
            & F.col("SHIPPED_DATE_SK").isNull()
        )
    )

    lookup_error_condition = (
        mandatory_condition | optional_condition
    )

    df_lookup_errors = df_fact_dates.filter(
        lookup_error_condition
    )

    lookup_error_count = df_lookup_errors.count()

    total_records = df_fact_dates.count()

    logger.info(
        "Lookup validation | Records: %s | Errors: %s",
        total_records,
        lookup_error_count,
    )

    if lookup_error_count > 0:

        df_lookup_errors.select(
            "ORDER_ID",
            "PRODUCT_ID",
            *mandatory_sk_columns,
            "SHIP_VIA",
            "SHIPPER_SK",
            "REQUIRED_DATE",
            "REQUIRED_DATE_SK",
            "SHIPPED_DATE",
            "SHIPPED_DATE_SK",
        ).show(20, truncate=False)

        raise ValueError(
            f"Surrogate key lookup failed: "
            f"{lookup_error_count} records."
        )

    logger.info("All surrogate key lookups passed.")


# ==========================================================
# 15. BUILD FINAL FACT DATAFRAME
# ==========================================================

def build_fact_dataframe(
    df_fact_dates: DataFrame,
    extract_date_sk: int,
) -> DataFrame:
    """Membentuk fact DataFrame sesuai struktur DDL."""

    df_fact = df_fact_dates.select(

        # Degenerate Dimension
        F.col("ORDER_ID").alias("ORDER_ID"),

        # Dimension Surrogate Keys
        F.col("CUSTOMER_SK").alias("CUSTOMER_SK"),
        F.col("PRODUCT_SK").alias("PRODUCT_SK"),
        F.col("EMPLOYEE_SK").alias("EMPLOYEE_SK"),
        F.col("SHIPPER_SK").alias("SHIPPER_SK"),

        # Date Surrogate Keys
        F.col("ORDER_DATE_SK").alias("ORDER_DATE_SK"),
        F.col("REQUIRED_DATE_SK").alias(
            "REQUIRED_DATE_SK"
        ),
        F.col("SHIPPED_DATE_SK").alias(
            "SHIPPED_DATE_SK"
        ),

        # Measures
        F.col("UNIT_PRICE").alias("UNIT_PRICE"),
        F.col("QUANTITY").alias("QUANTITY"),
        F.col("DISCOUNT").alias("DISCOUNT"),

        # ETL Extract Date
        F.lit(extract_date_sk)
        .cast("long")
        .alias("EXTRACT_DATE_SK"),

        # Supplier Surrogate Key
        F.col("SUPPLIER_SK").alias("SUPPLIER_SK"),

        # Product Descriptive Attribute
        F.col("QUANTITY_PER_UNIT").alias(
            "QUANTITY_PER_UNIT"
        ),
    )

    logger.info(
        "Final fact DataFrame created: %s rows",
        df_fact.count(),
    )

    return df_fact


# ==========================================================
# 16. FACT GRAIN VALIDATION
# ==========================================================

def validate_fact_grain(
    df_fact: DataFrame,
    df_order_details: DataFrame,
) -> dict:
    """
    Memastikan:
    - Jumlah fact sama dengan ORDER_DETAILS.
    - Grain ORDER_ID + PRODUCT_SK unik.
    - Required columns tidak NULL.
    """

    expected_count = df_order_details.count()
    actual_count = df_fact.count()

    duplicate_count = (
        df_fact
        .groupBy("ORDER_ID", "PRODUCT_SK")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    null_condition = None

    for column_name in FACT_REQUIRED_COLUMNS:

        condition = F.col(column_name).isNull()

        null_condition = (
            condition
            if null_condition is None
            else null_condition | condition
        )

    null_required_count = (
        df_fact
        .filter(null_condition)
        .count()
    )

    results = {
        "EXPECTED_ROWS": expected_count,
        "ACTUAL_ROWS": actual_count,
        "DUPLICATE_GRAIN": duplicate_count,
        "NULL_REQUIRED_FIELDS": null_required_count,
    }

    logger.info(
        "Fact grain validation: %s",
        results,
    )

    if expected_count != actual_count:
        raise ValueError(
            "Fact row count does not match ORDER_DETAILS."
        )

    if duplicate_count > 0:
        raise ValueError(
            "Duplicate fact grain detected."
        )

    if null_required_count > 0:
        raise ValueError(
            "NULL found in required fact columns."
        )

    logger.info("Fact grain validation passed.")

    return results


# ==========================================================
# 17. PREPARE TARGET FOR FULL REFRESH
# ==========================================================

def prepare_target_for_full_refresh(
    spark: SparkSession,
) -> str:
    """
    Mengosongkan target fact sebelum memuat snapshot terbaru.

    Fungsi ini dipanggil hanya setelah seluruh validasi source,
    dimension lookup, dan fact grain berhasil.

    DELETE digunakan agar struktur tabel dan constraint Oracle
    tetap dipertahankan (berbeda dengan JDBC overwrite yang dapat
    mencoba drop/create tabel).
    """

    target_table = f"{DW_SCHEMA}.{TARGET_FACT_TABLE}"

    # Catat kondisi target sebelum full refresh.
    df_existing = (
        spark.read
        .jdbc(
            url=JDBC_URL,
            table=target_table,
            properties=get_jdbc_properties("dw"),
        )
    )
    existing_count = df_existing.count()

    logger.warning(
        "FULL REFRESH started | Table: %s | Existing rows to delete: %s",
        target_table,
        existing_count,
    )

    # Eksekusi DELETE melalui JDBC DriverManager yang sudah tersedia
    # pada Spark driver melalui ojdbc11.jar.
    connection = None
    statement = None

    try:
        connection = spark._jvm.java.sql.DriverManager.getConnection(
            JDBC_URL,
            DW_USER,
            DW_PASSWORD,
        )
        connection.setAutoCommit(False)
        statement = connection.createStatement()

        deleted_count = statement.executeUpdate(
            f"DELETE FROM {target_table}"
        )
        connection.commit()

        logger.info(
            "FULL REFRESH delete committed | Table: %s | Deleted rows: %s",
            target_table,
            deleted_count,
        )

    except Exception:
        if connection is not None:
            try:
                connection.rollback()
            except Exception:
                logger.exception("Failed to rollback target DELETE.")

        logger.exception(
            "Failed to clear fact target for full refresh: %s",
            target_table,
        )
        raise

    finally:
        if statement is not None:
            try:
                statement.close()
            except Exception:
                logger.warning("Could not close Oracle DELETE statement.")

        if connection is not None:
            try:
                connection.close()
            except Exception:
                logger.warning("Could not close Oracle DELETE connection.")

    # Pastikan target benar-benar kosong sebelum proses append.
    df_after_delete = (
        spark.read
        .jdbc(
            url=JDBC_URL,
            table=target_table,
            properties=get_jdbc_properties("dw"),
        )
    )
    remaining_count = df_after_delete.count()

    if remaining_count != 0:
        raise RuntimeError(
            f"Full refresh preparation failed: {target_table} still "
            f"contains {remaining_count} rows after DELETE."
        )

    logger.info(
        "FULL REFRESH target preparation passed | Table: %s | Remaining rows: 0",
        target_table,
    )

    return target_table


# ==========================================================
# 18. LOAD FACT TO ORACLE
# ==========================================================

def load_fact_to_oracle(
    df_fact: DataFrame,
    target_table: str,
):
    """Memuat fact DataFrame ke Oracle DW."""

    logger.info(
        "Starting fact load to %s",
        target_table,
    )

    (
        df_fact.write
        .mode("append")
        .jdbc(
            url=JDBC_URL,
            table=target_table,
            properties=get_jdbc_properties("dw"),
        )
    )

    logger.info("Fact loading completed.")


# ==========================================================
# 19. POST LOAD VALIDATION
# ==========================================================

def validate_fact_after_load(
    spark: SparkSession,
    df_fact: DataFrame,
    target_table: str,
) -> dict:
    """Membandingkan jumlah baris source fact dan target."""

    df_loaded = (
        spark.read
        .jdbc(
            url=JDBC_URL,
            table=target_table,
            properties=get_jdbc_properties("dw"),
        )
    )

    source_count = df_fact.count()
    target_count = df_loaded.count()

    result = {
        "SOURCE_FACT_ROWS": source_count,
        "TARGET_FACT_ROWS": target_count,
        "STATUS": (
            "PASS"
            if source_count == target_count
            else "FAIL"
        ),
    }

    logger.info(
        "Post load validation: %s",
        result,
    )

    if result["STATUS"] == "FAIL":
        raise RuntimeError(
            "Post-load validation failed."
        )

    logger.info("Post-load validation passed.")

    return result


# ==========================================================
# 20. RUN FACT TRANSFORMATION
# ==========================================================

def run_fact_transformation(
    spark: SparkSession,
) -> dict:
    """Menjalankan seluruh proses fact transformation."""

    validate_fact_config()

    logger.info("=" * 65)
    logger.info("NORTHWIND FACT TRANSFORMATION")
    logger.info("=" * 65)

    curated_dfs = {}
    dimension_dfs = {}
    df_fact = None

    try:
        # STEP 1: Read Curated
        curated_dfs = load_curated_data(spark)

        # STEP 2: Validate source
        source_validation = validate_fact_sources(
            curated_dfs
        )

        # STEP 3: Build order base
        df_order_base = build_order_base(
            curated_dfs
        )

        # STEP 4: Join product attributes
        df_fact_stage = build_fact_stage(
            df_order_base,
            curated_dfs["PRODUCTS"],
        )

        # STEP 5: Read dimensions
        dimension_dfs = load_dimension_tables(
            spark
        )

        # STEP 6: Validate dimensions
        validate_dimension_tables(
            dimension_dfs
        )

        # STEP 7: Prepare dimensions
        dim_dfs = prepare_dimension_dataframes(
            dimension_dfs
        )

        # STEP 8: Ensure extract date
        (
            extract_date,
            extract_date_sk,
            dim_date,
        ) = ensure_extract_date(
            spark,
            dimension_dfs,
        )

        # STEP 9: Non-date dimension lookup
        df_fact_lookup = perform_dimension_lookup(
            df_fact_stage,
            dim_dfs,
        )

        # STEP 10: Date dimension lookup
        df_fact_dates = perform_date_lookup(
            df_fact_lookup,
            dim_date,
        )

        # STEP 11: Validate lookup
        validate_surrogate_key_lookup(
            df_fact_dates
        )

        # STEP 12: Build final fact
        df_fact = build_fact_dataframe(
            df_fact_dates,
            extract_date_sk,
        )

        # Persist fact because it is used for
        # multiple validation and loading actions.
        df_fact = df_fact.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        # STEP 13: Validate fact grain
        grain_validation = validate_fact_grain(
            df_fact,
            curated_dfs["ORDER_DETAILS"],
        )

        # STEP 14: Clear target only after all fact validations pass.
        target_table = prepare_target_for_full_refresh(
            spark
        )

        # STEP 15: Load the latest fact snapshot.
        load_fact_to_oracle(
            df_fact,
            target_table,
        )

        # STEP 16: Post-load validation
        post_load_validation = validate_fact_after_load(
            spark,
            df_fact,
            target_table,
        )

        logger.info(
            "Fact transformation completed successfully."
        )

        return {
            "source_validation": source_validation,
            "extract_date": extract_date,
            "extract_date_sk": extract_date_sk,
            "grain_validation": grain_validation,
            "post_load_validation": post_load_validation,
            "target_table": target_table,
        }

    except Exception:
        logger.exception(
            "Fact transformation process failed."
        )
        raise

    finally:
        if df_fact is not None:
            df_fact.unpersist()


# ==========================================================
# 21. MAIN ENTRY POINT
# ==========================================================

def main():

    spark = None

    try:
        validate_fact_config()

        spark = create_spark_session()

        results = run_fact_transformation(spark)

        logger.info(
            "Fact table: %s",
            results["target_table"],
        )

        logger.info(
            "Fact rows loaded: %s",
            results["post_load_validation"]["TARGET_FACT_ROWS"],
        )

    except Exception:
        logger.exception(
            "Northwind fact module failed."
        )
        raise

    finally:
        if spark is not None:
            spark.stop()
            logger.info("SparkSession stopped.")


if __name__ == "__main__":
    main()
