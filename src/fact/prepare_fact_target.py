"""
Northwind Full Refresh Preparation
----------------------------------
Mengosongkan fact table sebelum dimension di-refresh agar
foreign key dari fact ke dimension tidak menghalangi DELETE.
"""

import oracledb

from config.settings import (
    DW_SCHEMA,
    DW_USER,
    DW_PASSWORD,
    ORACLE_HOST,
    ORACLE_PORT,
    ORACLE_SERVICE,
)
from config.logging_config import get_logger


logger = get_logger("prepare_full_refresh")

TARGET_FACT_TABLE = "FT_SPARK_ORDER_DETAIL"


def clear_fact_target() -> int:
    """Menghapus seluruh baris fact dan mempertahankan struktur Oracle."""

    target_table = f"{DW_SCHEMA}.{TARGET_FACT_TABLE}"
    connection = None

    try:
        connection = oracledb.connect(
            user=DW_USER,
            password=DW_PASSWORD,
            dsn=f"{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}",
        )

        with connection.cursor() as cursor:
            cursor.execute(f"DELETE FROM {target_table}")
            deleted_rows = cursor.rowcount

        connection.commit()

        logger.info(
            "FULL REFRESH preparation completed | "
            "Table: %s | Deleted rows: %s",
            target_table,
            deleted_rows,
        )

        return deleted_rows

    except Exception:
        if connection is not None:
            connection.rollback()

        logger.exception(
            "Failed to clear fact target before dimension refresh: %s",
            target_table,
        )
        raise

    finally:
        if connection is not None:
            connection.close()


def main() -> None:
    logger.info("=" * 65)
    logger.info("NORTHWIND FULL REFRESH PREPARATION")
    logger.info("=" * 65)

    deleted_rows = clear_fact_target()

    logger.info(
        "Fact target is ready for dimension refresh. Deleted rows: %s",
        deleted_rows,
    )


if __name__ == "__main__":
    main()
