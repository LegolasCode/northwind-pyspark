"""Centralized SparkSession factory for the Northwind ETL project.

All ETL modules that require Spark should obtain their session through
get_spark_session() so Local and Standalone modes share one configuration.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Optional

from pyspark.sql import SparkSession

from config.settings import (
    SPARK_APP_NAME,
    SPARK_MODE,
    SPARK_MASTER_URL,
    SPARK_DRIVER_HOST,
    SPARK_DRIVER_BIND_ADDRESS,
    SPARK_EXECUTOR_CORES,
    SPARK_EXECUTOR_MEMORY,
    SPARK_MAX_CORES,
    SPARK_SHUFFLE_PARTITIONS,
    SPARK_JARS,
    SPARK_DRIVER_EXTRA_CLASSPATH,
)


def get_spark_session(app_name: Optional[str] = None) -> SparkSession:
    """Create or retrieve a SparkSession using the configured execution mode.

    In Standalone client mode, the Python process is the Driver. The Worker
    must be able to reach SPARK_DRIVER_HOST over the network.
    """
    mode = SPARK_MODE.upper()
    if mode not in {"LOCAL", "STANDALONE"}:
        raise ValueError(
            f"SPARK_MODE tidak valid: {mode!r}. Gunakan LOCAL atau STANDALONE."
        )

    if SPARK_EXECUTOR_CORES < 1 or SPARK_MAX_CORES < 1:
        raise ValueError("Konfigurasi core Spark harus bernilai minimal 1.")
    if SPARK_SHUFFLE_PARTITIONS < 1:
        raise ValueError("SPARK_SHUFFLE_PARTITIONS harus minimal 1.")

    python_executable = sys.executable
    os.environ["PYSPARK_PYTHON"] = python_executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_executable

    jdbc_jar = Path(SPARK_JARS)
    if not jdbc_jar.is_file():
        raise FileNotFoundError(f"Oracle JDBC JAR tidak ditemukan: {jdbc_jar}")

    builder = (
        SparkSession.builder
        .appName(app_name or SPARK_APP_NAME)
        .config("spark.jars", SPARK_JARS)
        .config("spark.driver.extraClassPath", SPARK_DRIVER_EXTRA_CLASSPATH)
        .config("spark.sql.shuffle.partitions", str(SPARK_SHUFFLE_PARTITIONS))
        .config("spark.pyspark.python", python_executable)
        .config("spark.pyspark.driver.python", python_executable)
    )

    if mode == "LOCAL":
        builder = builder.master("local[*]")
    else:
        if not SPARK_MASTER_URL.startswith("spark://"):
            raise ValueError(
                "SPARK_MASTER_URL harus menggunakan format spark://host:port."
            )
        if not SPARK_DRIVER_HOST:
            raise ValueError("SPARK_DRIVER_HOST wajib diisi pada mode STANDALONE.")

        builder = (
            builder
            .master(SPARK_MASTER_URL)
            .config("spark.driver.host", SPARK_DRIVER_HOST)
            .config("spark.driver.bindAddress", SPARK_DRIVER_BIND_ADDRESS)
            .config("spark.executor.cores", str(SPARK_EXECUTOR_CORES))
            .config("spark.executor.memory", SPARK_EXECUTOR_MEMORY)
            .config("spark.cores.max", str(SPARK_MAX_CORES))
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    actual_master = spark.sparkContext.master
    if mode == "STANDALONE" and actual_master.startswith("local"):
        spark.stop()
        raise RuntimeError(
            "SparkSession terbentuk dalam Local Mode, padahal SPARK_MODE=STANDALONE."
        )

    return spark
