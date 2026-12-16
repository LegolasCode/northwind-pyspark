"""
Smoke test untuk menguji koneksi PySpark ke Spark Standalone.

Jalankan dari root project NORTHWIND_PYSPARK_DWH:
    python spark_standalone_test.py

Untuk membiarkan aplikasi tetap hidup sementara agar Spark UI dapat diperiksa:
    python spark_standalone_test.py --hold

Environment variable opsional:
    SPARK_MASTER_URL  default: spark://192.168.56.1:7077
    SPARK_DRIVER_HOST default: 192.168.56.1
"""

from __future__ import annotations

import argparse
import os
import socket
import sys
from collections.abc import Iterator
from typing import Any

EXPECTED_SPARK_VERSION = "4.3.0"
DEFAULT_MASTER_URL = "spark://192.168.56.1:7077"
DEFAULT_DRIVER_HOST = "192.168.56.1"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Test koneksi dan eksekusi PySpark pada Spark Standalone."
    )
    parser.add_argument(
        "--hold",
        action="store_true",
        help="Tahan aplikasi sampai Enter ditekan agar Spark UI bisa diperiksa.",
    )
    return parser.parse_args()


def inspect_partition(
    partition_id: int,
    rows: Iterator[Any],
) -> Iterator[tuple[int, int, str]]:
    """Mengembalikan jumlah baris dan hostname untuk setiap partition."""
    row_count = sum(1 for _ in rows)
    yield partition_id, row_count, socket.gethostname()


def main() -> int:
    args = parse_args()

    try:
        import pyspark
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F
    except ImportError as exc:
        print(
            "[ERROR] PySpark belum terpasang pada Python environment aktif.",
            file=sys.stderr,
        )
        print("Aktifkan .venv proyek lalu instal dependency yang sesuai.", file=sys.stderr)
        print(f"Detail: {exc}", file=sys.stderr)
        return 1

    installed_version = pyspark.__version__
    print("=" * 72)
    print("NORTHWIND - SPARK STANDALONE SMOKE TEST")
    print("=" * 72)
    print(f"Python          : {sys.version.split()[0]}")
    print(f"PySpark         : {installed_version}")
    print(f"Expected Spark  : {EXPECTED_SPARK_VERSION}")

    if installed_version != EXPECTED_SPARK_VERSION:
        print(
            "\n[ERROR] Versi PySpark tidak sama dengan versi Spark Standalone "
            f"yang ditargetkan ({EXPECTED_SPARK_VERSION})."
        )
        print(
            f"PySpark aktif: {installed_version}. "
            "Jangan lanjutkan pengujian sebelum versi client dan cluster diselaraskan."
        )
        print(
            "Jika memang distribusi Master/Worker menggunakan versi lain, "
            "sesuaikan EXPECTED_SPARK_VERSION setelah memverifikasi versinya."
        )
        return 1

    master_url = os.getenv("SPARK_MASTER_URL", DEFAULT_MASTER_URL)
    driver_host = os.getenv("SPARK_DRIVER_HOST", DEFAULT_DRIVER_HOST)

    # Pada mode client, Driver berjalan pada proses Python ini.
    # Worker perlu dapat menghubungi alamat Driver tersebut.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    print(f"Master URL      : {master_url}")
    print(f"Driver host     : {driver_host}")
    print(f"Python worker   : {os.environ['PYSPARK_PYTHON']}")
    print("-" * 72)

    spark = None

    try:
        spark = (
            SparkSession.builder
            .appName("NorthwindSparkStandaloneSmokeTest")
            .master(master_url)
            .config("spark.driver.host", driver_host)
            .config("spark.driver.bindAddress", "0.0.0.0")
            .config("spark.executor.cores", "1")
            .config("spark.executor.memory", "1g")
            .config("spark.cores.max", "2")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )

        sc = spark.sparkContext
        sc.setLogLevel("WARN")

        print("[PASS] SparkSession berhasil dibuat.")
        print(f"Application ID  : {sc.applicationId}")
        print(f"Connected master: {sc.master}")
        print(f"Default parallelism: {sc.defaultParallelism}")

        if sc.master.startswith("local"):
            raise RuntimeError(
                "Spark berjalan dalam local mode, bukan melalui Spark Standalone."
            )

        # Uji 1: jalankan task pada beberapa partition melalui cluster.
        print("\n[TEST 1] Menjalankan task terdistribusi...")
        partition_results = (
            sc.parallelize(range(1, 1001), 4)
            .mapPartitionsWithIndex(inspect_partition)
            .collect()
        )
        partition_results.sort(key=lambda item: item[0])

        for partition_id, row_count, hostname in partition_results:
            print(
                f"  Partition {partition_id}: "
                f"{row_count} rows, executor host={hostname}"
            )

        processed_rows = sum(item[1] for item in partition_results)
        if processed_rows != 1000 or len(partition_results) != 4:
            raise RuntimeError(
                "Hasil pengujian partition tidak sesuai: "
                f"{processed_rows} rows pada {len(partition_results)} partitions."
            )
        print("[PASS] Empat partition berhasil diproses.")

        # Uji 2: uji DataFrame API dan operasi agregasi Spark SQL.
        print("\n[TEST 2] Menguji DataFrame, shuffle, dan aggregation...")
        result = (
            spark.range(1, 1001)
            .repartition(4)
            .agg(
                F.count("*").alias("row_count"),
                F.sum("id").alias("sum_id"),
            )
            .first()
        )

        row_count = result["row_count"]
        sum_id = result["sum_id"]
        print(f"  Row count : {row_count}")
        print(f"  Sum(id)   : {sum_id}")

        if row_count != 1000 or sum_id != 500500:
            raise RuntimeError(
                f"Hasil agregasi tidak sesuai: row_count={row_count}, sum_id={sum_id}"
            )
        print("[PASS] DataFrame dan aggregation berhasil.")

        print("\n" + "=" * 72)
        print("[SUCCESS] Spark Standalone smoke test berhasil.")
        print("Periksa Master UI untuk memastikan aplikasi dan Worker terdaftar.")
        print("Spark Application UI biasanya tersedia pada http://localhost:4040")
        print("=" * 72)

        if args.hold:
            input(
                "\nAplikasi dipertahankan agar UI dapat diperiksa. "
                "Tekan Enter untuk menghentikan SparkSession..."
            )

        return 0

    except Exception as exc:
        print(f"\n[FAILED] Pengujian Spark Standalone gagal: {exc}", file=sys.stderr)
        print(
            "Periksa terminal Master/Worker, alamat Driver, firewall, "
            "versi Spark/PySpark, dan log aplikasi.",
            file=sys.stderr,
        )
        return 1

    finally:
        if spark is not None:
            spark.stop()
            print("\nSparkSession dihentikan.")


if __name__ == "__main__":
    raise SystemExit(main())
