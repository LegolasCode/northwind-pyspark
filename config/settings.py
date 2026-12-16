
"""
Project Configuration
Northwind PySpark Data Warehouse

Centralized configuration for:
- Environment variables
- Oracle database connection
- JDBC driver
- Project directories
- ETL output paths
"""

import os
from pathlib import Path

from dotenv import load_dotenv


# ============================================================
# 1. PROJECT ROOT
# ============================================================

# Lokasi root proyek:
# NORTHWIND_PYSPARK_DWH/

PROJECT_ROOT = Path(__file__).resolve().parent.parent


# ============================================================
# 2. ENVIRONMENT CONFIGURATION
# ============================================================

ENV_FILE = PROJECT_ROOT / ".env"

# Membaca environment variables dari file .env
load_dotenv(dotenv_path=ENV_FILE, override=False)


def get_env(key: str, default=None, required: bool = False):
    """
    Membaca environment variable.

    Args:
        key       : Nama environment variable.
        default   : Nilai default jika tidak tersedia.
        required  : Jika True, error ketika nilainya kosong.
    """

    value = os.getenv(key, default)

    if required and (value is None or str(value).strip() == ""):
        raise ValueError(
            f"Environment variable '{key}' belum diatur "
            f"di file .env."
        )

    return value


# ============================================================
# 3. ORACLE CONNECTION CONFIGURATION
# ============================================================

ORACLE_HOST = get_env("ORACLE_HOST")
ORACLE_PORT = get_env("ORACLE_PORT", "1522")
ORACLE_SERVICE = get_env("ORACLE_SERVICE", "XEPDB1")


# Oracle JDBC URL
JDBC_URL = (
    f"jdbc:oracle:thin:@//"
    f"{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}"
)


# JDBC Driver
JDBC_JAR = PROJECT_ROOT / "drivers" / "ojdbc11.jar"

JDBC_DRIVER = "oracle.jdbc.OracleDriver"


# ============================================================
# 4. DATABASE SCHEMA CONFIGURATION
# ============================================================

# Source database credentials (jika diperlukan oleh koneksi sumber)
SOURCE_SCHEMA = get_env("SOURCE_SCHEMA")
SOURCE_USER = get_env("SOURCE_USER")
SOURCE_PASSWORD = get_env("SOURCE_PASSWORD")


# Oracle Staging
STAGING_SCHEMA = get_env("STAGING_SCHEMA", "MG_STAGING")
STAGING_USER = get_env("STAGING_USER")
STAGING_PASSWORD = get_env("STAGING_PASSWORD")


# Oracle Data Warehouse
DW_SCHEMA = get_env("DW_SCHEMA", "MG_DATAWAREHOUSE")
DW_USER = get_env("DW_USER")
DW_PASSWORD = get_env("DW_PASSWORD")


# ============================================================
# 5. ORACLE JDBC PROPERTIES
# ============================================================

def get_jdbc_properties(target: str) -> dict:
    """
    Menghasilkan JDBC properties sesuai database tujuan.

    Args:
        target: 'staging' atau 'dw'
    """

    target = target.lower()

    if target == "staging":
        username = STAGING_USER
        password = STAGING_PASSWORD

    elif target in ("dw", "datawarehouse"):
        username = DW_USER
        password = DW_PASSWORD

    else:
        raise ValueError(
            "Target harus 'staging' atau 'dw'."
        )

    if not username or not password:
        raise ValueError(
            f"Kredensial Oracle untuk target '{target}' "
            "belum lengkap di .env."
        )

    return {
        "user": username,
        "password": password,
        "driver": JDBC_DRIVER
    }


# ============================================================
# 6. PROJECT DIRECTORY CONFIGURATION
# ============================================================

DATA_DIR = PROJECT_ROOT / "data"

CURATED_DIR = DATA_DIR / "curated"

# Lokasi curated Northwind dataset
DEFAULT_CURATED_PATH = CURATED_DIR / "northwind"

# Memungkinkan path curated diubah melalui .env
CURATED_PATH_ENV = get_env("CURATED_PATH")

if CURATED_PATH_ENV:
    configured_path = Path(CURATED_PATH_ENV)

    CURATED_PATH = (
        configured_path
        if configured_path.is_absolute()
        else PROJECT_ROOT / configured_path
    )
else:
    CURATED_PATH = DEFAULT_CURATED_PATH


# Data Quality
DATA_QUALITY_DIR = DATA_DIR / "data_quality"

DQC_REPORT_PATH = (
    DATA_QUALITY_DIR / "Northwind_DQC_Report.xlsx"
)


# Logs
LOG_DIR = PROJECT_ROOT / "logs"


# SQL
SQL_DIR = PROJECT_ROOT / "sql"


# Notebooks
NOTEBOOK_DIR = PROJECT_ROOT / "notebooks"


# Source code
SRC_DIR = PROJECT_ROOT / "src"


# Tests
TEST_DIR = PROJECT_ROOT / "tests"


# ============================================================
# 7. SPARK CONFIGURATION
# ============================================================

SPARK_APP_NAME = get_env(
    "SPARK_APP_NAME",
    "Northwind_PySpark_DataWarehouse",
)

# Pilihan mode: LOCAL atau STANDALONE.
SPARK_MODE = get_env("SPARK_MODE", "LOCAL").strip().upper()

# Alamat Spark Master untuk mode Standalone.
SPARK_MASTER_URL = get_env(
    "SPARK_MASTER_URL",
    "spark://192.168.56.1:7077",
).strip()

# Driver berjalan pada komputer yang menjalankan proses Python (client mode).
SPARK_DRIVER_HOST = get_env(
    "SPARK_DRIVER_HOST",
    "192.168.56.1",
).strip()
SPARK_DRIVER_BIND_ADDRESS = get_env(
    "SPARK_DRIVER_BIND_ADDRESS",
    "0.0.0.0",
).strip()

# Batas resource aplikasi. Sesuaikan dengan kapasitas Worker.
SPARK_EXECUTOR_CORES = int(get_env("SPARK_EXECUTOR_CORES", "1"))
SPARK_EXECUTOR_MEMORY = get_env("SPARK_EXECUTOR_MEMORY", "1g").strip()
SPARK_MAX_CORES = int(get_env("SPARK_MAX_CORES", "2"))
SPARK_SHUFFLE_PARTITIONS = int(
    get_env("SPARK_SHUFFLE_PARTITIONS", "8")
)

SPARK_JARS = str(JDBC_JAR)
SPARK_DRIVER_EXTRA_CLASSPATH = str(JDBC_JAR)


# ============================================================
# 8. DIRECTORY INITIALIZATION
# ============================================================

def create_required_directories():
    """
    Membuat direktori output yang diperlukan jika belum tersedia.

    Tidak menghapus atau mengubah data yang sudah ada.
    """

    directories = [
        LOG_DIR,
        DATA_QUALITY_DIR,
        CURATED_DIR
    ]

    for directory in directories:
        directory.mkdir(
            parents=True,
            exist_ok=True
        )


# ============================================================
# 9. CONFIGURATION VALIDATION
# ============================================================

def validate_project_config(
    check_database: bool = False,
    check_jdbc: bool = True
):
    """
    Memeriksa kelengkapan konfigurasi proyek.

    check_database:
        Memeriksa kredensial staging dan DW.

    check_jdbc:
        Memeriksa keberadaan JDBC driver.
    """

    errors = []

    # Oracle connection
    if not ORACLE_HOST:
        errors.append("ORACLE_HOST belum dikonfigurasi.")

    if not ORACLE_PORT:
        errors.append("ORACLE_PORT belum dikonfigurasi.")

    if not ORACLE_SERVICE:
        errors.append("ORACLE_SERVICE belum dikonfigurasi.")

    # JDBC driver
    if check_jdbc and not JDBC_JAR.exists():
        errors.append(
            f"Oracle JDBC driver tidak ditemukan: {JDBC_JAR}"
        )

    # Database credentials
    if check_database:

        required_credentials = {
            "STAGING_USER": STAGING_USER,
            "STAGING_PASSWORD": STAGING_PASSWORD,
            "DW_USER": DW_USER,
            "DW_PASSWORD": DW_PASSWORD
        }

        for key, value in required_credentials.items():
            if not value:
                errors.append(
                    f"{key} belum dikonfigurasi."
                )

    if errors:
        raise RuntimeError(
            "Konfigurasi proyek tidak valid:\n- "
            + "\n- ".join(errors)
        )

    return True


# ============================================================
# 10. CONFIGURATION SUMMARY
# ============================================================

def show_project_config():
    """
    Menampilkan ringkasan konfigurasi tanpa password.
    """

    print("=" * 65)
    print("NORTHWIND PYSPARK DATA WAREHOUSE - CONFIGURATION")
    print("=" * 65)

    print(f"Project Root       : {PROJECT_ROOT}")
    print(f"Environment File   : {ENV_FILE}")

    print("\nORACLE CONNECTION")
    print(f"Oracle Host        : {ORACLE_HOST}")
    print(f"Oracle Port        : {ORACLE_PORT}")
    print(f"Oracle Service     : {ORACLE_SERVICE}")
    print(f"JDBC URL           : {JDBC_URL}")

    print("\nDATABASE SCHEMAS")
    print(f"Staging Schema     : {STAGING_SCHEMA}")
    print(f"DW Schema          : {DW_SCHEMA}")

    print("\nPROJECT PATHS")
    print(f"JDBC Driver        : {JDBC_JAR}")
    print("\nSPARK CONFIGURATION")
    print(f"Spark Mode         : {SPARK_MODE}")
    print(f"Spark Master       : {SPARK_MASTER_URL if SPARK_MODE == 'STANDALONE' else 'local[*]'}")
    print(f"Driver Host        : {SPARK_DRIVER_HOST}")
    print(f"Executor Cores     : {SPARK_EXECUTOR_CORES}")
    print(f"Executor Memory    : {SPARK_EXECUTOR_MEMORY}")
    print(f"Maximum Cores      : {SPARK_MAX_CORES}")
    print(f"Curated Path       : {CURATED_PATH}")
    print(f"DQC Report         : {DQC_REPORT_PATH}")
    print(f"Log Directory      : {LOG_DIR}")

    print("=" * 65)
