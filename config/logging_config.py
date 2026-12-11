
import logging
import os
from logging.handlers import RotatingFileHandler

from config.settings import LOG_DIR


# ==========================================
# LOGGING CONFIGURATION
# ==========================================

LOG_FILE = LOG_DIR / "northwind_etl.log"

DEFAULT_LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

LOG_FORMAT = (
    "%(asctime)s | "
    "%(levelname)-8s | "
    "%(name)s | "
    "%(message)s"
)

DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def setup_logging(log_level=None):
    """
    Menginisialisasi logging untuk proyek Northwind PySpark DWH.

    Output:
    1. Console
    2. Rotating log file
    """

    # Pastikan direktori log tersedia
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    # Tentukan level logging
    selected_level = (log_level or DEFAULT_LOG_LEVEL).upper()

    numeric_level = getattr(logging, selected_level, None)

    if not isinstance(numeric_level, int):
        raise ValueError(
            f"Invalid logging level: {selected_level}"
        )

    # Logger utama proyek
    logger = logging.getLogger("northwind_etl")
    logger.setLevel(numeric_level)

    # Hindari handler duplikat
    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        fmt=LOG_FORMAT,
        datefmt=DATE_FORMAT
    )

    # ==========================================
    # CONSOLE HANDLER
    # ==========================================

    console_handler = logging.StreamHandler()
    console_handler.setLevel(numeric_level)
    console_handler.setFormatter(formatter)

    # ==========================================
    # ROTATING FILE HANDLER
    # ==========================================

    file_handler = RotatingFileHandler(
        filename=LOG_FILE,
        maxBytes=5 * 1024 * 1024,  # 5 MB
        backupCount=5,
        encoding="utf-8"
    )

    file_handler.setLevel(numeric_level)
    file_handler.setFormatter(formatter)

    # Pasang handler
    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    # Hindari duplikasi ke root logger
    logger.propagate = False

    logger.info("=" * 60)
    logger.info("NORTHWIND PYSPARK DATA WAREHOUSE")
    logger.info("Logging initialized")
    logger.info("Log file: %s", LOG_FILE)
    logger.info("=" * 60)

    return logger


def get_logger(name):
    """
    Mengambil logger untuk modul tertentu.

    Contoh:
        get_logger("extraction")
        get_logger("transformation")
    """

    root_logger = logging.getLogger("northwind_etl")

    if not root_logger.handlers:
        setup_logging()

    return root_logger.getChild(name)
