"""
Northwind PySpark Data Warehouse - ETL Pipeline Orchestrator
------------------------------------------------------------
Menjalankan seluruh proses ETL secara berurutan:

1. Extraction                  -> Oracle Staging
2. Data Quality                -> validasi Oracle Staging
3. Data Transformation         -> Curated Parquet
4. Prepare Full Refresh        -> clear fact table before dimensions
5. Dimension Transformation    -> Oracle Data Warehouse dimensions
6. Fact Transformation         -> Oracle Data Warehouse fact
7. Data Warehouse Validation   -> validasi hasil akhir

Usage:
    python run_pipeline.py

Setiap modul dijalankan sebagai proses Python terpisah agar SparkSession
pada satu tahap tidak mengganggu tahap berikutnya.
"""

from __future__ import annotations

import subprocess
import sys
import time

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import List, Optional

from config.logging_config import get_logger


# ==========================================================
# 1. PIPELINE CONFIGURATION
# ==========================================================

PROJECT_ROOT = Path(__file__).resolve().parent

PIPELINE_STEPS = [
    ("EXTRACTION", "src.extraction.extract_to_staging"),
    ("DATA QUALITY", "src.quality.data_quality"),
    ("DATA TRANSFORMATION", "src.transformation.data_transformation"),
    ("PREPARE FULL REFRESH", "src.fact.prepare_fact_target"),
    ("DIMENSION TRANSFORMATION", "src.dimension.transform_dimension"),
    ("FACT TRANSFORMATION", "src.fact.transform_fact"),
    ("DATA WAREHOUSE VALIDATION", "src.validation.datawarehouse_validation"),
]

logger = get_logger("pipeline")


@dataclass
class StepResult:
    """Menyimpan hasil eksekusi satu tahap pipeline."""

    name: str
    module: str
    status: str
    duration_seconds: float
    return_code: Optional[int] = None
    error: Optional[str] = None


# ==========================================================
# 2. PIPELINE UTILITIES
# ==========================================================

def format_duration(seconds: float) -> str:
    """Mengubah durasi detik menjadi format yang mudah dibaca."""

    minutes, remaining_seconds = divmod(seconds, 60)

    if minutes >= 1:
        return f"{int(minutes)}m {remaining_seconds:.2f}s"

    return f"{remaining_seconds:.2f}s"


def validate_pipeline_configuration() -> None:
    """Memastikan root project dan seluruh modul tersedia."""

    if not PROJECT_ROOT.exists():
        raise FileNotFoundError(
            f"Project root not found: {PROJECT_ROOT}"
        )

    missing_modules = []

    for step_name, module_name in PIPELINE_STEPS:
        module_path = (
            PROJECT_ROOT
            / Path(*module_name.split("."))
        ).with_suffix(".py")

        if not module_path.is_file():
            missing_modules.append(
                f"{step_name}: {module_path}"
            )

    if missing_modules:
        details = "\n".join(missing_modules)

        raise FileNotFoundError(
            "Pipeline module(s) not found:\n"
            f"{details}"
        )

    logger.info("Pipeline configuration validated.")
    logger.info("Project root: %s", PROJECT_ROOT)
    logger.info("Python executable: %s", sys.executable)


# ==========================================================
# 3. EXECUTE PIPELINE STEP
# ==========================================================

def run_step(
    step_name: str,
    module_name: str,
) -> StepResult:
    """
    Menjalankan satu modul ETL sebagai subprocess.

    Output modul diteruskan langsung ke terminal sehingga log Spark
    dan pesan proses tetap terlihat selama pipeline berjalan.
    """

    command = [
        sys.executable,
        "-m",
        module_name,
    ]

    logger.info("=" * 75)
    logger.info("STARTING STEP: %s", step_name)
    logger.info("Module : %s", module_name)
    logger.info("Command: %s", " ".join(command))
    logger.info("=" * 75)

    start_time = time.perf_counter()

    try:
        completed_process = subprocess.run(
            command,
            cwd=str(PROJECT_ROOT),
            check=True,
        )

        duration = time.perf_counter() - start_time

        logger.info(
            "STEP SUCCESS: %s | Duration: %s",
            step_name,
            format_duration(duration),
        )

        return StepResult(
            name=step_name,
            module=module_name,
            status="SUCCESS",
            duration_seconds=duration,
            return_code=completed_process.returncode,
        )

    except subprocess.CalledProcessError as exc:
        duration = time.perf_counter() - start_time

        logger.exception(
            "STEP FAILED: %s | Return code: %s | Duration: %s",
            step_name,
            exc.returncode,
            format_duration(duration),
        )

        return StepResult(
            name=step_name,
            module=module_name,
            status="FAILED",
            duration_seconds=duration,
            return_code=exc.returncode,
            error=str(exc),
        )

    except KeyboardInterrupt:
        duration = time.perf_counter() - start_time

        logger.warning(
            "STEP INTERRUPTED: %s | Duration: %s",
            step_name,
            format_duration(duration),
        )

        raise


# ==========================================================
# 4. PIPELINE SUMMARY
# ==========================================================

def log_pipeline_summary(
    results: List[StepResult],
    total_duration: float,
) -> None:
    """Mencatat ringkasan seluruh tahap pipeline."""

    success_count = sum(
        result.status == "SUCCESS"
        for result in results
    )

    failed_count = sum(
        result.status == "FAILED"
        for result in results
    )

    logger.info("")
    logger.info("=" * 75)
    logger.info("NORTHWIND ETL PIPELINE SUMMARY")
    logger.info("=" * 75)

    for index, result in enumerate(results, start=1):
        logger.info(
            "%s. %-30s | %-7s | %s",
            index,
            result.name,
            result.status,
            format_duration(result.duration_seconds),
        )

        if result.return_code is not None:
            logger.info(
                "   Return code: %s",
                result.return_code,
            )

        if result.error:
            logger.error(
                "   Error: %s",
                result.error,
            )

    logger.info("-" * 75)
    logger.info("Total steps   : %s", len(results))
    logger.info("Successful    : %s", success_count)
    logger.info("Failed        : %s", failed_count)
    logger.info(
        "Total duration: %s",
        format_duration(total_duration),
    )

    if failed_count == 0:
        logger.info("PIPELINE STATUS: SUCCESS")
    else:
        logger.error("PIPELINE STATUS: FAILED")

    logger.info("=" * 75)


# ==========================================================
# 5. MAIN PIPELINE
# ==========================================================

def main() -> int:
    """Menjalankan seluruh tahapan ETL secara berurutan."""

    pipeline_start = time.perf_counter()
    pipeline_started_at = datetime.now()

    results: List[StepResult] = []

    logger.info("")
    logger.info("#" * 75)
    logger.info("NORTHWIND PYSPARK DATA WAREHOUSE PIPELINE")
    logger.info("Started at: %s", pipeline_started_at.isoformat(timespec="seconds"))
    logger.info("#" * 75)

    try:
        validate_pipeline_configuration()

        for step_name, module_name in PIPELINE_STEPS:
            result = run_step(
                step_name,
                module_name,
            )

            results.append(result)

            # Fail-fast: hentikan pipeline jika satu tahap gagal.
            if result.status == "FAILED":
                logger.error(
                    "Pipeline stopped because step '%s' failed.",
                    step_name,
                )
                break

        total_duration = time.perf_counter() - pipeline_start

        log_pipeline_summary(
            results,
            total_duration,
        )

        return 0 if all(
            result.status == "SUCCESS"
            for result in results
        ) and len(results) == len(PIPELINE_STEPS) else 1

    except KeyboardInterrupt:
        total_duration = time.perf_counter() - pipeline_start

        logger.warning("Pipeline execution interrupted by user.")

        log_pipeline_summary(
            results,
            total_duration,
        )

        return 130

    except Exception:
        total_duration = time.perf_counter() - pipeline_start

        logger.exception("Pipeline initialization failed.")

        log_pipeline_summary(
            results,
            total_duration,
        )

        return 1


if __name__ == "__main__":
    sys.exit(main())
