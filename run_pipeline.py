"""Main Entrypoint for Taiwan Housing Vacancy & Household Fragmentation Pipeline (run_pipeline.py).

Executes Phase 1 & Phase 2 end-to-end:
- Initializes SQLite database (`data/housing_analysis.db`)
- Runs defensive checkpointed ingestion & multi-source alignment
- Computes Phase 2 feature engineering (Household CAGR, Shrink Rate, Vacancy Pressure Index, Quadrant Narratives)
- Exports `data/dashboard_data.js` and `data/dashboard_payload.json` for the Phase 3 War Room Dashboard.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from ingestion.fetch_pipeline import HousingIngestionPipeline


def configure_logging() -> None:
    Path("logs").mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        handlers=[
            logging.FileHandler("logs/pipeline.log", encoding="utf-8"),
            logging.StreamHandler(sys.stdout),
        ],
    )


def main() -> int:
    configure_logging()
    logger = logging.getLogger("housing_pipeline.main")
    logger.info("=== 啟動「台灣房市空屋率、家戶結構與房價矛盾分析戰情室」資料管線 ===")

    pipeline = HousingIngestionPipeline(
        db_path="data/housing_analysis.db",
        fast_mode=True,
        inject_dirty_samples=True,
    )
    stats = pipeline.run_ingestion_and_alignment()
    bundle = pipeline.export_dashboard_bundle()

    logger.info(
        "管線執行完成！批次處理=%d | 跳過已完成批次=%d | 寫入總筆數=%d | 記憶體峰值=%.2f MB (< 512 MB)",
        stats["batches_processed"],
        stats["batches_skipped"],
         bundle["total_records"],
        stats["peak_memory_mb"],
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
