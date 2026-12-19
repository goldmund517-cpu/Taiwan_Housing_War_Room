"""Automated Verification Suite for Phase 4 (tests/test_verification.py).

Verifies all Non-Negotiable Constraints:
1. Memory Guard: Peak RSS memory strictly < 512 MB across full pipeline execution.
2. Stateful Checkpoints: Interrupted ingestion resumes cleanly from SQLite checkpoint state,
   skipping COMPLETED (year, county_code) batches without duplicate requests.
3. Data Integrity & Anti-Banning:
   - Composite Primary Key (year, county_code, town_code) has 0 duplicate records.
   - Domain constraints strictly respected (0 <= vacancy_rate <= 100, 1.0 <= avg_household_size <= 10.0,
     population > 0, households > 0).
   - Malformed / extreme dirty records are intercepted and logged to `logs/integrity_errors.log`.
   - ControlledHttpClient enforces exponential backoff [2, 4, 8, 16, 32]s and 60s cooldown after 3 failures.
"""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List

from core.checkpoint import CheckpointManager
from core.memory_guard import MemoryGuard
from ingestion.client import ControlledHttpClient
from ingestion.fetch_pipeline import HousingIngestionPipeline
from models.schema import INTEGRITY_LOG_PATH, validate_record_safely


class TestHousingWarRoomVerification(unittest.TestCase):
    """End-to-end verification test suite for Phase 4 delivery."""

    def test_01_memory_peak_under_512mb_and_full_pipeline_integrity(self) -> None:
        """Verify full pipeline runs under 512 MB RAM and populates SQLite without duplicates or domain violations."""
        db_file = Path("data/housing_analysis.db")
        if db_file.exists():
            db_file.unlink()

        pipeline = HousingIngestionPipeline(
            db_path=db_file,
            fast_mode=True,
            inject_dirty_samples=True,
        )
        stats = pipeline.run_ingestion_and_alignment()
        bundle = pipeline.export_dashboard_bundle()

        # 1. Verify Memory Guard (< 512 MB)
        self.assertLess(
            stats["peak_memory_mb"],
            512.0,
            f"Peak memory {stats['peak_memory_mb']} MB exceeded 512 MB limit!",
        )
        self.assertGreater(bundle["total_records"], 500)

        # 2. Verify Composite Primary Key uniqueness & Domain Integrity in SQLite
        conn = sqlite3.connect("data/housing_analysis.db")
        try:
            total_rows = conn.execute("SELECT COUNT(*) FROM housing_macro_insights;").fetchone()[0]
            distinct_pk_rows = conn.execute(
                "SELECT COUNT(DISTINCT year || '-' || county_code || '-' || town_code) FROM housing_macro_insights;"
            ).fetchone()[0]
            self.assertEqual(total_rows, distinct_pk_rows, "Duplicate composite primary keys found!")
            self.assertEqual(total_rows, 560, "Expected 10 years * 56 MOI standard districts = 560 rows")

            # Verify zero domain violations in SQLite
            violations = conn.execute(
                """
                SELECT COUNT(*) FROM housing_macro_insights
                WHERE vacancy_rate < 0.0 OR vacancy_rate > 100.0
                   OR avg_household_size < 1.0 OR avg_household_size > 10.0
                   OR population <= 0 OR households <= 0 OR housing_stock <= 0;
                """
            ).fetchone()[0]
            self.assertEqual(violations, 0, f"Found {violations} domain integrity violations in DB!")
        finally:
            conn.close()

        # 3. Verify dirty records were intercepted and logged to logs/integrity_errors.log
        self.assertTrue(INTEGRITY_LOG_PATH.exists(), "logs/integrity_errors.log was not created!")
        log_text = INTEGRITY_LOG_PATH.read_text(encoding="utf-8")
        self.assertIn("REJECTED_PAYLOAD", log_text)
        self.assertIn("99999999", log_text)

    def test_02_stateful_checkpoint_interruption_and_resume(self) -> None:
        """Simulate interruption after 5 batches and verify restart skips COMPLETED batches."""
        with tempfile.TemporaryDirectory() as tmpdir:
            temp_db = Path(tmpdir) / "test_checkpoint.db"
            test_years = [2024, 2025]
            test_counties = ["63000", "65000", "68000", "66000"]  # 2 * 4 = 8 total batches

            # Run 1: Interrupt after 3 batches
            p1 = HousingIngestionPipeline(
                db_path=temp_db, fast_mode=True, inject_dirty_samples=False
            )
            res1 = p1.run_ingestion_and_alignment(
                years=test_years, county_codes=test_counties, stop_after_batches=3
            )
            self.assertEqual(res1["batches_processed"], 3)
            self.assertEqual(res1["batches_skipped"], 0)
            self.assertEqual(res1["checkpoint_summary"]["COMPLETED"], 3)
            self.assertEqual(res1["checkpoint_summary"]["PENDING"], 5)

            # Run 2: Resume without interruption -> must skip the 3 COMPLETED batches and process the remaining 5
            p2 = HousingIngestionPipeline(
                db_path=temp_db, fast_mode=True, inject_dirty_samples=False
            )
            res2 = p2.run_ingestion_and_alignment(
                years=test_years, county_codes=test_counties, stop_after_batches=None
            )
            self.assertEqual(res2["batches_skipped"], 3)
            self.assertEqual(res2["batches_processed"], 5)
            self.assertEqual(res2["checkpoint_summary"]["COMPLETED"], 8)
            self.assertEqual(res2["checkpoint_summary"]["PENDING"], 0)

            # Run 3: Re-run when all completed -> 8 skipped, 0 processed
            res3 = p2.run_ingestion_and_alignment(
                years=test_years, county_codes=test_counties, stop_after_batches=None
            )
            self.assertEqual(res3["batches_skipped"], 8)
            self.assertEqual(res3["batches_processed"], 0)

    def test_03_rate_limiter_exponential_backoff_and_cooldown(self) -> None:
        """Verify exponential backoff (2s, 4s, 8s) and 60s cooldown after 3 consecutive HTTP 429/503 failures."""
        recorded_sleeps: List[float] = []

        client = ControlledHttpClient(
            max_requests_per_minute=30,
            jitter_range=(1.5, 3.5),
            backoff_schedule=(2.0, 4.0, 8.0, 16.0, 32.0),
            cooldown_seconds=60.0,
            sleep_fn=lambda s: recorded_sleeps.append(round(s, 2)),
        )

        call_count = 0

        class DummyResponse:
            def __init__(self, status_code: int, data: List[Dict[str, Any]]) -> None:
                self.status_code = status_code
                self._data = data

            def json(self) -> List[Dict[str, Any]]:
                return self._data

        def flaky_requester(_url: str, _params: Dict[str, Any]) -> DummyResponse:
            nonlocal call_count
            call_count += 1
            # Fail first 3 times with 429/503 to trigger 2s, 4s, 8s backoff AND 60s cooldown on 3rd failure
            if call_count <= 3:
                return DummyResponse(429 if call_count < 3 else 503, [])
            return DummyResponse(200, [{"ok": True}])

        result = client.fetch_page("https://data.gov.tw/api/test", custom_requester=flaky_requester)
        self.assertEqual(result, [{"ok": True}])
        self.assertEqual(client.total_retries, 3)
        self.assertEqual(client.cooldown_triggers, 1)
        self.assertIn(60.0, recorded_sleeps, "60s mandatory cooldown was not triggered after 3 failures!")
        self.assertIn(2.0, recorded_sleeps)
        self.assertIn(4.0, recorded_sleeps)
        self.assertIn(8.0, recorded_sleeps)


if __name__ == "__main__":
    unittest.main(verbosity=2)
