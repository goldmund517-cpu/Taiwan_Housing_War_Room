"""Stateful Checkpoint Controller (core/checkpoint.py).

Tracks ingestion progress at the (task_name, year, county_code) granularity in SQLite:
- States: PENDING, RUNNING, COMPLETED, FAILED
- Automatically skips COMPLETED batches upon restart to guarantee idempotent resume.
"""

from __future__ import annotations

import logging
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Set, Tuple

logger = logging.getLogger("housing_pipeline.checkpoint")

VALID_STATUSES = ("PENDING", "RUNNING", "COMPLETED", "FAILED")


class CheckpointManager:
    """SQLite-backed stateful checkpoint manager for resumable data ingestion."""

    def __init__(self, db_path: str | Path = "data/housing_analysis.db") -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._ensure_table()

    def _get_conn(self) -> closing[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        return closing(conn)

    def _ensure_table(self) -> None:
        with self._get_conn() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS ingestion_checkpoints (
                    task_name       TEXT NOT NULL,
                    year            INTEGER NOT NULL,
                    county_code     TEXT NOT NULL,
                    status          TEXT NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED')),
                    last_offset     INTEGER NOT NULL DEFAULT 0,
                    records_saved   INTEGER NOT NULL DEFAULT 0,
                    error_message   TEXT,
                    updated_at      TEXT NOT NULL,
                    PRIMARY KEY (task_name, year, county_code)
                );
                """
            )
            conn.commit()

    @staticmethod
    def _now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    def initialize_batch_plan(
        self, task_name: str, years: List[int], county_codes: List[str]
    ) -> int:
        """Seed PENDING checkpoints for any (task_name, year, county_code) not yet tracked."""
        now = self._now_iso()
        inserted = 0
        with self._get_conn() as conn:
            for year in years:
                for county_code in county_codes:
                    cur = conn.execute(
                        """
                        INSERT OR IGNORE INTO ingestion_checkpoints
                            (task_name, year, county_code, status, last_offset, records_saved, updated_at)
                        VALUES (?, ?, ?, 'PENDING', 0, 0, ?);
                        """,
                        (task_name, int(year), str(county_code), now),
                    )
                    inserted += cur.rowcount
            conn.commit()
        return inserted

    def is_completed(self, task_name: str, year: int, county_code: str) -> bool:
        """Return True if the specified (task_name, year, county_code) is already COMPLETED."""
        with self._get_conn() as conn:
            row = conn.execute(
                """
                SELECT status FROM ingestion_checkpoints
                WHERE task_name = ? AND year = ? AND county_code = ?;
                """,
                (task_name, int(year), str(county_code)),
            ).fetchone()
            return bool(row and row["status"] == "COMPLETED")

    def get_resume_offset(self, task_name: str, year: int, county_code: str) -> int:
        """Return the last saved pagination offset for an interrupted RUNNING/FAILED task."""
        with self._get_conn() as conn:
            row = conn.execute(
                """
                SELECT status, last_offset FROM ingestion_checkpoints
                WHERE task_name = ? AND year = ? AND county_code = ?;
                """,
                (task_name, int(year), str(county_code)),
            ).fetchone()
            if not row or row["status"] == "COMPLETED":
                return 0
            return int(row["last_offset"])

    def mark_running(
        self, task_name: str, year: int, county_code: str, offset: int = 0
    ) -> None:
        """Transition checkpoint state to RUNNING and record current pagination offset."""
        with self._get_conn() as conn:
            conn.execute(
                """
                INSERT INTO ingestion_checkpoints
                    (task_name, year, county_code, status, last_offset, records_saved, error_message, updated_at)
                VALUES (?, ?, ?, 'RUNNING', ?, 0, NULL, ?)
                ON CONFLICT(task_name, year, county_code) DO UPDATE SET
                    status = 'RUNNING',
                    last_offset = excluded.last_offset,
                    error_message = NULL,
                    updated_at = excluded.updated_at;
                """,
                (task_name, int(year), str(county_code), int(offset), self._now_iso()),
            )
            conn.commit()

    def update_progress(
        self, task_name: str, year: int, county_code: str, last_offset: int, records_delta: int
    ) -> None:
        """Update pagination offset and cumulative saved records during streaming."""
        with self._get_conn() as conn:
            conn.execute(
                """
                UPDATE ingestion_checkpoints
                SET last_offset = ?,
                    records_saved = records_saved + ?,
                    updated_at = ?
                WHERE task_name = ? AND year = ? AND county_code = ?;
                """,
                (
                    int(last_offset),
                    int(records_delta),
                    self._now_iso(),
                    task_name,
                    int(year),
                    str(county_code),
                ),
            )
            conn.commit()

    def mark_completed(
        self, task_name: str, year: int, county_code: str, total_records: int
    ) -> None:
        """Transition checkpoint state to COMPLETED."""
        with self._get_conn() as conn:
            conn.execute(
                """
                INSERT INTO ingestion_checkpoints
                    (task_name, year, county_code, status, last_offset, records_saved, error_message, updated_at)
                VALUES (?, ?, ?, 'COMPLETED', ?, ?, NULL, ?)
                ON CONFLICT(task_name, year, county_code) DO UPDATE SET
                    status = 'COMPLETED',
                    last_offset = excluded.last_offset,
                    records_saved = excluded.records_saved,
                    error_message = NULL,
                    updated_at = excluded.updated_at;
                """,
                (
                    task_name,
                    int(year),
                    str(county_code),
                    int(total_records),
                    int(total_records),
                    self._now_iso(),
                ),
            )
            conn.commit()

    def mark_failed(
        self,
        task_name: str,
        year: int,
        county_code: str,
        error_message: str,
        last_offset: int = 0,
    ) -> None:
        """Transition checkpoint state to FAILED with diagnostic message."""
        with self._get_conn() as conn:
            conn.execute(
                """
                INSERT INTO ingestion_checkpoints
                    (task_name, year, county_code, status, last_offset, records_saved, error_message, updated_at)
                VALUES (?, ?, ?, 'FAILED', ?, 0, ?, ?)
                ON CONFLICT(task_name, year, county_code) DO UPDATE SET
                    status = 'FAILED',
                    last_offset = excluded.last_offset,
                    error_message = excluded.error_message,
                    updated_at = excluded.updated_at;
                """,
                (
                    task_name,
                    int(year),
                    str(county_code),
                    int(last_offset),
                    str(error_message)[:500],
                    self._now_iso(),
                ),
            )
            conn.commit()

    def get_completed_keys(self, task_name: str) -> Set[Tuple[int, str]]:
        """Return a set of (year, county_code) pairs already marked COMPLETED for fast lookup."""
        with self._get_conn() as conn:
            rows = conn.execute(
                """
                SELECT year, county_code FROM ingestion_checkpoints
                WHERE task_name = ? AND status = 'COMPLETED';
                """,
                (task_name,),
            ).fetchall()
            return {(int(r["year"]), str(r["county_code"])) for r in rows}

    def get_summary(self, task_name: Optional[str] = None) -> Dict[str, int]:
        """Return counts of checkpoints grouped by status."""
        summary = {s: 0 for s in VALID_STATUSES}
        with self._get_conn() as conn:
            if task_name:
                rows = conn.execute(
                    """
                    SELECT status, COUNT(*) as cnt
                    FROM ingestion_checkpoints
                    WHERE task_name = ?
                    GROUP BY status;
                    """,
                    (task_name,),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT status, COUNT(*) as cnt
                    FROM ingestion_checkpoints
                    GROUP BY status;
                    """
                ).fetchall()
            for r in rows:
                summary[str(r["status"])] = int(r["cnt"])
        return summary
