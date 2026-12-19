"""SQLite Database Engine & Batch Transaction Manager (storage/database.py).

Enforces:
- Zero-Cost Local SQLite file at `data/housing_analysis.db`
- Composite Primary Key `(year, county_code, town_code)`
- Referential Integrity via `PRAGMA foreign_keys = ON` against `ref_admin_districts`
- Micro-batch commits every 500 records (`BATCH_COMMIT_SIZE = 500`) coupled with MemoryGuard cleanup.
"""

from __future__ import annotations

import logging
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from core.memory_guard import MemoryGuard
from models.admin_codes import MOI_DISTRICTS_REGISTRY
from models.schema import HousingMacroRecord

logger = logging.getLogger("housing_pipeline.database")


class HousingDatabase:
    """Manages SQLite schema initialization, reference seeding, and 500-record streaming batch commits."""

    BATCH_COMMIT_SIZE: int = 500

    def __init__(
        self,
        db_path: str | Path = "data/housing_analysis.db",
        memory_guard: Optional[MemoryGuard] = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.memory_guard = memory_guard or MemoryGuard()
        self.initialize_schema()

    def get_connection(self) -> closing[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA foreign_keys = ON;")
        return closing(conn)

    def initialize_schema(self) -> None:
        """Create tables, composite primary keys, domain CHECK constraints, and composite indexes."""
        with self.get_connection() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS ref_admin_districts (
                    county_code     TEXT NOT NULL,
                    county_name     TEXT NOT NULL,
                    town_code       TEXT NOT NULL PRIMARY KEY,
                    town_name       TEXT NOT NULL,
                    region_group    TEXT NOT NULL
                );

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

                CREATE TABLE IF NOT EXISTS raw_vacancy_inventory (
                    year                INTEGER NOT NULL,
                    county_code         TEXT NOT NULL,
                    town_code           TEXT NOT NULL,
                    housing_stock       INTEGER NOT NULL CHECK (housing_stock > 0),
                    low_use_count       INTEGER NOT NULL CHECK (low_use_count >= 0),
                    vacancy_rate        REAL NOT NULL CHECK (vacancy_rate >= 0.0 AND vacancy_rate <= 100.0),
                    unsold_new_housing  INTEGER NOT NULL CHECK (unsold_new_housing >= 0),
                    PRIMARY KEY (year, county_code, town_code),
                    FOREIGN KEY (town_code) REFERENCES ref_admin_districts(town_code)
                );

                CREATE TABLE IF NOT EXISTS raw_demographics (
                    year                INTEGER NOT NULL,
                    county_code         TEXT NOT NULL,
                    town_code           TEXT NOT NULL,
                    population          INTEGER NOT NULL CHECK (population > 0),
                    households          INTEGER NOT NULL CHECK (households > 0),
                    avg_household_size  REAL NOT NULL CHECK (avg_household_size >= 1.0 AND avg_household_size <= 10.0),
                    PRIMARY KEY (year, county_code, town_code),
                    FOREIGN KEY (town_code) REFERENCES ref_admin_districts(town_code)
                );

                CREATE TABLE IF NOT EXISTS raw_housing_prices (
                    year                    INTEGER NOT NULL,
                    county_code             TEXT NOT NULL,
                    town_code               TEXT NOT NULL,
                    price_index             REAL NOT NULL CHECK (price_index > 0),
                    median_unit_price_ping  REAL NOT NULL CHECK (median_unit_price_ping > 0),
                    PRIMARY KEY (year, county_code, town_code),
                    FOREIGN KEY (town_code) REFERENCES ref_admin_districts(town_code)
                );

                CREATE TABLE IF NOT EXISTS housing_macro_insights (
                    year                        INTEGER NOT NULL,
                    county_code                 TEXT NOT NULL,
                    county_name                 TEXT NOT NULL,
                    town_code                   TEXT NOT NULL,
                    town_name                   TEXT NOT NULL,
                    population                  INTEGER NOT NULL CHECK (population > 0),
                    households                  INTEGER NOT NULL CHECK (households > 0),
                    avg_household_size          REAL NOT NULL CHECK (avg_household_size >= 1.0 AND avg_household_size <= 10.0),
                    housing_stock               INTEGER NOT NULL CHECK (housing_stock > 0),
                    low_use_count               INTEGER NOT NULL CHECK (low_use_count >= 0),
                    vacancy_rate                REAL NOT NULL CHECK (vacancy_rate >= 0.0 AND vacancy_rate <= 100.0),
                    unsold_new_housing          INTEGER NOT NULL CHECK (unsold_new_housing >= 0),
                    price_index                 REAL NOT NULL CHECK (price_index > 0),
                    median_unit_price_ping      REAL NOT NULL CHECK (median_unit_price_ping > 0),
                    household_cagr_5y           REAL NOT NULL DEFAULT 0.0,
                    population_change_5y        REAL NOT NULL DEFAULT 0.0,
                    household_shrink_rate       REAL NOT NULL DEFAULT 0.0,
                    price_growth_5y             REAL NOT NULL DEFAULT 0.0,
                    vacancy_pressure_index      REAL NOT NULL DEFAULT 0.0,
                    quadrant_category           TEXT NOT NULL,
                    narrative_diagnosis         TEXT NOT NULL,
                    updated_at                  TEXT NOT NULL,
                    PRIMARY KEY (year, county_code, town_code),
                    FOREIGN KEY (town_code) REFERENCES ref_admin_districts(town_code)
                );

                CREATE INDEX IF NOT EXISTS idx_macro_county_year
                    ON housing_macro_insights (county_code, year);
                CREATE INDEX IF NOT EXISTS idx_macro_quadrant
                    ON housing_macro_insights (year, quadrant_category);
                CREATE INDEX IF NOT EXISTS idx_macro_town_year
                    ON housing_macro_insights (town_code, year);
                """
            )
            # Seed standard MOI administrative district reference table
            conn.executemany(
                """
                INSERT OR REPLACE INTO ref_admin_districts
                    (county_code, county_name, town_code, town_name, region_group)
                VALUES (?, ?, ?, ?, ?);
                """,
                MOI_DISTRICTS_REGISTRY,
            )
            conn.commit()
        self.memory_guard.check_and_collect("schema_initialized")

    def upsert_macro_records_streaming(
        self, records: Iterable[HousingMacroRecord], batch_size: int = 500
    ) -> int:
        """Stream validated HousingMacroRecord items into SQLite, committing and freeing RAM every 500 rows."""
        total_committed = 0
        batch: List[tuple] = []
        now_iso = datetime.now(timezone.utc).isoformat()

        sql = """
        INSERT INTO housing_macro_insights (
            year, county_code, county_name, town_code, town_name,
            population, households, avg_household_size,
            housing_stock, low_use_count, vacancy_rate, unsold_new_housing,
            price_index, median_unit_price_ping,
            household_cagr_5y, population_change_5y, household_shrink_rate,
            price_growth_5y, vacancy_pressure_index, quadrant_category,
            narrative_diagnosis, updated_at
        ) VALUES (
            ?, ?, ?, ?, ?,
            ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?,
            ?, ?, ?,
            ?, ?, ?,
            ?, ?
        )
        ON CONFLICT(year, county_code, town_code) DO UPDATE SET
            county_name = excluded.county_name,
            town_name = excluded.town_name,
            population = excluded.population,
            households = excluded.households,
            avg_household_size = excluded.avg_household_size,
            housing_stock = excluded.housing_stock,
            low_use_count = excluded.low_use_count,
            vacancy_rate = excluded.vacancy_rate,
            unsold_new_housing = excluded.unsold_new_housing,
            price_index = excluded.price_index,
            median_unit_price_ping = excluded.median_unit_price_ping,
            household_cagr_5y = excluded.household_cagr_5y,
            population_change_5y = excluded.population_change_5y,
            household_shrink_rate = excluded.household_shrink_rate,
            price_growth_5y = excluded.price_growth_5y,
            vacancy_pressure_index = excluded.vacancy_pressure_index,
            quadrant_category = excluded.quadrant_category,
            narrative_diagnosis = excluded.narrative_diagnosis,
            updated_at = excluded.updated_at;
        """

        with self.get_connection() as conn:
            for rec in records:
                batch.append(
                    (
                        rec.year,
                        rec.county_code,
                        rec.county_name,
                        rec.town_code,
                        rec.town_name,
                        rec.population,
                        rec.households,
                        round(rec.avg_household_size, 3),
                        rec.housing_stock,
                        rec.low_use_count,
                        round(rec.vacancy_rate, 2),
                        rec.unsold_new_housing,
                        round(rec.price_index, 2),
                        round(rec.median_unit_price_ping, 2),
                        round(rec.household_cagr_5y, 2),
                        round(rec.population_change_5y, 2),
                        round(rec.household_shrink_rate, 2),
                        round(rec.price_growth_5y, 2),
                        round(rec.vacancy_pressure_index, 2),
                        rec.quadrant_category,
                        rec.narrative_diagnosis,
                        now_iso,
                    )
                )
                if len(batch) >= batch_size:
                    conn.executemany(sql, batch)
                    conn.commit()
                    total_committed += len(batch)
                    self.memory_guard.release_batch(batch, f"commit_{total_committed}")

            if batch:
                conn.executemany(sql, batch)
                conn.commit()
                total_committed += len(batch)
                self.memory_guard.release_batch(batch, f"commit_final_{total_committed}")

        return total_committed

    def fetch_all_macro_insights(self) -> List[Dict[str, Any]]:
        """Query aligned macro insights joined with region_group metadata."""
        with self.get_connection() as conn:
            rows = conn.execute(
                """
                SELECT m.*, r.region_group
                FROM housing_macro_insights m
                JOIN ref_admin_districts r ON m.town_code = r.town_code
                ORDER BY m.year ASC, m.county_code ASC, m.town_code ASC;
                """
            ).fetchall()
            return [dict(r) for r in rows]
