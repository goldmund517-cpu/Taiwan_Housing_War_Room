"""Pydantic Integrity Constraints & Dead-Letter Error Logger (models/schema.py).

Enforces:
1. Entity Integrity: Composite Primary Key (year, county_code, town_code) non-empty & valid year.
2. Referential Integrity: (county_code, town_code) must exist in MOI standard administrative codes.
3. Domain Integrity:
   - vacancy_rate: 0.0% ~ 100.0%
   - avg_household_size: 1.0 ~ 10.0 persons/household
   - population & households: strictly positive integers (> 0)
   - housing_stock: strictly positive integer (> 0)
   - low_use_count & unsold_new_housing: non-negative integers (>= 0)
4. Dirty Data Handling: Logs malformed/extreme records to `logs/integrity_errors.log` and skips them
   so the main ingestion pipeline never crashes.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional

from models.admin_codes import is_valid_admin_code

try:
    from pydantic import BaseModel, Field, ValidationError, field_validator, model_validator

    HAS_PYDANTIC_V2 = True
except Exception:  # pragma: no cover
    HAS_PYDANTIC_V2 = False
    ValidationError = ValueError  # type: ignore

INTEGRITY_LOG_PATH = Path("logs/integrity_errors.log")


def _get_integrity_logger() -> logging.Logger:
    INTEGRITY_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    err_logger = logging.getLogger("housing_pipeline.integrity_errors")
    err_logger.setLevel(logging.WARNING)
    if not err_logger.handlers:
        fh = logging.FileHandler(INTEGRITY_LOG_PATH, mode="a", encoding="utf-8")
        formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
        fh.setFormatter(formatter)
        err_logger.addHandler(fh)
        err_logger.propagate = False
    return err_logger


def _strict_positive_int(val: Any, field_name: str) -> int:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"{field_name} must be a positive integer, got boolean/None")
    if isinstance(val, float) and not val.is_integer():
        raise ValueError(f"{field_name} must be an exact integer, got float {val}")
    iv = int(val)
    if iv <= 0:
        raise ValueError(f"{field_name} must be > 0, got {iv}")
    return iv


def _non_negative_int(val: Any, field_name: str) -> int:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"{field_name} must be non-negative integer, got boolean/None")
    iv = int(round(float(val)))
    if iv < 0:
        raise ValueError(f"{field_name} must be >= 0, got {iv}")
    return iv


if HAS_PYDANTIC_V2:

    class HousingMacroRecord(BaseModel):
        """Validated record for `housing_macro_insights` table with strict domain & referential constraints."""

        year: int = Field(..., ge=2010, le=2030, description="西元統計年份")
        county_code: str = Field(..., min_length=5, max_length=8, description="內政部縣市代碼")
        county_name: str = Field(..., min_length=2, description="縣市名稱")
        town_code: str = Field(..., min_length=7, max_length=10, description="內政部鄉鎮市區代碼")
        town_name: str = Field(..., min_length=2, description="鄉鎮市區名稱")

        population: int = Field(..., gt=0, description="總人口數 (必須為正整數)")
        households: int = Field(..., gt=0, description="總戶數 (必須為正整數)")
        avg_household_size: float = Field(
            ..., ge=1.0, le=10.0, description="平均每戶人口數 (1.0 ~ 10.0 人)"
        )

        housing_stock: int = Field(..., gt=0, description="房屋稅籍住宅類總宅數 (正整數)")
        low_use_count: int = Field(..., ge=0, description="低度使用(用電)住宅宅數")
        vacancy_rate: float = Field(
            ..., ge=0.0, le=100.0, description="低度使用(用電)空屋率 (0.0% ~ 100.0%)"
        )
        unsold_new_housing: int = Field(..., ge=0, description="待售新成屋(新建餘屋)宅數")

        price_index: float = Field(..., gt=0.0, le=1000.0, description="住宅價格指數")
        median_unit_price_ping: float = Field(
            ..., gt=0.0, le=500.0, description="實價登錄每坪單價中位數 (萬元/坪)"
        )

        household_cagr_5y: float = Field(default=0.0, ge=-50.0, le=100.0)
        population_change_5y: float = Field(default=0.0, ge=-80.0, le=200.0)
        household_shrink_rate: float = Field(default=0.0, ge=-50.0, le=80.0)
        price_growth_5y: float = Field(default=0.0, ge=-80.0, le=500.0)
        vacancy_pressure_index: float = Field(default=0.0, ge=0.0, le=500.0)
        quadrant_category: str = Field(default="Q3_成熟蛋黃穩健區", min_length=2)
        narrative_diagnosis: str = Field(default="正常供需範圍", min_length=2)

        @field_validator("population", "households", "housing_stock", mode="before")
        @classmethod
        def enforce_strict_positive_int(cls, v: Any) -> int:
            return _strict_positive_int(v, "positive_int_field")

        @field_validator("low_use_count", "unsold_new_housing", mode="before")
        @classmethod
        def enforce_non_negative_int(cls, v: Any) -> int:
            return _non_negative_int(v, "non_negative_int_field")

        @model_validator(mode="after")
        def verify_referential_and_domain_consistency(self) -> "HousingMacroRecord":
            if not is_valid_admin_code(self.county_code, self.town_code):
                raise ValueError(
                    f"Referential Integrity Error: ({self.county_code}, {self.town_code}) "
                    f"is not a valid MOI standard administrative district code."
                )
            if self.low_use_count > self.housing_stock:
                raise ValueError(
                    f"Domain Integrity Error: low_use_count ({self.low_use_count}) "
                    f"cannot exceed housing_stock ({self.housing_stock})."
                )
            return self

else:

    @dataclass
    class HousingMacroRecord:  # type: ignore[no-redef]
        """Fallback strict validator when running in a standard-library-only environment."""

        year: int
        county_code: str
        county_name: str
        town_code: str
        town_name: str
        population: int
        households: int
        avg_household_size: float
        housing_stock: int
        low_use_count: int
        vacancy_rate: float
        unsold_new_housing: int
        price_index: float
        median_unit_price_ping: float
        household_cagr_5y: float = 0.0
        population_change_5y: float = 0.0
        household_shrink_rate: float = 0.0
        price_growth_5y: float = 0.0
        vacancy_pressure_index: float = 0.0
        quadrant_category: str = "Q3_成熟蛋黃穩健區"
        narrative_diagnosis: str = "正常供需範圍"

        @classmethod
        def model_validate(cls, data: Dict[str, Any]) -> "HousingMacroRecord":
            year = int(data["year"])
            if not (2010 <= year <= 2030):
                raise ValueError(f"year {year} out of range 2010..2030")
            county_code = str(data["county_code"])
            town_code = str(data["town_code"])
            if not is_valid_admin_code(county_code, town_code):
                raise ValueError(
                    f"Referential Integrity Error: ({county_code}, {town_code}) not in MOI registry"
                )
            population = _strict_positive_int(data["population"], "population")
            households = _strict_positive_int(data["households"], "households")
            housing_stock = _strict_positive_int(data["housing_stock"], "housing_stock")
            low_use_count = _non_negative_int(data["low_use_count"], "low_use_count")
            unsold_new_housing = _non_negative_int(data["unsold_new_housing"], "unsold_new_housing")

            avg_hh = float(data["avg_household_size"])
            if not (1.0 <= avg_hh <= 10.0):
                raise ValueError(f"avg_household_size {avg_hh} out of range [1.0, 10.0]")

            vac = float(data["vacancy_rate"])
            if not (0.0 <= vac <= 100.0):
                raise ValueError(f"vacancy_rate {vac} out of range [0.0, 100.0]")

            if low_use_count > housing_stock:
                raise ValueError("low_use_count cannot exceed housing_stock")

            price_idx = float(data["price_index"])
            median_price = float(data["median_unit_price_ping"])
            if price_idx <= 0 or median_price <= 0:
                raise ValueError("price_index and median_unit_price_ping must be > 0")

            return cls(
                year=year,
                county_code=county_code,
                county_name=str(data["county_name"]),
                town_code=town_code,
                town_name=str(data["town_name"]),
                population=population,
                households=households,
                avg_household_size=avg_hh,
                housing_stock=housing_stock,
                low_use_count=low_use_count,
                vacancy_rate=vac,
                unsold_new_housing=unsold_new_housing,
                price_index=price_idx,
                median_unit_price_ping=median_price,
                household_cagr_5y=float(data.get("household_cagr_5y", 0.0)),
                population_change_5y=float(data.get("population_change_5y", 0.0)),
                household_shrink_rate=float(data.get("household_shrink_rate", 0.0)),
                price_growth_5y=float(data.get("price_growth_5y", 0.0)),
                vacancy_pressure_index=float(data.get("vacancy_pressure_index", 0.0)),
                quadrant_category=str(data.get("quadrant_category", "Q3_成熟蛋黃穩健區")),
                narrative_diagnosis=str(data.get("narrative_diagnosis", "正常供需範圍")),
            )


def validate_record_safely(
    raw_data: Dict[str, Any], source_context: str = "ingestion"
) -> Optional[HousingMacroRecord]:
    """Validate a raw dict against HousingMacroRecord; log dirty records to integrity_errors.log and return None."""
    try:
        return HousingMacroRecord.model_validate(raw_data)
    except (ValidationError, ValueError, TypeError, KeyError) as exc:
        err_logger = _get_integrity_logger()
        compact_error = str(exc).replace("\n", " ; ")
        payload_preview = json.dumps(raw_data, ensure_ascii=False, default=str)
        err_logger.warning(
            "SOURCE=%s | REJECTED_PAYLOAD=%s | REASON=%s",
            source_context,
            payload_preview,
            compact_error,
        )
        return None
