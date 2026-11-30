#!/usr/bin/env python
"""Audit REMIND industrial heat-pump scaling against source IAM values."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import sys
from datetime import UTC, datetime
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY_ROOT))

import bw2data as bd

import premise
from premise import NewDatabase

PROJECT = "ecoinvent-3.12-cutoff"
SOURCE_DATABASE = "ecoinvent-3.12-cutoff"
BIOSPHERE = "ecoinvent-3.12-biosphere"
MODEL = "remind"
PATHWAY = "SSP2-PkBudg1000"
YEARS = (2020, 2025, 2030, 2035, 2040, 2045, 2050)
TECHNOLOGY = "heat, secondary, from heat pump"
ACTIVITY_NAME = "heat production, water-water heat pump, industrial, 100kW"
REFERENCE_PRODUCT = "heat, water-water heat pump, industrial, 100kW"
CAPACITY_VARIABLE = "Cap|Heat|+|Electricity|Heat Pump"
OUTPUT_VARIABLE = "SE|Heat|Electricity|Heat Pump"
LIFETIME_VARIABLE = "Tech|Heat|Electricity|Heat Pump|Lifetime"
BASELINE_INFRASTRUCTURE_AMOUNT = 2.3148148148148148e-8
PUMP_CAPACITY_KW = 100.0


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_iam_values(path: Path) -> tuple[dict, list[str]]:
    values = {}
    with path.open(encoding="latin-1", newline="") as stream:
        for row in csv.DictReader(stream, delimiter=";"):
            if row["Variable"] not in {
                CAPACITY_VARIABLE,
                OUTPUT_VARIABLE,
                LIFETIME_VARIABLE,
            }:
                continue
            values[(row["Region"], row["Variable"])] = row
    regions = sorted(
        region
        for region, variable in values
        if variable == CAPACITY_VARIABLE and region != "World"
    )
    return values, regions


def expected_values(values: dict, region: str, year: int) -> dict:
    capacity_row = values[(region, CAPACITY_VARIABLE)]
    output_row = values[(region, OUTPUT_VARIABLE)]
    lifetime_row = values[(region, LIFETIME_VARIABLE)]
    capacity_gw = float(capacity_row[str(year)])
    output_ej_year = float(output_row[str(year)])
    lifetime_years = float(lifetime_row[str(year)])
    load_factor = output_ej_year / (capacity_gw * 0.031536) if capacity_gw > 0 else None
    expected_amount = None
    if capacity_gw > 0 and output_ej_year > 0 and lifetime_years > 0:
        expected_amount = 1 / (
            PUMP_CAPACITY_KW * 3.6 * 8760 * load_factor * lifetime_years
        )
    return {
        "capacity_gw": capacity_gw,
        "output_ej_per_year": output_ej_year,
        "lifetime_years": lifetime_years,
        "load_factor": load_factor,
        "expected_infrastructure_amount": expected_amount,
    }


def find_activity(database, region: str):
    matches = [
        activity
        for activity in database
        if activity.get("name") == ACTIVITY_NAME
        and activity.get("reference product") == REFERENCE_PRODUCT
        and activity.get("unit") == "megajoule"
        and activity.get("location") == region
    ]
    if len(matches) != 1:
        raise RuntimeError(
            f"Expected one heat-pump activity in {database.name} for {region}; "
            f"found {len(matches)}."
        )
    return matches[0]


def get_infrastructure(activity) -> tuple[float, dict]:
    matches = [
        exchange
        for exchange in activity.exchanges()
        if exchange.get("type") == "technosphere"
        and exchange.get("unit") == "unit"
        and "heat pump" in str(exchange.get("name", "")).lower()
    ]
    if len(matches) != 1:
        raise RuntimeError(
            f"Expected one pump-unit exchange in {activity.get('location')}; "
            f"found {len(matches)}."
        )
    return float(matches[0].get("amount", 0)), matches[0].input


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario-dir", type=Path, required=True)
    parser.add_argument("--scenario-csv", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not args.scenario_dir.is_dir() or not args.scenario_csv.is_file():
        parser.error("scenario directory and CSV must exist")

    values, regions = load_iam_values(args.scenario_csv)
    missing = [
        (region, year, variable)
        for region in regions
        for year in YEARS
        for variable in (CAPACITY_VARIABLE, OUTPUT_VARIABLE, LIFETIME_VARIABLE)
        if (region, variable) not in values
        or not values[(region, variable)].get(str(year), "").strip()
    ]
    if missing:
        raise RuntimeError(f"Missing IAM rows or year values: {missing[:10]}")

    bd.projects.set_current(PROJECT)
    for name in (SOURCE_DATABASE, BIOSPHERE):
        if name not in bd.databases:
            raise RuntimeError(f"Required Brightway database missing: {name}")

    database_names = [f"heatpump-lf-audit-{year}" for year in YEARS]
    existing = sorted(set(database_names).intersection(bd.databases))
    if existing:
        raise RuntimeError(f"Refusing to overwrite existing databases: {existing}")

    scenarios = [
        {
            "model": MODEL,
            "pathway": PATHWAY,
            "year": year,
            "filepath": args.scenario_dir,
        }
        for year in YEARS
    ]
    ndb = NewDatabase(
        scenarios=scenarios,
        source_db=SOURCE_DATABASE,
        source_version="3.12",
        source_type="brightway",
        system_model="cutoff",
        biosphere_name=BIOSPHERE,
        key=None,
        use_cached_inventories=False,
        use_cached_database=False,
        quiet=True,
        keep_imports_uncertainty=False,
        keep_source_db_uncertainty=False,
        generate_reports=False,
        inventory_backend="compact",
        cleanup_expired_caches=False,
    )
    ndb.update(sectors=["heat"], persist=False)
    ndb.write_db_to_brightway(database_names)

    rows = []
    for year, database_name in zip(YEARS, database_names):
        database = bd.Database(database_name)
        for region in regions:
            activity = find_activity(database, region)
            amount, provider = get_infrastructure(activity)
            actual_provider = {
                "name": provider.get("name"),
                "reference_product": provider.get("reference product"),
                "location": provider.get("location"),
            }
            expected = expected_values(values, region, year)
            log = activity.get("log parameters", {}) or {}
            if expected["expected_infrastructure_amount"] is None:
                status = "zero_iam_capacity_and_output"
                amount_matches = math.isclose(
                    amount,
                    BASELINE_INFRASTRUCTURE_AMOUNT,
                    rel_tol=1e-10,
                    abs_tol=1e-15,
                )
                load_matches = log.get(
                    "heat pump infrastructure exchange audit", ""
                ).startswith("skipped:")
            else:
                status = "scaled"
                amount_matches = math.isclose(
                    amount,
                    expected["expected_infrastructure_amount"],
                    rel_tol=1e-9,
                    abs_tol=1e-15,
                )
                load_matches = math.isclose(
                    float(log.get("calculated heat pump load factor", math.nan)),
                    expected["load_factor"],
                    rel_tol=1e-9,
                    abs_tol=1e-12,
                )
            lifetime_matches = (
                math.isclose(
                    float(log.get("REMIND heat pump lifetime", math.nan)),
                    expected["lifetime_years"],
                    rel_tol=0,
                    abs_tol=1e-12,
                )
                if status == "scaled"
                else True
            )
            rows.append(
                {
                    "year": year,
                    "region": region,
                    "database": database_name,
                    **expected,
                    "actual_infrastructure_amount": amount,
                    "actual_provider": actual_provider,
                    "metadata_load_factor": log.get("calculated heat pump load factor"),
                    "metadata_lifetime_years": log.get("REMIND heat pump lifetime"),
                    "audit_status": status,
                    "amount_matches_expected": amount_matches,
                    "load_factor_matches_expected": load_matches,
                    "lifetime_matches_expected": lifetime_matches,
                    "passes": amount_matches and load_matches and lifetime_matches,
                }
            )

    result = {
        "created_utc": datetime.now(UTC).isoformat(),
        "project": PROJECT,
        "source_database": SOURCE_DATABASE,
        "premise_version": premise.__version__,
        "premise_commit": __import__("subprocess")
        .check_output(["git", "rev-parse", "HEAD"], cwd=REPOSITORY_ROOT, text=True)
        .strip(),
        "scenario": {"model": MODEL, "pathway": PATHWAY, "years": list(YEARS)},
        "scenario_csv": str(args.scenario_csv),
        "scenario_csv_sha256": sha256(args.scenario_csv),
        "functional_unit": "1 MJ industrial heat output",
        "infrastructure_equation": (
            "output_amount / (reference_capacity_kW * 3.6 * 8760 * load_factor * lifetime_years)"
        ),
        "region_count": len(regions),
        "year_count": len(YEARS),
        "checked_combinations": len(rows),
        "passing_combinations": sum(row["passes"] for row in rows),
        "failed_combinations": [row for row in rows if not row["passes"]],
        "results": rows,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(
        f"Audited {len(rows)} region-year combinations: "
        f"{result['passing_combinations']} pass, "
        f"{len(result['failed_combinations'])} fail."
    )
    print(args.output)
    return 0 if not result["failed_combinations"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
