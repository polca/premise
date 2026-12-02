#!/usr/bin/env python
"""Compare REMIND industrial heat-pump GWP with infrastructure scaling off/on.

Both variants build the same 2050 REMIND scenario from the same ecoinvent 3.12
cutoff source and CLIC inventories. The baseline disables only the heat-pump
infrastructure scaling method. Scores are per MJ of industrial heat output.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY_ROOT))

import bw2calc as bc
import bw2data as bd

import premise

PROJECT = "ecoinvent-3.12-cutoff"
SOURCE_DATABASE = "ecoinvent-3.12-cutoff"
BIOSPHERE = "ecoinvent-3.12-biosphere"
METHOD = (
    "ecoinvent-3.12",
    "EF v3.1",
    "climate change",
    "global warming potential (GWP100)",
)
MODEL = "remind"
PATHWAY = "SSP2-PkBudg1000"
YEAR = 2050
HEAT_ACTIVITY = {
    "name": "heat production, water-water heat pump, industrial, 100kW",
    "reference product": "heat, water-water heat pump, industrial, 100kW",
    "unit": "megajoule",
}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def umfpack_available() -> bool:
    try:
        import scikits.umfpack  # noqa: F401
    except ImportError:
        return False
    return True


def build_variant(*, enabled: bool, database_name: str, scenario_dir: Path) -> None:
    from premise import NewDatabase
    from premise.energy.heat import Heat

    scenario = {
        "model": MODEL,
        "pathway": PATHWAY,
        "year": YEAR,
        "filepath": scenario_dir,
    }
    ndb = NewDatabase(
        scenarios=[scenario],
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
    if enabled:
        ndb.update(persist=False)
    else:
        with patch.object(Heat, "update_heat_pump_infrastructure", lambda self: None):
            ndb.update(persist=False)
    ndb.write_db_to_brightway(database_name)


def activity_key(activity) -> tuple[str, str, str, str]:
    return tuple(
        str(activity.get(field, ""))
        for field in ("name", "reference product", "location", "unit")
    )


def score_database(database_name: str) -> tuple[dict[str, dict], list[str]]:
    database = bd.Database(database_name)
    activities = [
        activity
        for activity in database
        if all(activity.get(key) == value for key, value in HEAT_ACTIVITY.items())
    ]
    if not activities:
        raise RuntimeError(
            f"No target industrial heat-pump activity found in {database_name}"
        )
    identities = [activity_key(activity) for activity in activities]
    if len(set(identities)) != len(identities):
        raise RuntimeError(f"Duplicate target activities in {database_name}")

    lca = bc.LCA({activities[0].id: 1}, METHOD)
    lca.lci(factorize=True)
    lca.lcia()
    results = {}
    excluded_unscaled_locations = []
    for activity in activities:
        lca.redo_lcia({activity.id: 1})
        infrastructure = []
        for exchange in activity.technosphere():
            if exchange.get("unit") != "unit":
                continue
            provider = exchange.input
            if "heat pump" not in str(provider.get("name", "")).lower():
                continue
            infrastructure.append(
                {
                    "provider": provider.get("name"),
                    "provider_product": provider.get("reference product"),
                    "provider_location": provider.get("location"),
                    "amount": float(exchange.get("amount", 0)),
                }
            )
        if not infrastructure:
            excluded_unscaled_locations.append(str(activity.get("location")))
            continue
        log_parameters = activity.get("log parameters", {}) or {}
        results[activity.get("location")] = {
            "activity": {
                "name": activity.get("name"),
                "reference_product": activity.get("reference product"),
                "location": activity.get("location"),
                "unit": activity.get("unit"),
                "key": f"{activity.key[0]}::{activity.key[1]}",
            },
            "gwp100_score": float(lca.score),
            "gwp100_unit": bd.Method(METHOD).metadata.get("unit"),
            "infrastructure_exchanges": infrastructure,
            "calculated_heat_pump_load_factor": log_parameters.get(
                "calculated heat pump load factor"
            ),
            "remind_heat_pump_lifetime_years": log_parameters.get(
                "REMIND heat pump lifetime"
            ),
        }
    return results, excluded_unscaled_locations


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario-dir", type=Path, required=True)
    parser.add_argument("--scenario-csv", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument(
        "--score-existing",
        action="store_true",
        help="Score the two comparison databases without rebuilding them.",
    )
    args = parser.parse_args()
    if not args.scenario_dir.is_dir() or not args.scenario_csv.is_file():
        parser.error("scenario directory and CSV must exist")

    args.output_dir.mkdir(parents=True, exist_ok=True)
    bd.projects.set_current(PROJECT)
    for database in (SOURCE_DATABASE, BIOSPHERE):
        if database not in bd.databases:
            raise RuntimeError(f"Required Brightway database missing: {database}")
    if METHOD not in bd.methods:
        raise RuntimeError(f"Required LCIA method missing: {METHOD}")

    before_name = "heatpump-lf-off-remind-2050"
    after_name = "heatpump-lf-on-remind-2050"
    existing = {before_name, after_name}.intersection(bd.databases)
    if existing and not args.score_existing:
        raise RuntimeError(
            f"Refusing to overwrite existing databases: {sorted(existing)}"
        )

    if not args.score_existing:
        print("Building heat-pump infrastructure baseline", flush=True)
        build_variant(
            enabled=False, database_name=before_name, scenario_dir=args.scenario_dir
        )
        print("Building heat-pump infrastructure adjusted variant", flush=True)
        build_variant(
            enabled=True, database_name=after_name, scenario_dir=args.scenario_dir
        )
    before, before_excluded = score_database(before_name)
    after, after_excluded = score_database(after_name)

    rows = []
    for region in sorted(before.keys() & after.keys()):
        old = before[region]
        new = after[region]
        old_score = old["gwp100_score"]
        new_score = new["gwp100_score"]
        rows.append(
            {
                "region": region,
                "unit": "kg CO2-eq/MJ heat",
                "old_gwp100": old_score,
                "new_gwp100": new_score,
                "absolute_change": new_score - old_score,
                "percent_change": (
                    (new_score / old_score - 1) * 100 if old_score else None
                ),
                "old_infrastructure_exchanges": old["infrastructure_exchanges"],
                "new_infrastructure_exchanges": new["infrastructure_exchanges"],
                "calculated_heat_pump_load_factor": new[
                    "calculated_heat_pump_load_factor"
                ],
                "remind_heat_pump_lifetime_years": new[
                    "remind_heat_pump_lifetime_years"
                ],
            }
        )

    result = {
        "created_utc": datetime.now(UTC).isoformat(),
        "project": PROJECT,
        "source_database": SOURCE_DATABASE,
        "scenario": {"model": MODEL, "pathway": PATHWAY, "year": YEAR},
        "premise_version": premise.__version__,
        "brightway_data_version": bd.__version__,
        "brightway_calc_version": bc.__version__,
        "umfpack_available": umfpack_available(),
        "premise_commit": __import__("subprocess")
        .check_output(["git", "rev-parse", "HEAD"], cwd=REPOSITORY_ROOT, text=True)
        .strip(),
        "scenario_csv": str(args.scenario_csv),
        "scenario_csv_sha256": sha256(args.scenario_csv),
        "method": list(METHOD),
        "old_database": before_name,
        "new_database": after_name,
        "functional_unit": "1 MJ industrial heat output",
        "excluded_unscaled_activity_locations": sorted(
            set(before_excluded) | set(after_excluded)
        ),
        "regional_results": rows,
    }
    result_path = args.output_dir / "comparison.json"
    result_path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(f"Wrote {result_path}")
    for row in rows:
        print(
            row["region"],
            f"old={row['old_gwp100']:.8g}",
            f"new={row['new_gwp100']:.8g}",
            f"change={row['percent_change']:.3f}%",
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
