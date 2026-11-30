#!/usr/bin/env python
"""Compare REMIND natural-gas heat GWP before and after capacity scaling."""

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

import bw2calc as bc  # noqa: E402
import bw2data as bd  # noqa: E402

import premise  # noqa: E402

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
NATURAL_GAS_HEAT_PRODUCT = "heat, district or industrial, natural gas"
INFRASTRUCTURE_TERMS = ("furnace", "gas power plant")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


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
        ndb.update(sectors=["heat"], persist=False)
    else:
        with patch.object(Heat, "update_natural_gas_infrastructure", lambda self: None):
            ndb.update(sectors=["heat"], persist=False)
    ndb.write_db_to_brightway(database_name)


def activity_identity(activity) -> tuple[str, str, str, str]:
    return tuple(
        str(activity.get(field, ""))
        for field in ("name", "reference product", "location", "unit")
    )


def target_activities(database):
    results = {}
    for activity in database:
        if (
            activity.get("unit") != "megajoule"
            or activity.get("reference product") != NATURAL_GAS_HEAT_PRODUCT
        ):
            continue
        infrastructure = [
            exchange
            for exchange in activity.technosphere()
            if exchange.get("unit") == "unit"
            and any(
                term in str(exchange.get("name", "")).lower()
                for term in INFRASTRUCTURE_TERMS
            )
        ]
        if not infrastructure:
            continue
        results[activity_identity(activity)] = (activity, infrastructure)
    return results


def score_database(database_name: str) -> dict:
    database = bd.Database(database_name)
    targets = target_activities(database)
    if not targets:
        raise RuntimeError(f"No natural-gas heat activities found in {database_name}")

    activities = [value[0] for value in targets.values()]
    lca = bc.LCA({activities[0].id: 1}, METHOD)
    lca.lci(factorize=True)
    lca.lcia()
    results = {}
    for identity, (activity, infrastructure) in targets.items():
        lca.redo_lcia({activity.id: 1})
        log = activity.get("log parameters", {}) or {}
        results[identity] = {
            "gwp100_score": float(lca.score),
            "gwp100_unit": bd.Method(METHOD).metadata.get("unit"),
            "infrastructure_exchanges": [
                {
                    "provider": exchange.input.get("name"),
                    "provider_product": exchange.input.get("reference product"),
                    "provider_location": exchange.input.get("location"),
                    "amount": float(exchange.get("amount", 0)),
                }
                for exchange in infrastructure
            ],
            "load_factor": log.get("calculated natural gas heat load factor"),
            "lifetime_years": log.get("REMIND natural gas heat lifetime"),
            "iam_heat_output_ej_per_year": log.get("REMIND natural gas heat output"),
            "iam_thermal_capacity_kw": log.get("REMIND natural gas heat capacity"),
            "route": log.get("REMIND natural gas heat route"),
            "iam_region": log.get("REMIND natural gas heat IAM region"),
            "infrastructure_audit": log.get("natural gas heat infrastructure audit"),
            "infrastructure_formula_inputs": log.get(
                "natural gas heat infrastructure exchanges", []
            ),
        }
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario-dir", type=Path, required=True)
    parser.add_argument("--scenario-csv", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--score-existing", action="store_true")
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

    before_name = "gasheat-lf-off-remind-2050-v3"
    after_name = "gasheat-lf-on-remind-2050-v9"

    if not args.score_existing:
        if before_name not in bd.databases:
            print("Building gas heat infrastructure baseline", flush=True)
            build_variant(
                enabled=False, database_name=before_name, scenario_dir=args.scenario_dir
            )
        elif after_name not in bd.databases:
            print("Reusing the existing unadjusted baseline", flush=True)
        if after_name in bd.databases:
            raise RuntimeError(f"Refusing to overwrite existing database: {after_name}")
        print("Building gas heat infrastructure adjusted variant", flush=True)
        build_variant(
            enabled=True, database_name=after_name, scenario_dir=args.scenario_dir
        )

    updated = [
        activity
        for activity, _ in target_activities(bd.Database(after_name)).values()
        if str(
            (activity.get("log parameters", {}) or {}).get(
                "natural gas heat infrastructure audit", ""
            )
        ).startswith("updated using disaggregated REMIND")
    ]
    if not updated:
        raise RuntimeError(
            "The adjusted build contains no gas heat activities with resolved, "
            "updated infrastructure exchanges; skipping the GWP comparison."
        )
    print(f"Found {len(updated)} adjusted gas heat activities", flush=True)

    before = score_database(before_name)
    after = score_database(after_name)
    rows = []
    for identity in sorted(before.keys() & after.keys()):
        old = before[identity]
        new = after[identity]
        old_score = old["gwp100_score"]
        new_score = new["gwp100_score"]
        rows.append(
            {
                "activity": {
                    "name": identity[0],
                    "reference_product": identity[1],
                    "location": identity[2],
                    "unit": identity[3],
                },
                "old_gwp100": old_score,
                "new_gwp100": new_score,
                "absolute_change": new_score - old_score,
                "percent_change": (new_score / old_score - 1) * 100
                if old_score
                else None,
                "old_infrastructure_exchanges": old["infrastructure_exchanges"],
                "new_infrastructure_exchanges": new["infrastructure_exchanges"],
                "calculated_load_factor": new["load_factor"],
                "lifetime_years": new["lifetime_years"],
                "iam_heat_output_ej_per_year": new[
                    "iam_heat_output_ej_per_year"
                ],
                "iam_thermal_capacity_kw": new["iam_thermal_capacity_kw"],
                "infrastructure_formula_inputs": new[
                    "infrastructure_formula_inputs"
                ],
                "route": new["route"],
                "iam_region": new["iam_region"],
                "infrastructure_audit": new["infrastructure_audit"],
            }
        )

    result = {
        "created_utc": datetime.now(UTC).isoformat(),
        "project": PROJECT,
        "source_database": SOURCE_DATABASE,
        "scenario": {"model": MODEL, "pathway": PATHWAY, "year": YEAR},
        "premise_version": premise.__version__,
        "premise_commit": __import__("subprocess")
        .check_output(["git", "rev-parse", "HEAD"], cwd=REPOSITORY_ROOT, text=True)
        .strip(),
        "scenario_csv": str(args.scenario_csv.resolve()),
        "scenario_csv_sha256": sha256(args.scenario_csv),
        "method": list(METHOD),
        "old_database": before_name,
        "new_database": after_name,
        "functional_unit": "1 MJ natural-gas heat output",
        "activities_compared": len(rows),
        "regional_results": rows,
    }
    path = args.output_dir / "comparison.json"
    path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
