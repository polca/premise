#!/usr/bin/env python
"""Compare 2050 electricity LCIA scores with plant infrastructure scaling on/off.

The baseline disables only Electricity.update_power_plant_infrastructure. Both
builds otherwise use the same REMIND input, source database, and Premise code.
The resulting CSV contains LCIA scores and public activity metadata only; it
does not export licensed inventory exchanges.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import statistics
import sys
from collections import defaultdict
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

# Executing this script by path puts ``dev/`` first on sys.path. Force imports
# from this checkout so the run actually tests the committed Premise revision,
# not a separately installed package in the environment.
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY_ROOT))

import bw2data as bd
import bw2calc as bc
import numpy as np
import premise
from premise import NewDatabase
from premise.electricity.electricity import Electricity


PROJECT = "ecoinvent-3.12-cutoff"
SOURCE_DB = "ecoinvent-3.12-cutoff"
BIOSPHERE = "ecoinvent-3.12-biosphere"
METHOD = (
    "ecoinvent-3.12",
    "EF v3.1",
    "climate change",
    "global warming potential (GWP100)",
)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def is_electricity_production(activity) -> bool:
    if activity.get("unit") != "kilowatt hour":
        return False
    product = str(activity.get("reference product", "")).lower()
    if "electricity" not in product:
        return False
    return any(
        exchange.get("type") == "production"
        and exchange.get("unit") == "kilowatt hour"
        and exchange.get("product", activity.get("reference product"))
        == activity.get("reference product")
        for exchange in activity.exchanges()
    )


def activity_identity(activity) -> tuple[str, str, str, str]:
    # Premise generates different Brightway codes for independent scenario
    # exports. The descriptive tuple is unique within each database and stable
    # across builds; preserve the two generated codes as output metadata.
    return (
        str(activity.get("name", "")),
        str(activity.get("reference product", "")),
        str(activity.get("location", "")),
        str(activity.get("unit", "")),
    )


def score_database(database_name: str) -> dict[tuple[str, ...], dict]:
    activities = [
        activity
        for activity in bd.Database(database_name)
        if is_electricity_production(activity)
    ]
    if not activities:
        raise RuntimeError(f"No electricity production activities found in {database_name}")
    identities = [activity_identity(activity) for activity in activities]
    duplicates = [key for key, count in Counter(identities).items() if count > 1]
    if duplicates:
        raise RuntimeError(
            f"Non-unique electricity activity identities in {database_name}: {duplicates[:5]}"
        )

    lca = bc.LCA({activities[0]: 1}, METHOD)
    lca.lci(factorize=True)
    lca.lcia()
    results = {}
    for activity, identity in zip(activities, identities):
        # This Brightway build expects integer node ids in demand dictionaries.
        lca.redo_lcia({activity.id: 1})
        results[identity] = {
            "score": float(lca.score),
            "unit": str(bd.Method(METHOD).metadata.get("unit", "")),
            "activity_key": f"{activity.key[0]}::{activity.key[1]}",
            "code": str(activity.get("code", "")),
            "technology": str(activity.get("technology", "")),
            "database_name": database_name,
        }
    return results


def infrastructure_exchange_amounts(database_name: str) -> dict[tuple, dict[tuple, float]]:
    """Return unit-based technosphere inputs for matched electricity outputs."""
    result = {}
    for activity in bd.Database(database_name):
        if not is_electricity_production(activity):
            continue
        exchanges = defaultdict(float)
        for exchange in activity.exchanges():
            if exchange.get("type") != "technosphere" or exchange.get("unit") != "unit":
                continue
            provider = exchange.input
            key = (str(provider.get("name", "")), str(provider.get("location", "")))
            exchanges[key] += float(exchange.get("amount", 0))
        result[activity_identity(activity)] = dict(exchanges)
    return result


def compare_infrastructure_exchange_amounts(before: dict, after: dict) -> tuple[int, int]:
    changed_activities = 0
    changed_exchanges = 0
    for activity in before.keys() & after.keys():
        exchanges_changed = False
        for provider in before[activity].keys() | after[activity].keys():
            if before[activity].get(provider) != after[activity].get(provider):
                changed_exchanges += 1
                exchanges_changed = True
        changed_activities += int(exchanges_changed)
    return changed_activities, changed_exchanges


def run_variant(
    *,
    enabled: bool,
    database_name: str,
    scenario_csv_dir: Path,
    source_version: str,
) -> dict[tuple[str, ...], dict]:
    scenario = {
        "model": "remind",
        "pathway": "SSP2-PkBudg1000",
        "year": 2050,
        "filepath": scenario_csv_dir,
    }
    print(f"Building {'adjusted' if enabled else 'pre-adjustment'} variant", flush=True)
    ndb = NewDatabase(
        scenarios=[scenario],
        source_db=SOURCE_DB,
        source_version=source_version,
        source_type="brightway",
        system_model="cutoff",
        biosphere_name=BIOSPHERE,
        key=None,  # The local preprocessed scenario CSV is plaintext.
        use_cached_inventories=False,
        use_cached_database=True,
        quiet=True,
        keep_imports_uncertainty=False,
        keep_source_db_uncertainty=False,
        # The report-enabled export materializes the inventory store instead
        # of consuming the compact store directly. In the installed fast
        # exporter, compact consume mode drops post-update amount overlays.
        generate_reports=True,
        inventory_backend="compact",
        cleanup_expired_caches=False,
    )
    if enabled:
        ndb.update(sectors=["electricity"], persist=False)
    else:
        # Some NewDatabase initialization paths lazily attach transformation
        # methods, so create=True makes the no-op override robust to that path.
        with patch.object(
            Electricity,
            "update_power_plant_infrastructure",
            lambda self: None,
            create=True,
        ):
            ndb.update(sectors=["electricity"], persist=False)
    ndb.write_db_to_brightway(database_name)
    print(f"Scoring electricity production activities in {database_name}", flush=True)
    return score_database(database_name)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario-dir", type=Path, required=True)
    parser.add_argument("--scenario-csv", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--source-version", default="3.12")
    args = parser.parse_args()

    if not args.scenario_dir.is_dir() or not args.scenario_csv.is_file():
        parser.error("scenario directory and CSV must exist")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    bd.projects.set_current(PROJECT)
    for database in (SOURCE_DB, BIOSPHERE):
        if database not in bd.databases:
            raise RuntimeError(f"Required Brightway database missing: {database}")
    if METHOD not in bd.methods:
        raise RuntimeError(f"Required LCIA method missing: {METHOD}")
    if "premise" not in sys.modules:
        raise RuntimeError("Premise import did not initialize")

    before_name = "premise-capfactor-off-remind-2050"
    after_name = "premise-capfactor-on-remind-2050"
    existing = {before_name, after_name}.intersection(bd.databases)
    if existing:
        raise RuntimeError(f"Refusing to overwrite Brightway database(s): {sorted(existing)}")

    before = run_variant(
        enabled=False,
        database_name=before_name,
        scenario_csv_dir=args.scenario_dir,
        source_version=args.source_version,
    )
    after = run_variant(
        enabled=True,
        database_name=after_name,
        scenario_csv_dir=args.scenario_dir,
        source_version=args.source_version,
    )
    infrastructure_changed_activities, infrastructure_changed_exchanges = (
        compare_infrastructure_exchange_amounts(
            infrastructure_exchange_amounts(before_name),
            infrastructure_exchange_amounts(after_name),
        )
    )

    all_ids = sorted(set(before) | set(after))
    rows = []
    for identity in all_ids:
        old, new = before.get(identity), after.get(identity)
        old_score = old["score"] if old else None
        new_score = new["score"] if new else None
        delta = new_score - old_score if old_score is not None and new_score is not None else None
        pct = (
            100 * delta / abs(old_score)
            if delta is not None and old_score != 0
            else None
        )
        rows.append(
            {
                "name": identity[0],
                "reference_product": identity[1],
                "location": identity[2],
                "unit": identity[3],
                "code_without_capacity_factor_adjustment": old["code"] if old else None,
                "code_with_capacity_factor_adjustment": new["code"] if new else None,
                "climate_change_unit": (new or old)["unit"],
                "score_without_capacity_factor_adjustment": old_score,
                "score_with_capacity_factor_adjustment": new_score,
                "absolute_change": delta,
                "percent_change": pct,
                "matched": old is not None and new is not None,
            }
        )

    comparison_path = args.output_dir / "electricity_production_scores.csv"
    with comparison_path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

    matched = [row for row in rows if row["matched"]]
    deltas = [row["percent_change"] for row in matched if row["percent_change"] is not None]
    absolute = [row["absolute_change"] for row in matched if row["absolute_change"] is not None]
    method_unit = str(bd.Method(METHOD).metadata.get("unit", ""))
    summary = {
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "premise_version": premise.__version__,
        "premise_source_file": str(Path(premise.__file__).resolve()),
        "premise_git_commit": __import__("subprocess").check_output(
            ["git", "rev-parse", "HEAD"], cwd=Path(__file__).resolve().parents[1], text=True
        ).strip(),
        "brightway_project": PROJECT,
        "source_database": SOURCE_DB,
        "source_version": args.source_version,
        "scenario": {"model": "REMIND", "pathway": "SSP2-PkBudg1000", "year": 2050},
        "input_csv": str(args.scenario_csv.resolve()),
        "input_csv_sha256": sha256(args.scenario_csv),
        "functional_unit": "1 kilowatt hour electricity production activity",
        "method": list(METHOD),
        "method_unit": method_unit,
        "comparison": "Same Premise update with only update_power_plant_infrastructure disabled in baseline.",
        "activity_counts": {
            "without_adjustment": len(before),
            "with_adjustment": len(after),
            "union": len(rows),
            "matched": len(matched),
            "unmatched": len(rows) - len(matched),
        },
        "changed_infrastructure_inputs": {
            "activities": infrastructure_changed_activities,
            "exchange_provider_edges": infrastructure_changed_exchanges,
        },
        "score_change_counts": {
            "decreased": sum(row["absolute_change"] < 0 for row in matched),
            "increased": sum(row["absolute_change"] > 0 for row in matched),
            "unchanged": sum(row["absolute_change"] == 0 for row in matched),
        },
        "delta_percent_summary": {
            "mean": statistics.mean(deltas) if deltas else None,
            "median": statistics.median(deltas) if deltas else None,
            "minimum": min(deltas) if deltas else None,
            "maximum": max(deltas) if deltas else None,
        },
        "delta_absolute_summary": {
            "sum": float(np.sum(absolute)) if absolute else None,
            "mean": statistics.mean(absolute) if absolute else None,
        },
        "csv": comparison_path.name,
    }
    (args.output_dir / "summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(json.dumps(summary["activity_counts"], indent=2), flush=True)
    print(f"Wrote {comparison_path}", flush=True)
    print(f"Wrote {args.output_dir / 'summary.json'}", flush=True)
    for database_name in (before_name, after_name):
        if database_name in bd.databases:
            del bd.databases[database_name]
            print(f"Removed temporary Brightway database {database_name}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
