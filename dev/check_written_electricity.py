"""Trace written high-voltage electricity markets to captured Premise IAM inputs."""

import argparse
from collections import Counter
import gzip
import json
import math
from pathlib import Path
import pickle

import bw2data as bd

MARKET = "market group for electricity, high voltage"
TOLERANCE = 1e-8


def assert_close(expected, observed):
    return math.isclose(expected, observed, rel_tol=TOLERANCE, abs_tol=TOLERANCE)


def audit(database_name, year, data):
    """Reconstruct the global mix from regional volumes and inspect regional shares."""
    electricity = data["electricity_mix"]
    production = data["production_volumes"].sel(variables=electricity.variables.values)
    regions = [str(value) for value in production.region.values if value != "World"]
    regional = production.sel(region=regions).sum("variables")
    ratio = regional / regional.sum("region")
    ratios = ratio.sel(year=year) if year in ratio.year else ratio.interp(year=year)
    expected = {
        region: float(ratios.sel(region=region).item())
        for region in regions
        if ratios.sel(region=region).item() > 0
    }
    markets = {}
    for row in bd.Database(database_name):
        if row.get("name") == MARKET:
            markets.setdefault(row["location"], []).append(row)
    (world,) = markets["World"]
    observed = Counter()
    for edge in world.technosphere():
        supplier = edge.input
        if (
            supplier["name"] != MARKET
            or supplier["reference product"] != "electricity, high voltage"
        ):
            raise ValueError(f"Unexpected World market supplier {supplier.key!r}.")
        observed[supplier["location"]] += edge["amount"]
    world_comparison = [
        {
            "region": region,
            "expected": expected.get(region, 0),
            "observed": observed.get(region, 0),
            "pass": assert_close(expected.get(region, 0), observed.get(region, 0)),
        }
        for region in sorted(expected.keys() | observed.keys())
    ]
    regional_comparison = []
    for region in regions:
        candidates = markets.get(region, ())
        if len(candidates) != 1:
            regional_comparison.append(
                {"region": region, "markets_found": len(candidates), "pass": False}
            )
            continue
        (market,) = candidates
        shares = Counter()
        loss = 0.0
        for edge in market.technosphere():
            if edge.input.key == market.key:
                loss += edge["amount"]
            else:
                shares[edge.get("premise electricity technology", "")] += edge["amount"]
        contribution = sum(shares.values())
        regional_comparison.append(
            {
                "region": region,
                "generation_shares": contribution,
                "self_input_loss": loss,
                "amount_with_technology_tag": contribution - shares.get("", 0),
                "pass": assert_close(1, contribution) and 0 <= loss < 1,
            }
        )
    return {
        "database": database_name,
        "year": year,
        "tolerance": TOLERANCE,
        "world_production_weights": world_comparison,
        "regional_supply_balance": regional_comparison,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project")
    parser.add_argument("database")
    parser.add_argument("year", type=int)
    parser.add_argument("iam_capture", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    bd.projects.set_current(args.project, update=False)
    with gzip.open(args.iam_capture, "rb") as stream:
        iam_data = pickle.load(stream)
    report = audit(args.database, args.year, iam_data)
    args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
