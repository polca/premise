"""Check quantities and scope in selected written Premise sector inventories."""

import argparse
from collections import Counter
import json
import math
from pathlib import Path

import bw2data as bd

from premise.materials.mining import load_tailings_config
from premise.core.utils import get_fuel_properties

from check_written_sector_markets import (
    at_year,
    identity,
    independent_mix,
    load,
    vector,
)

TAILINGS = {
    "backfilling": "sulfidic tailings - backfill",
    "impoundment": "sulfidic tailings - impoundment",
    "flocculation": "sulfidic tailings - flocculation",
    "roasting": "sulfidic tailings - roasting",
}
DIRECT_DRIVE_SUFFIX = ", direct drive"
CDR_TREATMENTS = {
    "treatment of direct air capture system, sorbent-based, 100ktCO2",
    "treatment of direct air capture system, solvent-based, 1MtCO2",
}
FUEL_MARKETS = {
    "market for diesel",
    "market for petrol",
    "market for natural gas, high pressure",
}
HEAT_MARKETS = {
    "market for heat, for buildings": "buildings_heat_end_use",
    "market for heat, district or industrial": "industrial_heat_end_use",
    "market for heat, secondary, district or industrial": "secondary_heat_supply",
}


def close(left, right):
    return math.isclose(left, right, rel_tol=1e-8, abs_tol=1e-10)


def compare_tailings(nodes, model, year):
    configuration = load_tailings_config(model)["mean"]
    expected_year = at_year(configuration, year)
    output = []
    for node in nodes:
        if not node["name"].startswith("market for sulfidic tailings"):
            continue
        region = node["location"]
        if region not in expected_year.region:
            continue
        shares = expected_year.sel(region=region)
        expected = {
            str(k): -float(v)
            for k, v in zip(shares.technology.values, shares.values, strict=True)
        }
        actual = Counter()
        for edge in node.technosphere():
            supplier = edge.input
            kinds = [
                technology
                for key, technology in TAILINGS.items()
                if key in supplier["name"]
            ]
            role = kinds[0] if len(kinds) == 1 else supplier["name"]
            actual[role] += edge["amount"]
        output.append({"activity": identity(node), "shares": vector(expected, actual)})
    return output


def compare_wind(nodes):
    index = {identity(node): node for node in nodes}
    output = []
    for key, variant in index.items():
        if not key[0].endswith(DIRECT_DRIVE_SUFFIX):
            continue
        base = index.get((key[0].removesuffix(DIRECT_DRIVE_SUFFIX), *key[1:]))
        if base is None:
            continue
        expected = Counter()
        observed = Counter()
        routed_variants = 0
        for edge in base.technosphere():
            target = identity(edge.input)
            expected[str(target)] += edge["amount"]
        for edge in variant.technosphere():
            target = identity(edge.input)
            if target[0].endswith(DIRECT_DRIVE_SUFFIX):
                routed_variants += 1
                target = (target[0].removesuffix(DIRECT_DRIVE_SUFFIX), *target[1:])
            observed[str(target)] += edge["amount"]
        shares = vector(expected, observed)
        output.append(
            {
                "activity": key,
                "direct_drive_links": routed_variants,
                "changed_inputs": {
                    row: entry for row, entry in shares.items() if not entry["pass"]
                },
            }
        )
    return output


def compare_fuels(nodes, iam, year):
    output = []
    for node in nodes:
        if node["name"] not in FUEL_MARKETS or node["location"] == "World":
            continue
        ledger = node.get("premise fuel properties")
        if not ledger or not ledger.get("components"):
            continue
        region = node["location"]
        attribute = {
            "market for diesel": "diesel_blend",
            "market for petrol": "petrol_blend",
            "market for natural gas, high pressure": "natural_gas_blend",
        }[node["name"]]
        if attribute not in iam or region not in iam[attribute].region:
            continue
        raw = at_year(iam[attribute], year).sel(region=region)
        expected = independent_mix(
            dict(zip(raw.variables.values.tolist(), raw.values.tolist(), strict=True))
        )
        purchases = Counter()
        for edge in node.technosphere():
            purchases[identity(edge.input)] += edge["amount"]
        by_supplier = {}
        for item in ledger["components"]:
            key = (item["name"], item["product"], item["location"], item["unit"])
            by_supplier.setdefault(key, []).append(item)
        energy_by_technology = Counter()
        unconfirmed = []
        for key, components in by_supplier.items():
            written = purchases[key]
            recorded = sum(item["amount"] for item in components)
            if not close(written, recorded):
                unconfirmed.append((key, recorded, written))
            if recorded:
                for component in components:
                    energy = (
                        written
                        * component["amount"]
                        / recorded
                        * component["energy_MJ_per_unit"]
                    )
                    energy_by_technology[component["technology"]] += energy
        expected_energy = ledger["reference energy MJ per unit"]
        actual_energy = sum(energy_by_technology.values())
        output.append(
            {
                "activity": identity(node),
                "expected_energy_MJ": expected_energy,
                "written_energy_MJ": actual_energy,
                "energy_closes": close(expected_energy, actual_energy),
                "supplier_differences_from_ledger": unconfirmed,
                "shares": vector(expected, independent_mix(energy_by_technology)),
            }
        )
    return output


def compare_heat(nodes, iam, year):
    results = []
    for node in nodes:
        name, region = node["name"], node["location"]
        if name not in HEAT_MARKETS or region == "World":
            continue
        data = iam.get(HEAT_MARKETS[name])
        if data is not None and region not in data.region:
            continue
        raw = {}
        if data is not None:
            selected = at_year(data, year).sel(region=region)
            raw = {
                str(technology): float(amount)
                for technology, amount in zip(
                    selected.variables.values, selected.values, strict=True
                )
                if amount > 0
            }
        shares = Counter()
        ancillary = Counter()
        for edge in node.technosphere():
            supplier = edge.input
            label = supplier["name"].lower()
            if (
                supplier["unit"] == "megajoule"
                and "heat" in label
                and "distribution" not in label
            ):
                shares[supplier["name"]] += edge["amount"]
            else:
                ancillary[supplier["name"]] += edge["amount"]
        results.append(
            {
                "activity": identity(node),
                "raw_IAM_input": raw,
                "heat_suppliers": shares,
                "heat_supplier_total": sum(shares.values()),
                "other_exchanges": ancillary,
                "frozen_heat_proxy": any(
                    "frozen legacy mix" in label for label in shares
                ),
            }
        )
    return results


def compare_clinker_thermal_balance(nodes):
    lhv = get_fuel_properties()["hard coal"]["lhv"]["value"]
    results = []
    for node in nodes:
        parameters = node.get("log parameters", {})
        if "new accounted fuel energy per kg clinker" not in parameters:
            continue
        coal_before = parameters["initial hard coal energy per kg clinker"]
        initial = parameters["accounted initial fuel energy per kg clinker"]
        target = (
            parameters["initial energy input per ton clinker"]
            * parameters["energy scaling factor"]
            / 1000
        )
        expected_coal = max(0, coal_before + target - initial)
        observed_coal = 0.0
        for edge in node.technosphere():
            supplier = edge.input
            label = f"{supplier['name']} {supplier['reference product']}".lower()
            if (
                "hard coal" in label
                and supplier["unit"] == "kilogram"
                and edge["amount"] > 0
            ):
                observed_coal += edge["amount"] * lhv
        accounted = initial - coal_before + observed_coal
        reported = parameters["new accounted fuel energy per kg clinker"]
        results.append(
            {
                "activity": identity(node),
                "target_MJ_per_kg": target,
                "expected_coal_MJ_per_kg": expected_coal,
                "written_coal_MJ_per_kg": observed_coal,
                "accounted_MJ_per_kg": accounted,
                "accounted_reported_MJ_per_kg": reported,
                "expected_unmet_reduction_MJ_per_kg": target - accounted,
                "pass": close(expected_coal, observed_coal)
                and close(accounted, reported),
            }
        )
    return results


def compare_final_energy(nodes):
    output = []
    for node in nodes:
        metadata = node.get("energy use source")
        if not metadata or node["unit"] != "megajoule":
            continue
        metadata = json.loads(metadata) if isinstance(metadata, str) else metadata
        if node["name"] != "electricity, used in passenger car":
            continue
        if node.get("emptied"):
            forwarding = [
                edge
                for edge in node.technosphere()
                if edge.input["name"] == node["name"]
                and edge.input["reference product"] == node["reference product"]
                and edge.input["unit"] == node["unit"]
                and edge.input["location"] != node["location"]
            ]
            count = len(list(node.technosphere()))
            output.append(
                {
                    "activity": identity(node),
                    "forwarding_targets": [identity(edge.input) for edge in forwarding],
                    "shares": [edge["amount"] for edge in forwarding],
                    "forwarding_preserves_scope": count == len(forwarding)
                    and close(sum(edge["amount"] for edge in forwarding), 1.0),
                }
            )
            continue
        purchased = sum(
            edge["amount"] * 3.6
            for edge in node.technosphere()
            if "electricity" in edge.input["reference product"].lower()
            and edge.input["unit"] == "kilowatt hour"
            and "storage capacity" not in edge.input["reference product"].lower()
        )
        written = Counter()
        for edge in node.technosphere():
            supplier = identity(edge.input)
            written[supplier[:2]] += edge["amount"]
        expected = Counter()
        for item in metadata.get("retained equipment", ()):
            supplier = tuple(item["supplier"][:2])
            expected[supplier] += (
                item["amount per vehicle"]
                * item["vehicle per source service"]
                * item["replacement correction factor"]
                / metadata["purchased MJ per source service"]
            )
        excluded = [
            (
                item["supplier"]
                if isinstance(item["supplier"], str)
                else item["supplier"][0]
            )
            for item in metadata.get("excluded", ())
        ]
        output.append(
            {
                "activity": identity(node),
                "source": metadata["source"],
                "expected_purchased_MJ": 1.0,
                "written_purchased_MJ": purchased,
                "one_MJ": close(1.0, purchased),
                "equipment": vector(
                    {str(k): v for k, v in expected.items()},
                    {str(k): written[k] for k in expected},
                ),
                "excluded_supplier_still_present": sorted(
                    set(excluded) & {key[0] for key in written}
                ),
            }
        )
    return output


def compare_dac_treatment(nodes):
    output = []
    for node in nodes:
        if node["name"] not in CDR_TREATMENTS:
            continue
        for edge in node.technosphere():
            supplier = edge.input
            if (
                supplier["name"] != node["name"]
                or supplier["location"] == node["location"]
            ):
                continue
            signature = lambda item: sum(
                exc["amount"] for exc in item.production() if exc.input.key == item.key
            )
            reference, regional_reference = signature(node), signature(supplier)
            output.append(
                {
                    "activity": identity(node),
                    "supplier": identity(supplier),
                    "reference": reference,
                    "supplier_reference": regional_reference,
                    "expected": (
                        -1.0 if reference < 0 and regional_reference < 0 else None
                    ),
                    "observed": edge["amount"],
                    "physical_sign": edge["amount"] / regional_reference > 0,
                }
            )
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project")
    parser.add_argument("database")
    parser.add_argument("model")
    parser.add_argument("year", type=int)
    parser.add_argument("iam_capture", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    bd.projects.set_current(args.project, update=False)
    nodes = list(bd.Database(args.database))
    iam = load(args.iam_capture)
    checks = {
        "mining": compare_tailings(nodes, args.model, args.year),
        "renewable": compare_wind(nodes),
        "fuels": compare_fuels(nodes, iam, args.year),
        "heat": compare_heat(nodes, iam, args.year),
        "cement": compare_clinker_thermal_balance(nodes),
        "final energy": compare_final_energy(nodes),
        "cdr": compare_dac_treatment(nodes),
    }
    args.output.write_text(json.dumps(checks, indent=2, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
