"""Check written technology shares against IAM data and captured supplier roles."""

import argparse
from collections import Counter, defaultdict
import gzip
import json
import math
from pathlib import Path
import pickle

import bw2data as bd
import yaml

from premise.core.filesystem_constants import VARIABLES_DIR

TECHNOLOGIES = {
    "electricity": ("electricity_mix", "market group for electricity, high voltage"),
    "biomass": ("biomass_mix", "market for lignocellulosic biomass, used as fuel"),
}
BATTERY_MARKET = "market for battery capacity (MIX scenario)"
BATTERY_SUPPLIERS = {
    "LAB": "Li-ion, Li-O2",
    "LFP": "Li-ion, LFP",
    "LSB": "Li-sulfur, Li-S",
    "NCA": "Li-ion, NCA",
    "NMC111": "Li-ion, NMC111",
    "NMC532": "Li-ion, NMC532",
    "NMC622": "Li-ion, NMC622",
    "NMC811": "Li-ion, NMC811",
    "NMC900-Si": "Li-ion, NMC955",
    "SIB": "sodium-ion, SiB",
    "ASSB (polymer)": "all-solid-state battery, polymer",
    "ASSB (oxidic)": "all-solid-state battery, oxidic",
    "ASSB (sulfidic)": "all-solid-state battery, sulfidic",
}
STANDARD_MARKETS = {
    "market for transport, freight, sea, container ship": "ships",
    "market for transport, passenger bus": "buses",
    "market for transport, motorbike": "two_wheelers",
    "market for transport, freight, train": "trains",
    "market for transport, passenger car": "cars",
    "market for transport, freight, lorry": "trucks",
    "market for clinker": "cement",
    "Steel, low-alloyed, at plant": "steel",
    "market for steel, low-alloyed": "steel",
    "market for carbon dioxide removal": "cdr",
    "market for heat, secondary, district or industrial": "heat",
    "market for heat, for buildings": "heat",
    "market for heat, district or industrial": "heat",
}
HEAT_INPUTS = {
    "market for heat, secondary, district or industrial": "secondary_heat_supply",
    "market for heat, for buildings": "buildings_heat_end_use",
    "market for heat, district or industrial": "industrial_heat_end_use",
}
HEAT_LAYERS = {
    "market for heat, secondary, district or industrial": "secondary_supply",
    "market for heat, for buildings": "buildings_end_use",
    "market for heat, district or industrial": "industrial_end_use",
}


def load(path):
    with gzip.open(path, "rb") as stream:
        return pickle.load(stream)


def at_year(array, year):
    year = min(int(array.year.max()), max(int(array.year.min()), year))
    return array.sel(year=year) if year in array.year else array.interp(year=year)


def identity(row):
    return tuple(row.get(k) for k in ("name", "reference product", "location", "unit"))


def provider_key(edge):
    supplier = edge.input
    return identity(supplier)


def vector(expected, actual):
    return {
        key: {
            "expected": expected.get(key, 0.0),
            "written": actual.get(key, 0.0),
            "pass": math.isclose(
                expected.get(key, 0.0), actual.get(key, 0.0), rel_tol=1e-5, abs_tol=1e-8
            ),
        }
        for key in sorted(set(expected) | set(actual), key=str)
    }


def independent_mix(raw):
    positive = {key: value for key, value in raw.items() if value > 0}
    total = sum(positive.values())
    return {key: value / total for key, value in positive.items()}


def cdr_inputs(iam, model, year, mapped_roles):
    raw = at_year(iam["production_volumes"], year).copy(deep=True)
    definitions = yaml.safe_load(
        (VARIABLES_DIR / "carbon_dioxide_removal.yaml").read_text()
    )
    feedstocks = yaml.safe_load(
        (VARIABLES_DIR / "iam_region_to_bioethanol_feedstock.yaml").read_text()
    )
    wood = feedstocks.get(model, {}).get("wood", {})
    energy = at_year(iam["cdr_energy_use"], year) if "cdr_energy_use" in iam else None
    aliases = defaultdict(list)
    for role in mapped_roles.keys() & set(raw.variables.values.tolist()):
        metadata = definitions.get(role, {})
        sources = metadata.get("iam_aliases", {}).get(model, ())
        if isinstance(sources, str):
            sources = [sources]
        carriers = [
            f"{role} - {carrier}"
            for carrier, labels in metadata.get("energy_use_aliases", {}).items()
            if labels.get(model)
            and energy is not None
            and f"{role} - {carrier}" in energy.variables
        ]
        if sources and carriers:
            aliases[tuple(sorted(sources))].append((role, carriers))
        feedstock = next(
            (item for item in ("eucalyptus", "poplar") if item in role), None
        )
        if feedstock and "afforestation" in role and feedstock in wood.values():
            for region in raw.region.values:
                if region != "World" and wood.get(region) != feedstock:
                    raw.loc[dict(region=region, variables=role)] = 0
    for routes in aliases.values():
        if len(routes) < 2:
            continue
        for region in raw.region.values:
            values = {
                role: abs(float(energy.sel(region=region, variables=carriers).sum()))
                for role, carriers in routes
            }
            total = sum(values.values())
            for role, value in values.items():
                raw.loc[dict(region=region, variables=role)] *= (
                    value / total if total > 0 else 1 / len(routes)
                )
    return abs(raw).expand_dims(year=[year])


def tagged_markets(sector, iam, year, captured, activities):
    attribute, name = TECHNOLOGIES[sector]
    field = (
        "premise electricity technology"
        if sector == "electricity"
        else "premise market technology"
    )
    raw = at_year(iam[attribute], year)
    checks = []
    for target in captured:
        activity = target["activity"]
        label = identity(activity)
        if label[0] != name or label[2] == "World":
            continue
        observed = activities.get(label)
        if observed is None:
            checks.append({"region": label[2], "missing_activity": label})
            continue
        shares = raw.sel(region=label[2])
        expected = independent_mix(
            {
                str(key): float(value)
                for key, value in zip(
                    shares.variables.values, shares.values, strict=True
                )
                if sector != "electricity" or str(key).lower() != "solar pv residential"
            }
        )
        by_role = defaultdict(Counter)
        for edge in target["exchanges"]:
            if field in edge:
                key = (edge["name"], edge["product"], edge["location"], edge["unit"])
                by_role[key][edge[field]] += edge["amount"]
        observed_by_provider = Counter()
        for edge in observed.technosphere():
            key = provider_key(edge)
            if key != label:
                observed_by_provider[key] += edge["amount"]
        written_by_role = Counter()
        unmatched = {}
        relocated = []
        group_expected = {}
        for key, roles in by_role.items():
            group_expected[str(key)] = sum(roles.values())
        supplier_check = vector(
            group_expected, {str(k): v for k, v in observed_by_provider.items()}
        )
        for key, amount in observed_by_provider.items():
            roles = by_role.get(key)
            if roles is None:
                alternatives = [
                    target
                    for target, values in by_role.items()
                    if (*target[:2], target[3]) == (*key[:2], key[3])
                    and target not in observed_by_provider
                    and math.isclose(
                        sum(values.values()), amount, rel_tol=1e-5, abs_tol=1e-12
                    )
                ]
                if len(alternatives) == 1:
                    (target,) = alternatives
                    roles = by_role[target]
                    relocated.append(
                        {
                            "stage_supplier": target,
                            "written_supplier": key,
                            "amount": amount,
                        }
                    )
            if not roles:
                unmatched[str(key)] = amount
            elif len(roles) == 1:
                written_by_role[next(iter(roles))] += amount
            elif supplier_check[str(key)]["pass"]:
                written_by_role.update(roles)
            else:
                unmatched[str(key)] = amount
        checks.append(
            {
                "region": label[2],
                "shares": vector(expected, written_by_role),
                "unmatched_suppliers": unmatched,
                "same_role_different_locations": relocated,
                "shared_provider_count": sum(
                    len(roles) > 1 for roles in by_role.values()
                ),
                "different_supplier_amounts": {
                    k: v for k, v in supplier_check.items() if not v["pass"]
                },
            }
        )
    return checks


def battery_market(iam, year, activities):
    raw = at_year(iam["battery_mobile_scenarios"], year).sel(scenario="MIX")
    expected = independent_mix(
        dict(zip(raw.chemistry.values.tolist(), raw.values.tolist(), strict=True))
    )
    rows = [node for key, node in activities.items() if key[0] == BATTERY_MARKET]
    (node,) = rows
    chemistry = {
        f"market for battery capacity, {name}".casefold(): key
        for key, name in BATTERY_SUPPLIERS.items()
    }
    actual = Counter()
    for edge in node.technosphere():
        supplier = edge.input
        if supplier["unit"] == node["unit"]:
            actual[
                chemistry.get(supplier["name"].casefold(), supplier["name"])
            ] += edge["amount"]
    return vector(expected, actual)


def mapped_market(mapping, production, year, activities):
    name, unit = mapping["name"], mapping["unit"]
    inverse = defaultdict(set)
    for role, providers in mapping["suppliers"].items():
        for provider in providers:
            inverse[tuple(provider)].add(role)
    raw = at_year(production, year)
    roles = set(raw.variables.values.tolist()) & mapping["suppliers"].keys()
    checks = []
    for key, node in activities.items():
        if (
            key[:2] != (name, mapping["product"])
            or key[2] not in raw.region
            or key[2] == "World"
        ):
            continue
        available = raw.sel(region=key[2])
        expected = independent_mix(
            {role: float(available.sel(variables=role)) for role in roles}
        )
        if not expected:
            continue
        actual = Counter()
        ancillary = Counter()
        for edge in node.technosphere():
            provider = provider_key(edge)
            candidates = sorted(inverse[provider[:2]] & expected.keys())
            if len(candidates) == 1:
                actual[candidates[0]] += edge["amount"]
            elif len(candidates) > 1:
                actual[" | ".join(candidates)] += edge["amount"]
            elif (
                provider[0] == "Hot rolling, steel"
                and name == "Steel, low-alloyed, at plant"
            ):
                ancillary[provider[0]] += edge["amount"]
            elif provider[3] == unit:
                actual[str(provider)] += edge["amount"]
        check = {"region": key[2], "shares": vector(expected, actual)}
        if ancillary:
            check["ancillary"] = vector({"Hot rolling, steel": 1.0}, ancillary)
        checks.append(check)
    return checks


def delivered_heat_inputs(array, year, diagnostics):
    volumes = diagnostics.get("volumes", ())
    if array is None or not volumes:
        return None, []
    data = at_year(array, year).copy(deep=True)
    omitted = {
        (item["region"], item["technology"])
        for item in diagnostics.get("negligible unserved purchased heat", ())
    }
    discrepancies = []
    for item in volumes:
        region, role = item["region"], item["technology"]
        raw = float(data.sel(region=region, variables=role))
        if not math.isclose(raw, item["raw IAM volume"], rel_tol=1e-8, abs_tol=1e-8):
            discrepancies.append((region, role, raw, item["raw IAM volume"]))
        data.loc[dict(region=region, variables=role)] = (
            0 if (region, role) in omitted else raw * item["conversion factor"]
        )
    return data.expand_dims(year=[year]), discrepancies


TRANSPORT_EFFICIENCIES = {
    "ships": "sea_freight_efficiencies",
    "buses": "bus_efficiencies",
    "two_wheelers": "two_wheelers_efficiencies",
    "trains": "rail_freight_efficiencies",
    "cars": "passenger_car_efficiencies",
    "trucks": "road_freight_efficiencies",
}


def check_transport_efficiency(mapping, data, year, activities):
    selected = at_year(data, year)
    roles = defaultdict(set)
    for role, names in mapping["suppliers"].items():
        for name in names:
            roles[tuple(name)].add(role)
    checked = []
    for key, node in activities.items():
        if key[:2] not in roles or key[2] not in selected.region or key[2] == "World":
            continue
        candidates = roles[key[:2]] & set(selected.variables.values.tolist())
        logged = node.get("log parameters", {}).get("efficiency change")
        if len(candidates) != 1 or logged is None:
            continue
        (role,) = candidates
        ratio = float(selected.sel(region=key[2], variables=role))
        ratio = ratio if math.isfinite(ratio) else 1.0
        if ratio <= 0:
            continue
        energy_inputs = []
        for edge in node.technosphere():
            provider = edge.input
            product = provider["reference product"].lower()
            if (
                any(
                    word in product
                    for word in (
                        "electricity",
                        "diesel",
                        "gasoline",
                        "petrol",
                        "hydrogen",
                        "natural gas",
                        "ammonia",
                        "methane",
                    )
                )
                and "storage capacity" not in product
            ):
                energy_inputs.append((identity(provider), edge["amount"]))
        checked.append(
            {
                "activity": key,
                "role": role,
                "IAM_relative_efficiency": ratio,
                "expected_amount_factor": 1 / ratio,
                "recorded_amount_factor": logged,
                "factor_matches": math.isclose(
                    1 / ratio, logged, rel_tol=1e-8, abs_tol=1e-10
                ),
                "written_energy_inputs": energy_inputs,
            }
        )
    return checked


def unchanged_purchased_energy(reference, current):
    findings = []
    for sector, rows in current.get("transport_efficiency", {}).items():
        old = {
            tuple(item["activity"]): item
            for item in reference.get("transport_efficiency", {}).get(sector, ())
        }
        for row in rows:
            earlier = old.get(tuple(row["activity"]))
            if earlier is None or not row["written_energy_inputs"]:
                continue
            previous = earlier["recorded_amount_factor"]
            now = row["recorded_amount_factor"]
            if math.isclose(previous, now, rel_tol=1e-5, abs_tol=1e-8):
                continue

            def amounts(inputs):
                return sorted((tuple(provider), amount) for provider, amount in inputs)

            current_inputs = amounts(row["written_energy_inputs"])
            if current_inputs == amounts(earlier["written_energy_inputs"]):
                findings.append(
                    {
                        "sector": sector,
                        "activity": row["activity"],
                        "role": row["role"],
                        "previous_factor": previous,
                        "current_factor": now,
                        "unchanged_energy_inputs": current_inputs,
                    }
                )
    return findings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project")
    parser.add_argument("database")
    parser.add_argument("year", type=int)
    parser.add_argument("capture", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--heat-capture", type=Path)
    parser.add_argument("--reference-output", type=Path)
    args = parser.parse_args()
    bd.projects.set_current(args.project, update=False)
    prefix = args.capture / str(args.year)
    capture_file = lambda kind: prefix.with_name(f"{prefix.name}-{kind}")
    iam = load(capture_file("iam.pkl.gz"))
    mapping_file = capture_file("market-mapping.jsonl")
    mappings = (
        [
            row
            for line in mapping_file.read_text().splitlines()
            if (row := json.loads(line))["name"] in STANDARD_MARKETS
        ]
        if mapping_file.exists()
        else []
    )
    heat_capture = args.heat_capture or args.capture
    heat_file = heat_capture / f"{args.year}-heat-diagnostics.json"
    heat_diagnostics = json.loads(heat_file.read_text()) if heat_file.exists() else {}
    names = {
        BATTERY_MARKET,
        *(name for _, name in TECHNOLOGIES.values()),
        *(row["name"] for row in mappings),
    }
    names.update(
        labels[0]
        for row in mappings
        if STANDARD_MARKETS[row["name"]] in TRANSPORT_EFFICIENCIES
        for identities in row["suppliers"].values()
        for labels in identities
    )
    activities = {
        identity(node): node
        for node in bd.Database(args.database)
        if node["name"] in names
    }
    checks = {}
    for sector, tag in (("electricity", "electricity"), ("biomass", "market")):
        file = capture_file(f"{tag}-technology.pkl.gz")
        if file.exists() and TECHNOLOGIES[sector][0] in iam:
            checks[sector] = tagged_markets(
                sector, iam, args.year, load(file), activities
            )
    if "battery_mobile_scenarios" in iam and any(
        key[0] == BATTERY_MARKET for key in activities
    ):
        checks["battery"] = battery_market(iam, args.year, activities)
    for mapping in mappings:
        name = mapping["name"]
        input_data = iam.get(HEAT_INPUTS.get(name, "production_volumes"))
        if name == "market for carbon dioxide removal":
            input_data = cdr_inputs(
                iam,
                bd.databases[args.database]["iam_model"],
                args.year,
                mapping["suppliers"],
            )
        if input_data is not None:
            found = mapped_market(mapping, input_data, args.year, activities)
            if name in HEAT_INPUTS:
                delivered, differences = delivered_heat_inputs(
                    input_data, args.year, heat_diagnostics.get(HEAT_LAYERS[name], {})
                )
                if delivered is not None:
                    checks.setdefault("heat", {})[name] = {
                        "raw_to_delivered_input_differences": differences,
                        "regions": mapped_market(
                            mapping, delivered, args.year, activities
                        ),
                    }
                else:
                    checks.setdefault("heat_raw_input_diagnostic", {})[name] = found
            else:
                sector = STANDARD_MARKETS[name]
                checks[sector] = found
                efficiency_data = iam.get(TRANSPORT_EFFICIENCIES.get(sector))
                if efficiency_data is not None:
                    checks.setdefault("transport_efficiency", {})[sector] = (
                        check_transport_efficiency(
                            mapping, efficiency_data, args.year, activities
                        )
                    )
    if args.reference_output is not None:
        reference = json.loads(args.reference_output.read_text())
        checks["transport_energy_stability_flags"] = unchanged_purchased_energy(
            reference, checks
        )
    args.output.write_text(json.dumps(checks, indent=2, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
