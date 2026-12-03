"""Capture a normal Premise rerun for comparison with existing Brightway databases.

Read the local configuration and IAM key from separate sources. Capture the
scientific inventory immediately before export and at the writer boundary.
The original databases are opened read-only for validation by the other tools.
Snapshot files contain licensed data and must stay in the local results folder.
"""

import argparse
import gzip
import importlib
import json
import os
from pathlib import Path
import pickle
from unittest.mock import patch

import bw2data as bd
from premise import NewDatabase
from premise.core.transformation import BaseTransformation
from premise.core.utils import load_constants

ACTIVITY_FIELDS = (
    "code",
    "name",
    "reference product",
    "location",
    "unit",
    "type",
    "production amount",
    "log parameters",
    "comment",
    "brightpath_conversion",
)
EXCHANGE_FIELDS = (
    "input",
    "name",
    "product",
    "reference product",
    "location",
    "categories",
    "type",
    "unit",
    "amount",
    "production volume",
    "uncertainty type",
    "loc",
    "scale",
    "shape",
    "minimum",
    "maximum",
)


def selected_fields(record, fields):
    return {key: record[key] for key in fields if record.get(key) is not None}


def dump(path, value):
    temporary = path.with_suffix(".partial")
    with gzip.open(temporary, "wb", compresslevel=2) as handle:
        pickle.dump(value, handle, protocol=5)
    temporary.replace(path)


def write_inventory(path, rows):
    temporary = path.with_suffix(".partial")
    with gzip.open(temporary, "wb", compresslevel=2) as handle:
        for row in rows:
            data = selected_fields(row, ACTIVITY_FIELDS)
            data["exchanges"] = [
                selected_fields(exchange, EXCHANGE_FIELDS)
                for exchange in row.get("exchanges", ())
            ]
            pickle.dump(data, handle, protocol=5)
    temporary.replace(path)


def capture(config, output):
    module = importlib.import_module("premise.database.new_database")
    prepare = module.prepare_db_for_fast_export
    writer = module.write_brightway_database
    validate = module.validate_sector_contract
    clear_provenance = BaseTransformation.clear_validation_provenance_field
    map_proxies = BaseTransformation.region_to_proxy_dataset_mapping
    add_markets = BaseTransformation.process_and_add_markets
    project = config["project"]
    bd.projects.set_current(project, update=False)
    targets = config["written_databases"]
    assert all(target in bd.databases for target in targets), targets
    write_copies = config.get("write_copies")
    if write_copies is not None:
        if (
            len(write_copies) != len(targets)
            or len(set(write_copies)) != len(targets)
            or any(name in bd.databases for name in write_copies)
        ):
            raise ValueError("Use one new, unique name for each verification database.")

    def before_export(scenario, name, *arguments, **options):
        year = scenario["year"]
        write_inventory(output / f"{year}-before.pkl.gz", scenario["database"])
        iam_data = scenario["iam data"]
        dump(
            output / f"{year}-iam.pkl.gz",
            {
                key: value
                for key, value in vars(iam_data).items()
                if type(value).__module__.startswith("xarray.")
            },
        )
        return prepare(scenario, name, *arguments, **options)

    def capture_writer(data, name, *, metadata, **options):
        year = metadata["representative_time"][:4]
        write_inventory(output / f"{year}-export.pkl.gz", data)
        dump(output / f"{year}-metadata.pkl.gz", metadata)
        if write_copies is not None:
            writer(data, name, metadata=metadata, **options)

    def capture_contract(scenario, sector):
        result = validate(scenario, sector)
        year = scenario["year"]
        diagnostics = scenario.get(f"{sector} diagnostics")
        if diagnostics:
            (output / f"{year}-{sector}-diagnostics.json").write_text(
                json.dumps(diagnostics, default=str, ensure_ascii=False) + "\n"
            )
        if watch_activities:
            targets = []
            for row in scenario.get("_inventory_working_copy", ()):
                key = tuple(
                    row.get(field)
                    for field in ("name", "reference product", "location")
                )
                if key in watch_activities:
                    targets.append(
                        {
                            "activity": key,
                            "inputs": [
                                selected_fields(
                                    exchange,
                                    ("name", "product", "location", "unit", "amount"),
                                )
                                for exchange in row.get("exchanges", ())
                                if exchange["type"] == "technosphere"
                            ],
                        }
                    )
            with (output / f"{year}-tracked-exchanges.jsonl").open("a") as handle:
                handle.write(
                    json.dumps({"sector": sector, "activities": targets}, default=str)
                    + "\n"
                )
        with (output / f"{year}-contracts.jsonl").open("a") as handle:
            handle.write(
                json.dumps({"sector": sector, "result": result.to_dict()}, default=str)
                + "\n"
            )
        return result

    def capture_provenance(transformation, field):
        groups = getattr(transformation, "_validation_provenance_targets", {}).get(
            field, {}
        )
        if groups:
            name = field.removeprefix("premise ").replace(" ", "-")
            targets = [
                {
                    "activity": selected_fields(row, ACTIVITY_FIELDS[:5]),
                    "exchanges": [
                        selected_fields(exchange, (*EXCHANGE_FIELDS, field))
                        for exchange in row.get("exchanges", ())
                    ],
                }
                for row in groups.values()
            ]
            path = output / f"{transformation.year}-{name}.pkl.gz"
            if path.exists():
                with gzip.open(path, "rb") as handle:
                    targets = [*pickle.load(handle), *targets]
            dump(path, targets)
        return clear_provenance(transformation, field)

    watch_proxies = set(config.get("trace_proxy_names", ()))
    watch_activities = {tuple(row) for row in config.get("trace_activity_keys", ())}

    def capture_proxy_selection(transformation, datasets, regions=None):
        selected = map_proxies(transformation, datasets, regions)
        if datasets and datasets[0].get("name") in watch_proxies:
            candidates = [
                selected_fields(
                    row, ("name", "reference product", "location", "comment")
                )
                for row in datasets
            ]
            with (output / f"{transformation.year}-proxies.jsonl").open("a") as handle:
                handle.write(
                    json.dumps(
                        {
                            "transformation": type(transformation).__name__,
                            "candidates": candidates,
                            "selected_locations": {
                                region: row["location"]
                                for region, row in selected.items()
                            },
                        },
                        default=str,
                    )
                    + "\n"
                )
        return selected

    def capture_market_mapping(
        transformation, name, reference_product, unit, mapping, *arguments, **options
    ):
        result = add_markets(
            transformation,
            name,
            reference_product,
            unit,
            mapping,
            *arguments,
            **options,
        )
        if isinstance(mapping, dict):
            with (output / f"{transformation.year}-market-mapping.jsonl").open(
                "a"
            ) as handle:
                handle.write(
                    json.dumps(
                        {
                            "name": name,
                            "product": reference_product,
                            "unit": unit,
                            "transformation": type(transformation).__name__,
                            "suppliers": {
                                key: sorted(
                                    {
                                        (row["name"], row["reference product"])
                                        for row in values
                                    }
                                )
                                for key, values in mapping.items()
                            },
                            "uses_conversion_factors": bool(
                                options.get("conversion_factor")
                            ),
                        }
                    )
                    + "\n"
                )
        return result

    db = NewDatabase(key=os.environ["PREMISE_KEY"], **config["new_database"])
    sectors = config.get("sectors")
    if sectors is None and config["new_database"].get("source_family") == "uvek":
        sectors = load_constants()["UVEK_BACKGROUND"]["supported_sectors"]
    with (
        patch.object(module, "validate_sector_contract", capture_contract),
        patch.object(
            BaseTransformation, "clear_validation_provenance_field", capture_provenance
        ),
        patch.object(
            BaseTransformation,
            "region_to_proxy_dataset_mapping",
            capture_proxy_selection,
        ),
        patch.object(
            BaseTransformation, "process_and_add_markets", capture_market_mapping
        ),
    ):
        db.update(sectors, persist=False)
    expected = sectors if sectors is not None else list(db.sector_update_methods)
    assert all(scenario["applied functions"] == expected for scenario in db.scenarios)
    with (
        patch.object(module, "prepare_db_for_fast_export", before_export),
        patch.object(module, "write_brightway_database", capture_writer),
    ):
        db.write_db_to_brightway(write_copies if write_copies is not None else targets)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "config",
        type=Path,
        help="JSON with project, written_databases and new_database.",
    )
    parser.add_argument("output", type=Path, help="A new, private capture directory.")
    args = parser.parse_args()
    config = json.loads(args.config.read_text())
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True)
    os.chdir(output)
    capture(config, output)


if __name__ == "__main__":
    main()
