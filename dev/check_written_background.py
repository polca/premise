"""Audit persisted Brightway inventories without modifying their data.

Run in the Brightway environment. The manifest maps project names to lists of
exact database names. JSON output contains aggregate checks and bounded examples.
"""

import argparse
from collections import Counter
import json
import math
from pathlib import Path
import pickle
import sqlite3

import bw2data as bd


def audit_database(connection, name):
    """Check the contents of one written database, retaining nominal exceptions."""
    counts = Counter()
    samples = {}
    identities = Counter()
    activity_by_key = {}
    production_count = Counter()

    def record(check, *example):
        counts[check] += 1
        examples = samples.setdefault(check, [])
        if len(examples) < 10:
            examples.append(example)

    for code, kind, blob in connection.execute(
        "SELECT code, type, data FROM activitydataset WHERE database = ?", (name,)
    ):
        data = pickle.loads(blob)
        identity = tuple(
            data.get(key) for key in ("name", "reference product", "location", "unit")
        )
        identities[identity] += 1
        activity_by_key[code] = identity
        counts["activities"] += 1
        counts[f"activity_type:{kind}"] += 1
        if not all(isinstance(value, str) and value.strip() for value in identity):
            record("incomplete_activity_identity", code, identity)
    for identity, number in identities.items():
        if number > 1:
            record("duplicate_activity_identity", identity, number)
            counts["activities_in_duplicate_identities"] += number

    negative_references = set()
    for code, blob in connection.execute(
        """SELECT output_code, data FROM exchangedataset
           WHERE output_database = ? AND input_database = ?
                 AND input_code = output_code AND type = 'production'""",
        (name, name),
    ):
        value = pickle.loads(blob).get("amount")
        if isinstance(value, (int, float)) and value < 0:
            negative_references.add(code)

    external_targets = {}
    for (database,) in connection.execute(
        """SELECT DISTINCT input_database FROM exchangedataset
           WHERE output_database = ? AND input_database != ?""",
        (name, name),
    ):
        for code, blob in connection.execute(
            "SELECT code, data FROM activitydataset WHERE database = ?", (database,)
        ):
            data = pickle.loads(blob)
            external_targets[(database, code)] = tuple(
                data.get(field)
                for field in ("name", "reference product", "location", "unit")
            )

    query = """
        SELECT e.output_code, e.input_database, e.input_code, e.type, e.data, a.id
        FROM exchangedataset e
        LEFT JOIN activitydataset a ON a.database = e.input_database AND a.code = e.input_code
        WHERE e.output_database = ?
    """
    for (
        output,
        supplier_database,
        supplier_code,
        kind,
        blob,
        supplier_id,
    ) in connection.execute(query, (name,)):
        data = pickle.loads(blob)
        amount = data.get("amount")
        owner = activity_by_key.get(output)
        supplier = (supplier_database, supplier_code)
        counts["exchanges"] += 1
        counts[f"exchange_type:{kind}"] += 1
        if owner is None:
            record("missing_exchange_owner", output)
        if supplier_id is None:
            record("missing_supplier", output, supplier, kind)
        if tuple(data.get("input", ())) != supplier or tuple(
            data.get("output", ())
        ) != (name, output):
            record("serialized_key_mismatch", output, supplier, kind)
        unit = data.get("unit")
        if not isinstance(unit, str) or not unit.strip():
            record("missing_exchange_unit", output, supplier, kind)
        internal = supplier_database == name
        target = (
            activity_by_key.get(supplier_code)
            if internal
            else external_targets.get(supplier)
        )
        if target and unit != target[3]:
            record(
                (
                    "internal_supplier_unit_difference"
                    if internal
                    else "external_supplier_unit_difference"
                ),
                output,
                supplier,
                kind,
                unit,
                target[3],
            )
        if (
            not isinstance(amount, (int, float))
            or isinstance(amount, bool)
            or not math.isfinite(amount)
        ):
            record("invalid_amount", output, supplier, kind, str(amount))
            continue
        sign = "zero" if amount == 0 else "positive" if amount > 0 else "negative"
        counts[f"sign:{kind}:{sign}"] += 1
        if (
            kind == "technosphere"
            and supplier_database == name
            and supplier_code in negative_references
        ):
            counts[f"negative_reference_demand:{sign}"] += 1
            if amount > 0:
                record("positive_demand_on_negative_reference", owner, target, amount)
        if kind == "production":
            if supplier != (name, output):
                record("nonself_production", output, supplier, amount)
            else:
                production_count[output] += 1
                if amount < 0:
                    record("negative_self_production", owner, amount)
                elif amount == 0:
                    record("zero_self_production", owner)

    for code, identity in activity_by_key.items():
        if production_count[code] != 1:
            record(
                "self_production_count_difference",
                code,
                identity,
                production_count[code],
            )
    return {
        "database": name,
        "counts": dict(sorted(counts.items())),
        "examples": samples,
    }


def main():
    """Run a read-only audit of the databases listed in the supplied manifest."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    results = []
    for project, names in json.loads(args.manifest.read_text()).items():
        bd.projects.set_current(project, update=False)
        filename = Path(bd.projects.dir) / "lci" / "databases.db"
        with sqlite3.connect(filename.as_uri() + "?mode=ro", uri=True) as connection:
            for name in names:
                metadata = bd.databases[name]
                report = audit_database(connection, name)
                report["project"] = project
                report["metadata"] = {
                    key: metadata.get(key)
                    for key in (
                        "background",
                        "iam_model",
                        "pathway",
                        "representative_time",
                        "system_model",
                    )
                }
                results.append(report)
                print(
                    name,
                    report["counts"]["activities"],
                    report["counts"]["exchanges"],
                    flush=True,
                )
    args.output.write_text(json.dumps(results, indent=2, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
