"""Compare a trusted Premise export snapshot against the written Brightway graph."""

import argparse
from collections import Counter
import gzip
from itertools import groupby
import json
import math
from pathlib import Path
import pickle
import sqlite3

import bw2data as bd

ABSOLUTE_TOLERANCE = 1e-12
RELATIVE_TOLERANCE = 1e-10


def identity(activity):
    return tuple(
        activity.get(field, "")
        for field in ("name", "reference product", "location", "unit")
    )


def snapshot(path):
    """Yield one activity at a time from a trusted local capture."""
    with gzip.open(path, "rb") as stream:
        while stream.peek(1):
            yield pickle.load(stream)


def input_groups(exchanges, name, activities):
    """Resolve local codes to functional identities and retain all parallel edges."""
    groups = {}
    for exchange in exchanges:
        db, code = exchange["input"]
        supplier = (
            ("local", *activities[code]) if db == name else ("external", db, code)
        )
        key = (exchange["type"], supplier, exchange.get("unit"))
        groups.setdefault(key, []).append(exchange["amount"])
    return groups


def match_groups(expected, observed):
    """Use tolerances on values only. Multiplicities and supplier roles are exact."""
    return expected.keys() == observed.keys() and all(
        len(amounts) == len(observed[key])
        and all(
            math.isclose(a, b, rel_tol=RELATIVE_TOLERANCE, abs_tol=ABSOLUTE_TOLERANCE)
            for a, b in zip(sorted(amounts), sorted(observed[key]), strict=True)
        )
        for key, amounts in expected.items()
    )


def compare(connection, name, path, snapshot_database=None):
    """Compare reference identities, provider identities, multiplicities and quantities."""
    persisted = {
        code: identity(pickle.loads(blob))
        for code, blob in connection.execute(
            "SELECT code, data FROM activitydataset WHERE database = ?", (name,)
        )
    }
    rerun = {row["code"]: identity(row) for row in snapshot(path)}
    affected = Counter(persisted.values()) - Counter(rerun.values())
    missing = Counter(rerun.values()) - Counter(persisted.values())
    codes = {}
    for code, item in persisted.items():
        codes.setdefault(item, []).append(code)
    stored = {}
    sql = """
        SELECT output_code, data FROM exchangedataset
        WHERE output_database = ? ORDER BY output_code
    """
    for code, rows in groupby(connection.execute(sql, (name,)), key=lambda row: row[0]):
        stored[code] = input_groups(
            (pickle.loads(blob) for _, blob in rows), name, persisted
        )

    differences = []
    counts = Counter()
    different_datasets = Counter()
    for row in snapshot(path):
        subject = identity(row)
        expected = input_groups(row["exchanges"], snapshot_database or name, rerun)
        candidates = codes.get(subject, [])
        expected_code = row["code"]
        preferred = [expected_code] if expected_code in candidates else []
        ordered = preferred + [code for code in candidates if code != expected_code]
        matches = [
            code
            for code in ordered
            if code in stored and match_groups(expected, stored[code])
        ]
        if matches:
            del stored[matches[0]]
            counts["matching_activities"] += 1
            counts["matching_exchanges"] += len(row["exchanges"])
            continue
        counts["different_activities"] += 1
        different_datasets[subject[0]] += 1
        if len(differences) < 30:
            observed = next((stored[code] for code in ordered if code in stored), {})
            differences.append(
                {
                    "activity": subject,
                    "expected_only": [
                        (key, expected[key])
                        for key in sorted(expected.keys() - observed.keys(), key=str)
                    ][:12],
                    "observed_only": [
                        (key, observed[key])
                        for key in sorted(observed.keys() - expected.keys(), key=str)
                    ][:12],
                    "different_amounts": [
                        (key, expected[key], observed[key])
                        for key in sorted(expected.keys() & observed.keys(), key=str)
                        if not match_groups({key: expected[key]}, {key: observed[key]})
                    ][:12],
                }
            )

    return {
        "name": name,
        "expected_activities": len(rerun),
        "observed_activities": len(persisted),
        "missing_identities": list(missing.items()),
        "additional_identities": list(affected.items()),
        "counts": dict(counts),
        "different_activity_names": dict(sorted(different_datasets.items())),
        "unmatched_written_activities_with_exchanges": len(stored),
        "examples": differences,
        "absolute_tolerance": ABSOLUTE_TOLERANCE,
        "relative_tolerance": RELATIVE_TOLERANCE,
    }


def compare_before_export(before_path, export_path, biosphere_codes):
    """Reconcile unnormalized providers by identity and compare the writer payload."""
    identities = {identity(row): row["code"] for row in snapshot(before_path)}
    rows = {row["code"]: row for row in snapshot(before_path)}
    counts = Counter()
    examples = []
    for payload in snapshot(export_path):
        source = rows.pop(payload["code"], None)
        if source is None:
            counts["added_activities"] += 1
            continue
        old_edges = {}
        new_edges = {}
        for row, groups in ((source, old_edges), (payload, new_edges)):
            for edge in row["exchanges"]:
                kind = edge["type"]
                linked = edge.get("input")
                if kind == "biosphere":
                    # Export replaces the temporary biosphere name with the
                    # actual target. Compare the flow UUID at this boundary.
                    flow = (
                        edge.get("name"),
                        tuple(edge.get("categories", ())),
                        edge.get("unit"),
                    )
                    provider = linked[1] if linked else biosphere_codes.get(flow)
                    if provider is None and flow[1][-1:] == ("unspecified",):
                        provider = biosphere_codes.get((flow[0], flow[1][:-1], flow[2]))
                    if provider is None:
                        provider = flow
                else:
                    label = (
                        edge.get("name"),
                        edge.get("product", edge.get("reference product", "")),
                        edge.get("location"),
                        edge.get("unit"),
                    )
                    if row is payload and linked:
                        provider = linked[1]
                    else:
                        provider = identities.get(label, linked[1] if linked else label)
                key = (kind, provider, edge.get("unit"))
                groups.setdefault(key, []).append(edge["amount"])
        if identity(source) == identity(payload) and match_groups(old_edges, new_edges):
            counts["matching_activities"] += 1
        else:
            counts["different_activities"] += 1
            if len(examples) < 20:
                examples.append(
                    {
                        "activity": identity(payload),
                        "before_only": [
                            (key, old_edges[key])
                            for key in old_edges.keys() - new_edges.keys()
                        ][:10],
                        "payload_only": [
                            (key, new_edges[key])
                            for key in new_edges.keys() - old_edges.keys()
                        ][:10],
                        "changed": [
                            (key, old_edges[key], new_edges[key])
                            for key in old_edges.keys() & new_edges.keys()
                            if not match_groups(
                                {key: old_edges[key]}, {key: new_edges[key]}
                            )
                        ][:10],
                    }
                )
    counts["missing_activities"] = len(rows)
    return {"counts": dict(counts), "examples": examples}


def main():
    """Read snapshots from the same trusted environment that produced them."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project")
    parser.add_argument("database")
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--before-export", type=Path)
    parser.add_argument("--snapshot-database")
    args = parser.parse_args()
    bd.projects.set_current(args.project, update=False)
    if args.database not in bd.databases:
        raise ValueError(
            f"Database {args.database!r} does not exist in the selected project."
        )
    filename = Path(bd.projects.dir) / "lci" / "databases.db"
    with sqlite3.connect(filename.as_uri() + "?mode=ro", uri=True) as connection:
        report = compare(
            connection, args.database, args.snapshot, args.snapshot_database
        )
        if args.before_export is not None:
            biosphere_codes = {}
            biosphere_databases = connection.execute(
                "SELECT DISTINCT input_database FROM exchangedataset WHERE output_database = ? AND type = 'biosphere'",
                (args.database,),
            )
            for (database,) in biosphere_databases:
                for code, blob in connection.execute(
                    "SELECT code, data FROM activitydataset WHERE database = ?",
                    (database,),
                ):
                    flow = pickle.loads(blob)
                    key = (
                        flow.get("name"),
                        tuple(flow.get("categories", ())),
                        flow.get("unit"),
                    )
                    if key in biosphere_codes and biosphere_codes[key] != code:
                        biosphere_codes[key] = None
                    else:
                        biosphere_codes[key] = code
            report["preparation"] = compare_before_export(
                args.before_export, args.snapshot, biosphere_codes
            )
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
