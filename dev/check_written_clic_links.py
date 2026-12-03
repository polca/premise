"""Audit recorded CLIC conversions and BrightPath helper use in a written database."""

import argparse
from collections import Counter, defaultdict
import gzip
from hashlib import sha256
import json
import math
from pathlib import Path
import sqlite3
import pickle

import bw2data as bd

REPLACEMENTS = {
    "migration.clic_reviewed_exchange",
    "migration.foreground_recipe",
    "migration.uvek_native_alternative",
}
TOLERANCE = 1e-12


def close(left, right):
    return math.isclose(left, right, rel_tol=TOLERANCE, abs_tol=TOLERANCE)


def digest(path):
    with path.open("rb") as stream:
        return sha256(stream.read()).hexdigest()


def load_cohorts(manifest, foreground_reviews):
    counts = Counter()
    flags = defaultdict(list)
    recipes_by_code = defaultdict(set)
    for cohort in (*manifest["cohorts"], *manifest["workbook_migration_cohorts"]):
        source = Path(cohort["audit_file"])
        counts["audit_files"] += 1
        if digest(source) != cohort["audit_sha256"]:
            flags["audit_digest_changes"].append(source.name)
        with gzip.open(source, "rt") as stream:
            report = json.load(stream)
        for stage in report["stages"]:
            seen = Counter()
            for change in stage["changes"]:
                rule = change["code"]
                if rule not in REPLACEMENTS:
                    continue
                counts[rule] += 1
                seen[change["path"]] += 1
                old, new = change["before"], change["after"]
                details = change["details"]
                if rule == "migration.clic_reviewed_exchange":
                    candidates = [
                        (review, link)
                        for review in foreground_reviews
                        for link in review["links"]
                        if link["consumer_id"] == details["consumer_id"]
                        and review["archived_identity"] == old
                        and details["amount"] == review["archived_amount"]
                        and new == link.get("supplier_identity")
                    ]
                    if len(candidates) != 1:
                        flags["foreground_correction_missing_exact_review"].append(
                            (details["consumer_id"], change["path"], old)
                        )
                    else:
                        ((review, _),) = candidates
                        expected_amount = review.get(
                            "corrected_amount", review["archived_amount"]
                        )
                        actual_amount = details.get(
                            "corrected_amount", details["amount"]
                        )
                        if close(expected_amount, actual_amount):
                            counts["exact_foreground_corrections_verified"] += 1
                        else:
                            flags["wrong_quantity"].append(
                                (rule, change["path"], details["consumer_id"])
                            )
                    continue
                factor = details.get("factor")
                if factor is None or "amount" not in old or "amount" not in new:
                    counts[f"{rule}:without_scalar_factor"] += 1
                elif not close(old["amount"] * factor, new["amount"]):
                    flags["wrong_quantity"].append(
                        (rule, change["path"], details.get("rule_id"))
                    )
                if rule == "migration.foreground_recipe":
                    provider = new.get("input", (None, None))[1]
                    recipes_by_code[provider].add(details["recipe_id"])
            flags["multiple_replacements_at_one_path"].extend(
                (source.name, stage["label"], path, number)
                for path, number in seen.items()
                if number > 1
            )
            for issue in stage["issues"]:
                if issue["code"] == "migration.uvek_supplier_quality_approved":
                    counts[
                        f"approved:{issue['details'].get('confidence', 'missing')}"
                    ] += 1
                elif issue["code"] == "migration.zero_burden_supplier":
                    counts["documented_zero_burden_calls"] += 1
    return counts, flags, recipes_by_code


def audit_database(connection, name, manifest, recipes, foreground_reviews):
    counts, flags, recipes_by_code = load_cohorts(manifest, foreground_reviews)
    helper_codes = set(manifest["generated_helpers"])
    nodes = {
        code: pickle.loads(data)
        for code, data in connection.execute(
            "SELECT code, data FROM activitydataset WHERE database = ?", (name,)
        )
    }
    counts["manifest_helpers"] = len(helper_codes)
    counts["manifest_clic_datasets"] = len(manifest["datasets"])
    counts["persisted_clic_originals"] = sum(
        row["activity_code"] in nodes for row in manifest["datasets"]
    )
    counts["helpers_present"] = len(helper_codes & nodes.keys())
    flags["helpers_absent"].extend(sorted(helper_codes - nodes.keys()))
    helper_requirements = defaultdict(set)
    helper_inputs = defaultdict(list)
    buyers = defaultdict(list)
    all_tech = defaultdict(set)
    for owner, provider, data in connection.execute(
        """SELECT output_code, input_code, data FROM exchangedataset
           WHERE output_database = ? AND type = 'technosphere'""",
        (name,),
    ):
        all_tech[owner].add(provider)
        if provider in helper_codes:
            buyers[provider].append(owner)
        if owner in helper_codes:
            edge = pickle.loads(data)
            helper_requirements[owner].add(provider)
            helper_inputs[owner].append(edge)
    counts["helper_calls"] = sum(map(len, buyers.values()))
    counts["helpers_bought"] = len(buyers)
    counts["present_helpers_without_persisted_buyers"] = len(
        (helper_codes & nodes.keys()) - buyers.keys()
    )
    for helper in sorted(helper_codes & nodes.keys()):
        node = nodes[helper]
        known_recipes = set(recipes_by_code.get(helper, ()))
        declared_recipe = node.get("brightpath_conversion", {}).get("recipe_id")
        if declared_recipe in recipes:
            if not known_recipes:
                counts["nested_helpers_matched_by_written_provenance"] += 1
            known_recipes.add(declared_recipe)
        if not known_recipes:
            known_recipes = {
                recipe_id
                for recipe_id, recipe in recipes.items()
                if node["name"].startswith(f'{recipe["name"]} [BrightPath')
                and all(
                    node[field] == recipe[field]
                    for field in ("reference product", "unit", "location")
                )
            }
            if len(known_recipes) == 1:
                counts["nested_helpers_matched_by_exact_reference"] += 1
            else:
                flags["helpers_without_audit_recipe_identifier"].append(
                    (helper, node["name"])
                )
                continue
        if len(known_recipes) != 1:
            flags["conflicting_recipe_ids"].append((helper, sorted(known_recipes)))
            continue
        (recipe_id,) = known_recipes
        recipe = recipes.get(recipe_id)
        if recipe is None:
            flags["recipe_id_missing_from_reference"].append((helper, recipe_id))
            continue
        counts[f"recipe:{recipe_id}"] += 1
        if (node["reference product"], node["unit"], node["location"]) != (
            recipe["reference product"],
            recipe["unit"],
            recipe["location"],
        ):
            flags["recipe_output_difference"].append((helper, recipe_id))
        old_total = sum(
            edge["amount"]
            for edge in recipe["inputs"]
            if edge.get("type", "technosphere") == "technosphere"
            and edge.get("unit", recipes.get(edge.get("recipe"), {}).get("unit"))
            == recipe["unit"]
        )
        new_total = sum(
            edge["amount"]
            for edge in helper_inputs[helper]
            if edge["unit"] == node["unit"]
        )
        if not close(old_total, new_total):
            flags["changed_same_unit_recipe_total"].append(
                (recipe_id, old_total, new_total)
            )
        for buyer in set(buyers[helper]):
            overlap = (all_tech[buyer] & helper_requirements[helper]) - {helper, buyer}
            if overlap:
                counts["buyer_and_helper_share_a_supplier"] += 1
                flags["buyer_and_helper_share_a_supplier"].append(
                    (
                        recipe_id,
                        nodes[buyer]["name"],
                        [
                            nodes.get(provider, {}).get("name", provider)
                            for provider in sorted(overlap)
                        ],
                    )
                )
    return {"database": name, "counts": dict(counts), "flags": dict(flags)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project")
    parser.add_argument("database")
    parser.add_argument("recipes", type=Path)
    parser.add_argument("foreground_reviews", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    recipes = json.loads(args.recipes.read_text())["recipes"]
    review_data = json.loads(args.foreground_reviews.read_text())
    foreground_reviews = [
        *review_data["background_supplier_corrections"],
        *review_data["inactive_background_supplier_reviews"],
    ]
    bd.projects.set_current(args.project, update=False)
    metadata = bd.databases[args.database]
    filename = Path(bd.projects.dir) / "lci" / "databases.db"
    with sqlite3.connect(filename.as_uri() + "?mode=ro", uri=True) as connection:
        report = audit_database(
            connection,
            args.database,
            metadata["inventory_manifest"],
            recipes,
            foreground_reviews,
        )
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
