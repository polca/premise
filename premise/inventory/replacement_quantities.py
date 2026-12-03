"""Prepare reviewed native proxies and quantity lookups for owned workbooks."""

import copy
import math
import warnings
from collections import defaultdict
from functools import cache
from pathlib import Path

from .clic_archive import ClicInventoryError, activity_identity, content_hash
from .inventory_imports import BaseInventoryImport
from ..core.runtime_cache import load_yaml_cached
from ..core.utils import rescale_exchange

REVIEW_PATH = (
    Path(__file__).resolve().parents[1]
    / "data/utils/import/native_replacement_quantities.yaml"
)
NATIVE_INPUT = "_premise_prepared_native_input"
NATIVE_BIOSPHERE = "_premise_prepared_native_biosphere"
TEMPLATE_PATH = REVIEW_PATH.with_name("native_process_templates.yaml")


def _selector(edge):
    result = {key: edge[key] for key in ("type", "name", "unit")}
    if edge["type"] == "technosphere":
        result.update(
            product=edge.get("product", edge.get("reference product")),
            location=edge.get("location"),
        )
    else:
        categories = edge.get("categories", ())
        result["categories"] = (
            categories.split("::") if isinstance(categories, str) else list(categories)
        )
    return result


def _reference_supply(record, edge, slot, slots, donor):
    """Use a complete native product once, without copying its inputs again."""
    reference = {
        "type": "technosphere",
        "name": donor["name"],
        "product": donor["reference product"],
        "location": donor["location"],
        "unit": donor["unit"],
    }
    output = [e for e in record["exchanges"] if e["type"] == "production"]
    if (
        slot["native"] != [reference]
        or not slot.get("limitation")
        or edge["type"] != "technosphere"
        or edge["unit"] != donor["unit"]
        or record["unit"] != donor["unit"]
        or edge.get("formula")
        or len(output) != 1
        or output[0]["amount"] != 1
        or output[0]["unit"] != record["unit"]
        or any(
            e["type"] != "production"
            and (e["amount"] != 0 or "replacement name" not in e)
            for e in record["exchanges"]
        )
        or any(
            other is not slot
            and (other["native"] or other.get("preserve_explicit_quantity"))
            for other in slots
        )
    ):
        raise ClicInventoryError(
            "A complete native product proxy requires matching unit references, "
            "only unknown source inputs, and no additional donor-component copies."
        )
    result = copy.deepcopy(edge)
    result.update(reference)
    result.update(
        amount=1,
        loc=1,
        **{"uncertainty type": 0, "reference product": donor["reference product"]},
    )
    for key in (
        "replacement name",
        "replacement product",
        "replacement location",
        "scale",
        "shape",
        "minimum",
        "maximum",
        "negative",
    ):
        result.pop(key, None)
    return result


def _prepare_process_templates(records, suppliers, background, target):
    """Apply explicit whole-process proxy decisions before background migration.

    These are known, allocated foreground inventories, not missing-quantity
    placeholders. Keep their reviews separate from the placeholder filler and
    retain the replaced source exchanges in the owned provenance.
    """
    review = load_yaml_cached(TEMPLATE_PATH)
    if review.get("schema_version") != 1:
        raise ClicInventoryError("Unsupported native process-template review schema.")
    notes = []
    for record in records:
        provenance = record["inventory provenance"]
        recipes = [
            r
            for r in review["recipes"]
            if r["source"] == background
            and r["target"] == target
            and r["file"] == provenance.get("file")
            and r["activity"] == list(activity_identity(record))
        ]
        if not recipes:
            continue
        if len(recipes) != 1:
            raise ClicInventoryError("Ambiguous native process-template decision.")
        recipe = recipes[0]
        if provenance.get("sha256") != recipe["workbook_sha256"]:
            raise ClicInventoryError(
                "Native process-template scaling needs review for the changed workbook."
            )
        digest = content_hash(recipe)
        applied = provenance.get("native process template")
        if applied:
            if applied["review_digest"] != digest:
                raise ClicInventoryError("Native process-template review changed.")
            continue
        donors = suppliers().get(tuple(recipe["donor"]), ())
        if len(donors) != 1:
            raise ClicInventoryError(
                "Missing or ambiguous native process-template donor."
            )
        donor = donors[0]
        production = [e for e in record["exchanges"] if e["type"] == "production"]
        donor_production = [e for e in donor["exchanges"] if e["type"] == "production"]
        factors = recipe["factors"]
        if (
            not recipe["limitations"]
            or donor.get("clic provenance")
            or donor.get("brightpath_conversion")
            or record["unit"] != donor["unit"]
            or len(production) != 1
            or len(donor_production) != 1
            or production[0]["amount"] != 1
            or donor_production[0]["amount"] != 1
            or production[0].get("unit", record["unit"]) != record["unit"]
            or donor_production[0].get("unit", donor["unit"]) != donor["unit"]
            or set(factors) != {"technosphere", "biosphere"}
            or any(not math.isfinite(v) or v <= 0 for v in factors.values())
            or any(e.get("formula") for e in record["exchanges"])
            or NATIVE_BIOSPHERE in record
        ):
            raise ClicInventoryError(
                "Invalid native process-template reference or scope."
            )
        retained = []
        for slot in recipe["retain_source_biosphere"]:
            matches = [e for e in record["exchanges"] if _selector(e) == slot["source"]]
            if len(matches) != 1 or matches[0]["amount"] != slot["amount"]:
                raise ClicInventoryError(
                    "Native process-template resource scope changed."
                )
            retained.append(copy.deepcopy(matches[0]))
        edges, held, excluded = [], [], []
        for raw in donor["exchanges"]:
            if raw["type"] == "production":
                continue
            if raw["type"] not in factors or raw.get("formula"):
                raise ClicInventoryError(
                    "Unsupported native process-template exchange."
                )
            edge = copy.deepcopy(raw)
            if edge.get("uncertainty type", 0) in (0, 1):
                # The source cleaner uses NaN for unused distribution fields.
                for field in ("scale", "shape", "minimum", "maximum"):
                    value = edge.get(field)
                    if isinstance(value, float) and math.isnan(value):
                        edge.pop(field)
            if _selector(raw) in recipe["exclude_donor_biosphere"]:
                excluded.append(edge)
                continue
            if raw["type"] == "biosphere" and any(
                _selector(raw) == _selector(e) for e in retained
            ):
                raise ClicInventoryError(
                    "Native process-template repeats a source resource."
                )
            edge.pop("output", None)
            rescale_exchange(edge, factors[edge["type"]], remove_uncertainty=False)
            if edge["type"] == "technosphere":
                edge[NATIVE_INPUT] = True
                edges.append(edge)
            else:
                held.append(edge)
        if sorted(map(content_hash, map(_selector, excluded))) != sorted(
            map(content_hash, recipe["exclude_donor_biosphere"])
        ):
            raise ClicInventoryError("Native process-template exclusion scope changed.")
        audit = {
            "decision": recipe["id"],
            "review_digest": digest,
            "source": copy.deepcopy(background),
            "target": copy.deepcopy(target),
            "donor": recipe["donor"],
            "factors": factors,
            "source_exchanges_replaced": copy.deepcopy(record["exchanges"]),
            "donor_exchanges_excluded": excluded,
            "source_resources_retained": retained,
            "limitations": recipe["limitations"],
        }
        record["exchanges"] = production + edges + retained
        record[NATIVE_BIOSPHERE] = held
        provenance["native process template"] = audit
        notes.append(
            {
                "code": "clic.retained_native_process_template",
                "severity": "warning",
                "activity": record["name"],
                **copy.deepcopy(audit),
            }
        )
        warnings.warn(
            f"Reviewed native process proxy for {activity_identity(record)!r}: "
            + " ".join(recipe["limitations"]),
            UserWarning,
            stacklevel=3,
        )
    return notes


def _prepare_reviewed_links(records, suppliers, background, target, reviews):
    """Repair explicitly reviewed legacy purchases before validating their source grid."""

    pending = []
    for review in reviews:
        if review["source"] != background or review["target"] != target:
            continue
        for record in records:
            provenance = record["inventory provenance"]
            if (
                provenance["file"] != review["file"]
                or list(activity_identity(record)) not in review["activities"]
            ):
                continue
            if provenance.get("sha256") != review["sha256"]:
                raise ClicInventoryError(
                    "Reviewed workbook supplier links require the pinned workbook."
                )
            for source, destination in review["negative_purchases"]:
                matches = [
                    edge
                    for edge in record["exchanges"]
                    if edge["type"] == "technosphere"
                    and activity_identity(edge) == tuple(source)
                ]
                candidates = suppliers().get(tuple(destination), ())
                if (
                    len(matches) != 1
                    or len(candidates) != 1
                    or source[3] != destination[3]
                ):
                    raise ClicInventoryError(
                        "Reviewed workbook supplier link is missing or ambiguous."
                    )
                edge, supplier = matches[0], candidates[0]
                production = [
                    e["amount"]
                    for e in supplier["exchanges"]
                    if e["type"] == "production"
                ]
                if (
                    not math.isfinite(edge["amount"])
                    or edge["amount"] >= 0
                    or edge.get("formula")
                    or edge.get("uncertainty type", 0) not in (None, 0, 1)
                    or production != [1]
                    or supplier.get("clic provenance")
                    or supplier.get("inventory provenance")
                    or supplier.get("brightpath_conversion")
                    or not (supplier.get("database") and supplier.get("code"))
                ):
                    raise ClicInventoryError(
                        "Reviewed workbook supplier sign or reference changed."
                    )
                pending.append((record, edge, supplier, review))

    notes = []
    for record, edge, supplier, review in pending:
        before = activity_identity(edge)
        name, product, location, unit = activity_identity(supplier)
        rescale_exchange(edge, -1)
        edge.update(name=name, product=product, location=location, unit=unit)
        edge["reference product"] = product
        edge["input"] = (supplier["database"], supplier["code"])
        edge[NATIVE_INPUT] = True
        notes.append(
            {
                "code": "clic.reviewed_workbook_supplier_rebound",
                "severity": "info",
                "activity": list(activity_identity(record)),
                "review": review["id"],
                "from": before,
                "to": activity_identity(edge),
                "factor": -1,
                "basis": review["basis"],
            }
        )
    return notes


def prepare_replacement_quantities(records, database, background, target):
    """Fill owned placeholders with explicitly reviewed native donor inputs.

    Reuse BaseInventoryImport's grouping and filling rules. Native purchases
    become boundary anchors during migration; native elementary flows are held
    separately until source-profile migration finishes. Never migrate an
    unknown source quantity as though it were a measured physical zero.
    Separately reviewed whole-process proxies replace known allocated records;
    they do not relax the unknown-quantity placeholder guards.
    """
    review = load_yaml_cached(REVIEW_PATH)
    if review.get("schema_version") != 1:
        raise ClicInventoryError("Unsupported native replacement review schema.")

    @cache
    def suppliers():
        index = defaultdict(list)
        for activity in database:
            index[activity_identity(activity)].append(activity)
        return index

    pending = []
    diagnostics = _prepare_process_templates(records, suppliers, background, target)
    diagnostics.extend(
        _prepare_reviewed_links(
            records, suppliers, background, target, review.get("supplier_links", ())
        )
    )
    for record in records:
        placeholders = [
            edge
            for edge in record["exchanges"]
            if "replacement name" in edge
            and edge["type"] in {"technosphere", "biosphere"}
        ]
        if not placeholders:
            continue
        provenance = record["inventory provenance"]
        recipes = [
            recipe
            for recipe in review["recipes"]
            if recipe["target"] == target
            and recipe["file"] == provenance["file"]
            and recipe["source_version"] == background["technosphere"]["version"]
            and background["technosphere"]["family"] == "ecoinvent"
            and background["technosphere"]["system_model"] == "cutoff"
            and background["biosphere"]
            == {"family": "ecoinvent", "version": recipe["source_version"]}
            and recipe["activity"] == list(activity_identity(record))
        ]
        if len(recipes) != 1:
            raise ClicInventoryError(
                f"Unfilled replacement quantities in {record['name']!r}: "
                "no unique reviewed native donor recipe. The zero-valued "
                "licensed placeholders cannot be imported as physical zeros. "
                f"Review file: {REVIEW_PATH}"
            )
        recipe = recipes[0]
        donors = suppliers().get(tuple(recipe["donor"]), ())
        if len(donors) != 1:
            raise ClicInventoryError(
                f"Missing or ambiguous native donor: {recipe['donor']!r}."
            )
        donor = donors[0]
        production = [e for e in donor["exchanges"] if e["type"] == "production"]
        if (
            len(production) != 1
            or production[0]["amount"] != 1
            or recipe["donor_reference_amount"] != 1
        ):
            raise ClicInventoryError(
                "Native replacement donor must supply one positive reference unit."
            )
        slots = recipe["slots"]
        if len(placeholders) != len(slots):
            raise ClicInventoryError("Reviewed replacement placeholder scope changed.")
        queries, omissions, preserved, references, seen = [], [], [], [], set()
        for edge in placeholders:
            matches = [
                i for i, slot in enumerate(slots) if slot["source"] == _selector(edge)
            ]
            parent = [
                edge.get("replacement " + key)
                for key in ("name", "product", "location")
            ]
            if (
                len(matches) != 1
                or matches[0] in seen
                or parent
                != slots[matches[0]].get(
                    "replacement_source", recipe["replacement_source"]
                )
                or edge.get("formula") != slots[matches[0]].get("source_formula")
            ):
                raise ClicInventoryError(
                    "Reviewed replacement placeholder identity or quantity changed. "
                    f"Dataset: {record['name']!r}; exchange: {_selector(edge)!r}; "
                    f"replacement source: {parent!r}."
                )
            seen.add(matches[0])
            slot = slots[matches[0]]
            if slot.get("preserve_explicit_quantity"):
                if (
                    edge["type"] != "technosphere"
                    or edge["amount"] <= 0
                    or not slot.get("limitation")
                ):
                    raise ClicInventoryError(
                        "Reviewed explicit replacement input must retain a positive source quantity and limitation."
                    )
                retained = copy.deepcopy(edge)
                for field in (
                    "replacement name",
                    "replacement product",
                    "replacement location",
                ):
                    retained.pop(field, None)
                preserved.append(retained)
                continue
            if edge["amount"] != 0 or edge.get("uncertainty type", 0) > 1:
                raise ClicInventoryError(
                    "Reviewed unknown replacement quantity changed or has unsupported uncertainty."
                )
            if slot.get("native_reference_supply"):
                references.append(_reference_supply(record, edge, slot, slots, donor))
                continue
            if not slot["native"]:
                if not slot.get("limitation"):
                    raise ClicInventoryError(
                        "A native absence requires an explicit omission limitation."
                    )
                omissions.append(copy.deepcopy(slot))
            for selector in slot["native"]:
                native = [e for e in donor["exchanges"] if _selector(e) == selector]
                if not native:
                    raise ClicInventoryError(
                        f"Native replacement input is missing: {selector!r}."
                    )
                query = copy.deepcopy(edge)
                query.update(selector)
                if query["type"] == "technosphere":
                    query["reference product"] = query["product"]
                else:
                    query["categories"] = tuple(query["categories"])
                    query.pop("database", None)
                (
                    query["replacement name"],
                    query["replacement product"],
                    query["replacement location"],
                ) = recipe["donor"][:3]
                if native[0].get("input"):
                    query["input"] = native[0]["input"]
                queries.append(query)
        filler = object.__new__(BaseInventoryImport)
        filler.database = [donor]
        filled = {"exchanges": queries}
        filler.fill_dataset_data_gaps(filled)
        filled["exchanges"].extend(references)
        if any("replacement name" in e for e in filled["exchanges"]):
            raise ClicInventoryError(
                "Native replacement lookup remained unresolved; no placeholder was accepted."
            )
        for edge in filled["exchanges"]:
            if edge["type"] != "technosphere":
                continue
            matches = suppliers().get(activity_identity(edge), ())
            if (
                len(matches) != 1
                or not matches[0].get("code")
                or not matches[0].get("database")
            ):
                raise ClicInventoryError(
                    f"Native replacement supplier is not uniquely linked: {_selector(edge)!r}."
                )
            edge["input"] = (matches[0]["database"], matches[0]["code"])
            edge[NATIVE_INPUT] = True
        pending.append(
            (
                record,
                placeholders,
                filled["exchanges"],
                preserved,
                {
                    "recipe": recipe["id"],
                    "review_sha256": content_hash(recipe),
                    "donor": recipe["donor"],
                    "limitations": recipe["limitations"],
                    "omissions": omissions,
                    "preserved explicit exchanges": copy.deepcopy(preserved),
                    "native reference supplies": copy.deepcopy(references),
                    "filled exchanges": [copy.deepcopy(e) for e in filled["exchanges"]],
                },
            )
        )
    # Apply only after the whole owned batch passes its identity and link checks.
    for record, placeholders, filled, preserved, audit in pending:
        removed = {id(e) for e in placeholders}
        record["exchanges"] = [e for e in record["exchanges"] if id(e) not in removed]
        record["exchanges"].extend(e for e in filled if e["type"] == "technosphere")
        record["exchanges"].extend(preserved)
        record[NATIVE_BIOSPHERE] = [e for e in filled if e["type"] == "biosphere"]
        record["inventory provenance"]["native replacement quantities"] = audit
        diagnostics.append(
            {
                "code": "clic.native_replacement_quantities_filled",
                "severity": "warning",
                "activity": list(activity_identity(record)),
                **copy.deepcopy(audit),
            }
        )
        warnings.warn(
            f"Filled replacement quantities in {record['name']!r} from native donor "
            f"{audit['donor']!r}; {len(audit['omissions'])} source slots are omitted "
            "as separate inputs. Screening differences and unknown score "
            "effects are recorded in inventory provenance.",
            UserWarning,
            stacklevel=2,
        )
    return diagnostics
