"""Match harmonized CLIC foregrounds to a premise source graph.

Portable CLIC codes identify foreground links. External suppliers are matched
against the actual user database, including units; source-project identifiers
from an uploaded inventory are never treated as destination links.
"""

from __future__ import annotations

import copy
import json
import math
from collections import defaultdict

from packaging.version import InvalidVersion, Version

from .clic_archive import ClicInventoryError, activity_identity


def _folded(identity):
    # Unit symbols and geographic codes are case-sensitive.
    return tuple(
        value.casefold() if index in (0, 1) and isinstance(value, str) else value
        for index, value in enumerate(identity)
    )


def _latest_version_key(activity):
    """Sort key for load-time deduplication: the latest published version wins."""
    provenance = activity.get("clic provenance", {})
    semantic = provenance.get("semantic_version")
    try:
        version = Version(str(semantic)) if semantic else Version("0")
    except InvalidVersion:
        version = Version("0")
    return (version, str(provenance.get("version_id") or ""))


def _adapt_consequential(records, version, diagnostics):
    from .inventory_imports import (
        check_for_datasets_compliance_with_consequential_database,
        get_consequential_blacklist,
    )

    def report_relink(activity, index, exchange, replacement):
        diagnostics.append(
            {
                "code": "clic.consequential_supplier_relinked",
                "activity_code": activity["code"],
                "exchange_index": index,
                "requested": list(activity_identity(exchange)),
                "matched": list(
                    activity_identity({**replacement, "unit": exchange["unit"]})
                ),
            }
        )

    published = [
        activity
        for activity in records
        if not activity.get("clic provenance", {}).get("replacement")
    ]
    blacklist = get_consequential_blacklist()
    adapted = check_for_datasets_compliance_with_consequential_database(
        published, blacklist, version, on_relink=report_relink
    )
    kept = {a["code"] for a in adapted}
    excluded = {
        activity["code"] for activity in published if activity["code"] not in kept
    }
    diagnostics.extend(
        {
            "code": "clic.consequential_activity_excluded",
            "activity_code": activity["code"],
            "slug": activity.get("clic provenance", {}).get("slug"),
        }
        for activity in published
        if activity["code"] in excluded
    )
    return [activity for activity in records if activity["code"] not in excluded]


def _normalize_compression_contract(activity, diagnostics):
    """Adapt the published conditional-delivery metadata without changing its LCI."""
    from ..transport.vehicle_hydrogen import COMPRESSION_KEY, COMPRESSION_COMMENT

    value = activity.get(COMPRESSION_KEY)
    if value is None:
        return
    specification = (
        json.loads(value) if isinstance(value, str) else copy.deepcopy(value)
    )
    if "electricity product" in specification and "hydrogen product" in specification:
        products = {
            edge.get("product")
            for edge in activity["exchanges"]
            if edge["type"] == "technosphere"
            and edge.get("unit") == "kilogram"
            and str(edge.get("product", "")).startswith("hydrogen,")
        }
        if specification[
            "hydrogen product"
        ] == "hydrogen, gaseous, low pressure" and products == {"hydrogen, gaseous"}:
            # ecoinvent 3.8 uses the undifferentiated gaseous-H2 reference.
            # Bind the migrated product while retaining the explicit delivery
            # pressure scenario, electricity intensity and purchase quantities.
            specification["hydrogen product"] = "hydrogen, gaseous"
            activity[COMPRESSION_KEY] = specification
            from ..transport.vehicle_hydrogen import prepare_hydrogen_compression

            prepare_hydrogen_compression(activity)
            diagnostics.append(
                {
                    "code": "clic.compression_product_migrated",
                    "activity_code": activity["code"],
                    "message": "Bound compression to the target's generic gaseous-hydrogen product; delivery-pressure assumptions and quantities are unchanged.",
                }
            )
        return
    if not specification.get(
        "delivery pressure is an explicit scenario not native-label evidence"
    ):
        raise ClicInventoryError(
            f"Unrecognized hydrogen compression metadata in {activity['name']!r}."
        )
    electricity = [
        edge
        for edge in activity["exchanges"]
        if edge["type"] == "technosphere"
        and edge.get("unit") == "kilowatt hour"
        and str(edge.get("comment", "")).startswith(
            "Explicit 30-bar delivery scenario, conditional on fuel not already dispensed."
        )
    ]
    hydrogen = [
        edge
        for edge in activity["exchanges"]
        if edge["type"] == "technosphere"
        and edge.get("unit") == "kilogram"
        and str(edge.get("product", "")).startswith("hydrogen,")
    ]
    products = [
        {edge["product"] for edge in edges} for edges in (electricity, hydrogen)
    ]
    if any(len(values) != 1 for values in products):
        raise ClicInventoryError(
            f"Ambiguous documented compression purchases in {activity['name']!r}."
        )
    expected = (
        sum(edge["amount"] for edge in hydrogen)
        * specification["electricity kWh per kg H2"]
    )
    if any(edge["amount"] < 0 for edge in electricity + hydrogen) or not math.isclose(
        sum(edge["amount"] for edge in electricity),
        expected,
        rel_tol=1e-8,
        abs_tol=1e-12,
    ):
        raise ClicInventoryError(
            f"Published hydrogen compression quantities do not balance in {activity['name']!r}."
        )
    specification.update(
        {
            "electricity product": next(iter(products[0])),
            "hydrogen product": next(iter(products[1])),
        }
    )
    activity[COMPRESSION_KEY] = specification
    for edge in electricity:
        edge["comment"] = f"{COMPRESSION_COMMENT}. {edge['comment']}"
    diagnostics.append(
        {
            "code": "clic.compression_metadata_normalized",
            "activity_code": activity["code"],
            "message": "Bound the published conditional compression contract to its unique purchases; quantities and pressure caveats preserved.",
        }
    )


def prepare_clic_for_premise(
    prepared,
    database,
    *,
    version,
    biosphere_name="biosphere3",
    keep_uncertainty=True,
    system_model="cutoff",
    biosphere_codes=None,
    classifications=None,
    background_aliases=(),
):
    """Return owned, fully linked foregrounds without changing the source graph."""
    if biosphere_codes is None:
        from .inventory_imports import get_biosphere_code

        biosphere_codes = get_biosphere_code(version)
    if classifications is None:
        from .inventory_imports import get_classifications

        classifications = get_classifications()
    from .inventory_imports import get_classification_entry

    records = copy.deepcopy(prepared.activities)
    diagnostics = []
    if system_model == "consequential":
        from .clic_replacements import apply_background_aliases

        records = _adapt_consequential(records, version, diagnostics)
        if background_aliases:
            diagnostics.extend(apply_background_aliases(records, background_aliases))

    original_identities = {
        activity["code"]: activity_identity(activity) for activity in records
    }
    exact, folded = defaultdict(list), defaultdict(list)
    for native in database:
        key = activity_identity(native)
        exact[key].append(native)
        folded[_folded(key)].append(native)

    # Load-time deduplication policy: plain names everywhere. A native dataset
    # wins an identity collision (the CLIC record is not loaded); among CLIC
    # records sharing an identity the latest published version wins. References
    # to skipped records are rewired to the winning dataset.
    redirect = {}
    kept = []
    for activity in records:
        key = original_identities[activity["code"]]
        if key in exact or _folded(key) in folded:
            redirect[activity["code"]] = ("native", key)
            diagnostics.append(
                {
                    "code": "clic.native_identity_wins",
                    "activity_code": activity["code"],
                    "identity": list(key),
                    "message": (
                        "A native dataset with the same identity takes precedence; "
                        "the CLIC record was not loaded."
                    ),
                }
            )
            continue
        kept.append(activity)

    by_identity = defaultdict(list)
    for activity in kept:
        by_identity[original_identities[activity["code"]]].append(activity)
    records = []
    for key, members in by_identity.items():
        winner = (
            members[0] if len(members) == 1 else max(members, key=_latest_version_key)
        )
        for loser in members:
            if loser is winner:
                continue
            redirect[loser["code"]] = ("clic", winner["code"])
            diagnostics.append(
                {
                    "code": "clic.duplicate_identity_latest_wins",
                    "activity_code": loser["code"],
                    "identity": list(key),
                    "winner_code": winner["code"],
                    "message": (
                        "Several CLIC records share this identity; the latest "
                        "published version was loaded and the others skipped."
                    ),
                }
            )
        records.append(winner)

    if system_model == "EN15804":
        from ..iam.system_models import adapt_en15804_scrap_exchanges

        count = adapt_en15804_scrap_exchanges(
            [
                record
                for record in records
                if not record.get("clic provenance", {}).get("replacement")
            ],
            database,
        )
        if count:
            diagnostics.append(
                {"code": "clic.en15804_native_scrap_adapted", "exchange_count": count}
            )

    helpers = defaultdict(list)
    for activity in records:
        if activity.get("clic provenance", {}).get("role") == "generated helper":
            helpers[activity_identity(activity)].append(activity)
    by_code = {a["code"]: a for a in records}
    if len(by_code) != len(records):
        raise ClicInventoryError("CLIC foreground activity codes are not unique.")
    database_name = "premise-CLIC"
    for activity in records:
        activity["database"] = database_name
    for activity in records:
        original = original_identities[activity["code"]]
        # CLIC preserves nullable optional fields. Premise interprets an absent
        # production volume through its existing fallback, rather than float(None).
        if activity.get("production volume") is None:
            activity.pop("production volume", None)
        entry = get_classification_entry(classifications, original[0], original[1])
        if entry:
            activity.setdefault(
                "classifications", [(k, v) for k, v in entry.items() if v]
            )
        for index, edge in enumerate(activity["exchanges"]):
            kind = edge["type"]
            if edge.get("production volume") is None:
                edge.pop("production volume", None)
            if kind == "production":
                provider = activity
            elif kind == "technosphere":
                reference = edge.get("input")
                if (
                    isinstance(reference, (list, tuple))
                    and len(reference) == 2
                    and reference[0] == "__clic__"
                ):
                    if reference[1] in by_code:
                        provider = by_code[reference[1]]
                    elif reference[1] in redirect:
                        target_kind, target = redirect[reference[1]]
                        if target_kind == "clic":
                            provider = by_code[target]
                        else:
                            candidates = exact.get(target) or folded.get(
                                _folded(target)
                            )
                            if len(candidates) != 1:
                                raise ClicInventoryError(
                                    f"Expected one native winner for {target!r}; "
                                    f"found {len(candidates)}."
                                )
                            provider = candidates[0]
                        diagnostics.append(
                            {
                                "code": "clic.reference_rewired_to_winner",
                                "activity_code": activity["code"],
                                "exchange_index": index,
                                "skipped_code": reference[1],
                                "winner_identity": list(activity_identity(provider)),
                            }
                        )
                    else:
                        raise ClicInventoryError(
                            f"Missing internal CLIC supplier {reference[1]!r}."
                        )
                else:
                    key = activity_identity(edge)
                    candidates = helpers.get(key) or exact.get(key, ())
                    if not candidates:
                        candidates = folded.get(_folded(key), ())
                        if len(candidates) == 1:
                            diagnostics.append(
                                {
                                    "code": "clic.source_spelling_matched",
                                    "activity_code": activity["code"],
                                    "exchange_index": index,
                                    "requested": list(key),
                                    "matched": list(activity_identity(candidates[0])),
                                }
                            )
                    if len(candidates) != 1:
                        raise ClicInventoryError(
                            f"Expected one source supplier for {key!r} in {activity['name']!r}; "
                            f"found {len(candidates)}. No exchange was dropped or replaced."
                        )
                    provider = candidates[0]
            elif kind == "biosphere":
                categories = edge.get("categories", ())
                if isinstance(categories, str):
                    categories = categories.split("::")
                categories = tuple(categories)
                if not categories:
                    raise ClicInventoryError(
                        f"Missing biosphere compartment in {activity['name']!r}."
                    )
                key = (
                    edge["name"],
                    categories[0],
                    categories[1] if len(categories) > 1 else "unspecified",
                    edge["unit"],
                )
                if key not in biosphere_codes:
                    raise ClicInventoryError(
                        f"Biosphere flow is absent from target {version}: {key!r}."
                    )
                edge["categories"] = categories
                edge["input"] = (biosphere_name, biosphere_codes[key])
                edge.pop("database", None)
                continue
            else:
                raise ClicInventoryError(
                    f"Unsupported CLIC exchange type {kind!r} in {activity['name']!r}."
                )
            edge.update(
                name=provider["name"],
                location=provider["location"],
                unit=provider["unit"],
                product=provider["reference product"],
            )
            if (
                provider.get("database") is not None
                and provider.get("code") is not None
            ):
                edge["input"] = (provider["database"], provider["code"])
            else:
                # Legacy source caches retain qualified identities rather than
                # source-project codes. The unique match above still certifies
                # the provider; export assigns its destination identifier.
                edge.pop("input", None)
            edge["reference product"] = provider["reference product"]
            edge.pop("categories", None)
            edge.pop("database", None)
        if not keep_uncertainty:
            for edge in activity["exchanges"]:
                edge["uncertainty type"] = 0
                edge["loc"] = edge["amount"]
                for name in ("scale", "shape", "minimum", "maximum", "negative"):
                    edge.pop(name, None)
        _normalize_compression_contract(activity, diagnostics)
    return records, diagnostics
