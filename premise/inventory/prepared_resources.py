"""Reviewed inventory resources declared in source-family mapping data."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from pathlib import Path

from .clic_archive import activity_identity


def inventory_resource_paths(sectors, scenarios, family):
    """Select declared resources, honoring an explicit active-role requirement."""
    from ..core.filesystem_constants import VARIABLES_DIR
    from .activity_maps import get_mapping
    from .clic_requirements import applicable_roles, registry

    selected = set()
    scenarios = [
        scenario for scenario in scenarios if scenario.get("iam data") is not None
    ]
    sector_mappings = registry()["sector_mappings"]
    aliases = f"{family}_aliases"
    for sector in sectors:
        for filename in sector_mappings.get(sector, ()):
            path = VARIABLES_DIR / filename
            definitions = get_mapping(path, aliases)
            active_resources = {}
            for role, entry in definitions.items():
                resource = entry.get("inventory_resource")
                if not resource:
                    continue
                active_only = entry.get("inventory_requires_active_role", False)
                if not isinstance(active_only, bool):
                    raise ValueError("inventory_requires_active_role must be boolean.")
                if active_only:
                    active_resources[role] = resource
                else:
                    selected.add(resource)
            if active_resources:
                for scenario in scenarios:
                    roles = applicable_roles(
                        sector,
                        get_mapping(path, aliases, model=scenario.get("model")),
                        scenario,
                    )
                    selected.update(
                        active_resources[role]
                        for role in roles
                        if role in active_resources
                    )
    return selected


def inventory_resource_roots(resources):
    """Read CLIC dependencies before the ordinary archive preparation step."""
    from ..core.filesystem_constants import DATA_DIR

    roots = set()
    for resource in resources:
        definition = json.loads((DATA_DIR / resource).read_text())
        declared = definition.get("clic_roots", [])
        if not isinstance(declared, list) or any(
            not isinstance(slug, str) or not slug for slug in declared
        ):
            raise ValueError("Prepared inventory CLIC roots must be nonempty strings.")
        roots.update(declared)
    return roots


def _check_supplier_quantities(providers, checks):
    """Refuse a derived inventory when its declared supplier basis changed."""
    for check in checks:
        matches = providers.get(activity_identity(check["identity"]), ())
        if len(matches) != 1:
            raise ValueError(
                "Prepared inventory supplier check is absent or ambiguous."
            )
        for requirement in check["exchanges"]:
            selector = requirement["selector"]
            edges = [
                edge
                for edge in matches[0]["exchanges"]
                if all(
                    (
                        tuple(edge.get(key, ())) == tuple(value)
                        if key == "categories"
                        else edge.get(
                            key,
                            edge.get("product") if key == "reference product" else None,
                        )
                        == value
                    )
                    for key, value in selector.items()
                )
            ]
            if (
                len(edges) != 1
                or any(
                    isinstance(value, bool)
                    or not isinstance(value, (int, float))
                    or not math.isfinite(value)
                    for value in (edges[0]["amount"], requirement["amount"])
                )
                or not math.isclose(
                    edges[0]["amount"], requirement["amount"], rel_tol=1e-12, abs_tol=0
                )
            ):
                raise ValueError(
                    "Prepared inventory supplier quantity changed; repeat its review."
                )


def prepare_inventory_resource(database, path, *, target=None, biosphere_name=None):
    """Link a packaged, already-reviewed inventory declared by mapping data."""
    definition = json.loads(Path(path).read_text())
    if target is not None and definition["target"] != {
        axis: target[axis] for axis in ("technosphere", "biosphere")
    }:
        raise ValueError(
            "Prepared inventory resource has a different background context."
        )
    records = definition["activities"]
    existing = {}
    providers = defaultdict(list)
    for record in database:
        existing[record["code"]] = record
        providers[activity_identity(record)].append(record)
    _check_supplier_quantities(providers, definition.get("supplier_checks", ()))
    present = [record["code"] in existing for record in records]
    if any(present):
        if not all(present) or any(
            activity_identity(existing[r["code"]]) != activity_identity(r)
            for r in records
        ):
            raise ValueError("Incomplete or conflicting prepared inventory resource.")
        return []
    internal = {r["code"]: r for r in records}
    for record in records:
        for exchange in record["exchanges"]:
            if exchange["type"] in ("production", "technosphere"):
                exchange["product"] = exchange.pop(
                    "reference product",
                    (
                        record["reference product"]
                        if exchange["type"] == "production"
                        else exchange.get("product")
                    ),
                )
            if exchange.get("input"):
                exchange["input"] = tuple(exchange["input"])
            if "categories" in exchange:
                exchange["categories"] = tuple(exchange["categories"])
            if exchange["type"] == "biosphere" and biosphere_name is not None:
                exchange["input"] = (biosphere_name, exchange["input"][1])
            if exchange["type"] != "technosphere":
                continue
            reference = exchange.get("input")
            if reference and reference[1] in internal:
                supplier = internal[reference[1]]
            else:
                key = activity_identity(exchange)
                matches = providers.get(key, ())
                if len(matches) != 1:
                    raise ValueError(
                        f"Prepared inventory supplier is absent or ambiguous: {key!r}."
                    )
                supplier = matches[0]
            exchange["input"] = (supplier["database"], supplier["code"])
    database.extend(records)
    return records
