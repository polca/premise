"""Shared configuration and filters for infrastructure utilization updates."""

from math import isclose

from ..core.filesystem_constants import DATA_DIR
from ..core.runtime_cache import load_yaml_cached
from .activity_maps import act_fltr


def utilization_config(model, sector):
    return load_yaml_cached(DATA_DIR / "infrastructure_utilization.yaml").get(model, {}).get(sector, {})


def equipment_exchanges(dataset, specification):
    """Filter unit-based inputs with the same filter syntax as activity maps."""
    filters = specification["fltr"]
    fields = filters if isinstance(filters, dict) else ("name",)
    exchanges = [
        exchange for exchange in dataset.get("exchanges", ())
        if exchange["type"] == "technosphere" and exchange["unit"] == "unit"
        and all(exchange.get(field) is not None for field in fields)
    ]
    return act_fltr(exchanges, filters, specification.get("mask"))


def paired_equipment_exchanges(dataset, specification, primary_amount):
    """Match optional equipment that shares the documented plant allocation."""
    if not specification:
        return []
    exchanges = equipment_exchanges(dataset, specification)
    if len(exchanges) == 1 and isclose(
        exchanges[0]["amount"],
        primary_amount * specification.get("amount_ratio", 1),
        rel_tol=specification.get("relative_tolerance", 1e-9),
    ):
        return exchanges
    return []
