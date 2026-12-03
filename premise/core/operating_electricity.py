"""Reviewed regional electricity links for local operating loads."""

from functools import lru_cache

from .filesystem_constants import VARIABLES_DIR
from .runtime_cache import load_yaml_cached
from .utils import strip_generated_uvek_suffix


def electricity_market_key(voltage):
    product = f"electricity, {voltage} voltage"
    return f"market group for {product}", product, "kilowatt hour"


def regional_grid_target(index, region, voltage):
    """Return the exact same-voltage market if it exists in the region."""
    name, product, unit = electricity_market_key(voltage)
    if any(
        supplier["location"] == region and supplier["unit"] == unit
        for supplier in index.get((name, product), ())
    ):
        return dict(name=name, product=product, unit=unit, location=region)
    return None


@lru_cache(maxsize=1)
def _operating_loads():
    rules = load_yaml_cached(VARIABLES_DIR / "uvek_operating_electricity.yaml")
    comments = rules["operating_comment"]
    consumers = set(rules["european_grid_consumers"]) | comments.keys()
    native_grids = {
        name: voltage
        for voltage, owners in rules["native_operating_grid_consumers"].items()
        for name in owners
    }
    global_grids = {
        name: voltage
        for voltage, names in rules["global_grid_consumers"].items()
        for name in names
    }
    return consumers, comments, native_grids, global_grids


def relink_uvek_operating_electricity(activity, index):
    """Move reviewed operating purchases and credits to the regional grid."""
    consumers, comments, native_grids, global_grids = _operating_loads()
    name = strip_generated_uvek_suffix(activity["name"])
    if name not in consumers and name not in native_grids and name not in global_grids:
        return 0

    region = activity["location"]
    relinked = 0
    for voltage in ("low", "medium", "high"):
        _, product, unit = electricity_market_key(voltage)
        helper = f"European {voltage}-voltage electricity, delivered, excluding Russian national grid"
        native = f"Electricity, {voltage} voltage, production ENTSO-E, at grid"
        for exchange in activity["exchanges"]:
            if exchange.get("type") != "technosphere" or exchange.get("unit") != unit:
                continue
            supplier = strip_generated_uvek_suffix(exchange["name"])
            identity = supplier, exchange.get("product"), exchange.get("location")
            reviewed_helper = name in consumers and identity == (helper, product, "RER")
            reviewed_native = native_grids.get(name) == voltage and identity == (
                native,
                native,
                "ENTSO-E",
            )
            reviewed_global = global_grids.get(name) == voltage and identity == (
                f"Electricity, {voltage} voltage, at grid",
                product,
                "GLO",
            )
            if not (reviewed_helper or reviewed_native or reviewed_global):
                continue
            # Conversion appends the mapping rationale after the source comment.
            comment = (exchange.get("comment") or "").partition("\n")[0]
            if name in comments and comment != comments[name]:
                continue
            if target := regional_grid_target(index, region, voltage):
                exchange.update(target)
                if "reference product" in exchange:
                    exchange["reference product"] = product
                exchange.pop("input", None)
                relinked += 1
    return relinked
