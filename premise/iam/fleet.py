"""Read vehicle stocks from mapped fleet quantities."""

from collections.abc import Iterable

import xarray as xr


def select_vehicle_stock(
    quantities: xr.DataArray | None, technologies: Iterable[str]
) -> xr.DataArray | None:
    """Select vehicle-count weights by Premise technology, not source IAM names.

    :param quantities: Mapped quantities and units by technology.
    :param technologies: Premise technologies in the fleet mix.
    :return: Vehicle counts, or None when the fleet uses service quantities.
    """
    if quantities is None:
        return None

    available = set(quantities.variables.values)
    roles = [role for role in technologies if role in available]
    units = quantities.attrs.get("unit", {})
    stock_roles = [role for role in roles if units.get(role) == "vehicle"]
    if not stock_roles:
        return None
    if len(stock_roles) != len(roles):
        raise ValueError(
            "Vehicle stocks and travel service cannot use the same fleet mix."
        )
    return quantities.sel(variables=stock_roles)
