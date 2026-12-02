"""Explicit destination contexts for CLIC inventory preparation."""

from __future__ import annotations


def resolve_inventory_target(version, *, family="ecoinvent", system_model="cutoff"):
    """Resolve the supported technosphere and biosphere as separate axes.

    UVEK 2026 preparation uses the ecoinvent 3.10 biosphere. This context
    describes inventory conversion and linking, not sector-transformation
    compatibility. EN15804 retains its existing ecoinvent cut-off bridge.
    """
    from brightpath import BackgroundContext, BiosphereProfile, TechnosphereProfile

    from ..database.background import resolve_source_background

    background = resolve_source_background(
        version, family=family, system_model=system_model
    )
    if system_model not in {"cutoff", "consequential", "EN15804"}:
        raise ValueError(f"Unsupported inventory target system model {system_model!r}.")
    return BackgroundContext(
        TechnosphereProfile(
            background.family,
            background.version,
            "cutoff" if system_model == "EN15804" else background.system_model,
        ),
        BiosphereProfile(background.biosphere_family, background.biosphere_version),
    )
