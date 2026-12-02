"""Published slugs keep IAM roles stable across inventory-name revisions."""

from types import SimpleNamespace

import pytest
import xarray as xr

from premise.inventory.activity_maps import InventorySet
from premise.inventory import clic_requirements
from premise.inventory.clic_hybrid import plan_hybrid_inventories


def test_role_binding_rejects_unreviewed_reference_unit_change(monkeypatch):
    from premise.inventory.clic_archive import ClicInventoryError

    data = {
        "hybrid_sources": {
            "nodes": [
                {
                    "file": "source.xlsx",
                    "clic_slug": "dataset",
                    "identity": ["name", "product", "GLO", "kilogram"],
                }
            ],
            "roles": {"mapping.yaml": {"role": [0]}},
        }
    }
    monkeypatch.setattr(clic_requirements, "registry", lambda: data)
    activity = {"unit": "unit", "clic provenance": {"slug": "dataset"}}
    with pytest.raises(ClicInventoryError, match="reference unit changed"):
        clic_requirements.bind_activity_roles([activity], [("source.xlsx", "3.12")])
    activity["unit"] = "kilogram"
    clic_requirements.bind_activity_roles([activity], [("source.xlsx", "3.12")])
    assert activity["clic provenance"]["role_bindings"] == ["mapping.yaml:role"]


def test_zero_technologies_in_other_years_do_not_add_current_scenario_roots():
    iam = SimpleNamespace(
        electricity_mix=xr.DataArray(
            [[0, 1], [1, 0]],
            dims=("variables", "year"),
            coords={"variables": ["Coal", "Solar"], "year": [2030, 2050]},
        )
    )
    assert clic_requirements.applicable_roles(
        "electricity", {"Coal": {}, "Solar": {}}, {"iam data": iam, "year": 2050}
    ) == ("Coal",)


def test_coal_usc_ccs_resolves_its_published_clic_supplier():
    assert "electricity-production-at-hard-coal-fired-power-plant-oxy-pipeline-200km-storage-1000m" in (
        clic_requirements.role_slugs("electricity.yaml", "Coal USC CCS")
    )


@pytest.mark.parametrize("system_model", ["cutoff", "EN15804", "consequential"])
def test_electricity_roots_follow_market_windows_for_a_standalone_scenario(
    system_model,
):
    mix = xr.DataArray(
        [
            [
                [1, 1, 1, 1, 1],
                [0, 0, 0, 0.1, 0.1],
                [0.1, 0, 0, 0, 0],
                [0, 0, 0, 0, 0.1],
            ]
        ],
        dims=("region", "variables", "year"),
        coords={
            "region": ["USA"],
            "variables": [
                "Coal PC",
                "Storage, Hydrogen",
                "Biomass IGCC CCS",
                "Coal IGCC",
            ],
            "year": [2020, 2040, 2080, 2100, 2120],
        },
    )
    scenario = {
        "model": "remind",
        "year": 2040,
        "iam data": SimpleNamespace(electricity_mix=mix, system_model=system_model),
    }
    expected = (
        ("Coal PC",)
        if system_model == "consequential"
        else ("Coal PC", "Storage, Hydrogen")
    )
    assert (
        clic_requirements.applicable_roles(
            "electricity", dict.fromkeys(mix.variables.values), scenario
        )
        == expected
    )

    plan = plan_hybrid_inventories(
        ["electricity"],
        [scenario],
        [("lci-hydrogen-turbine.xlsx", "3.9")],
        version="3.11",
        system_model=system_model,
    )
    slug = (
        "electricity-production-from-hydrogen-fired-one-gigawatt-gas-turbine-"
        "for-grid-balancing"
    )
    assert (slug in plan.clic_roots) == (system_model != "consequential")


def test_heat_roots_include_boilers_needed_only_outside_the_scenario_year():
    historical_volume = xr.DataArray(
        [[[1.0, 0.5, 0.0, 0.0]]],
        dims=("variables", "region", "year"),
        coords={
            "variables": ["heat, buildings, from hydrogen boiler"],
            "region": ["CAZ"],
            "year": [2020, 2025, 2040, 2050],
        },
    )
    iam = SimpleNamespace(
        buildings_heat_end_use=historical_volume,
        production_volumes=historical_volume.assign_coords(
            variables=["heat, buildings, from LPG boiler"]
        ),
    )

    assert clic_requirements.required_roots(
        ["heat"],
        [{"model": "remind", "iam data": iam, "year": 2040}],
        source_files=[("lci-hydrogen-heating.xlsx", "3.9")],
    ) == (
        "heat-residential-by-combustion-of-hydrogen-using-boiler-distributed-by-"
        "pipeline-produced-by-electrolysis-pem-using-electricity-from-grid",
    )


def test_remind_retains_all_pv_adapters_for_infrastructure_scaling():
    mix = xr.DataArray(
        [[1.0]],
        dims=("variables", "region"),
        coords={"variables": ["Solar PV Centralized"], "region": ["NEU"]},
    )
    scenario = {
        "model": "remind",
        "year": 2025,
        "iam data": SimpleNamespace(electricity_mix=mix),
    }
    adapters = "lci-PV-2026-electricity.xlsx"
    plan = plan_hybrid_inventories(
        ["electricity"],
        [scenario],
        [(adapters, "3.12"), ("lci-PV-2026.xlsx", "3.12")],
        version="3.12",
        system_model="cutoff",
    )
    graph = clic_requirements.registry()["hybrid_sources"]
    retained = [graph["nodes"][index] for index in plan.selected_nodes]
    for segment in ("commercial", "residential", "production mix"):
        assert sum(
            node["file"] == adapters
            and node["identity"][0] == f"electricity production, photovoltaic, {segment}"
            for node in retained
        ) == 250


def test_target_source_profiles_exclude_replaced_legacy_public_roots(monkeypatch):
    data = {
        "schema_version": 1,
        "support": {},
        "sector_mappings": {"electricity": ["electricity.yaml"]},
        "mappings": {"electricity.yaml": {"Solar": ["legacy-solar", "current-solar"]}},
        "hybrid_sources": {
            "nodes": [
                {"file": "legacy.xlsx", "clic_slug": "legacy-solar"},
                {"file": "current.xlsx", "clic_slug": "current-solar"},
            ],
            "roles": {"electricity.yaml": {"Solar": [0, 1]}},
        },
    }
    monkeypatch.setattr(clic_requirements, "registry", lambda: data)
    import premise.inventory.activity_maps as maps

    monkeypatch.setattr(maps, "get_mapping", lambda *a, **k: {"Solar": {}})
    assert clic_requirements.required_roots(
        ["electricity"], source_files=[("current.xlsx", "3.12")]
    ) == ("current-solar",)


def test_required_older_upstream_does_not_reenter_primary_role_after_source_replacement():
    native = {
        "name": "solar",
        "reference product": "electricity",
        "location": "GLO",
        "unit": "kilowatt hour",
    }
    current = {
        **native,
        "name": "modern solar",
        "clic provenance": {
            "slug": "current",
            "role_bindings": ["electricity.yaml:Solar"],
        },
    }
    upstream = {**native, "clic provenance": {"slug": "old", "role_bindings": []}}
    result = InventorySet([native, current, upstream]).generate_sets_from_filters(
        {
            "Solar": {
                "fltr": "solar",
                "clic_slugs": ["current", "old"],
                "clic_role_key": "electricity.yaml:Solar",
            }
        }
    )
    assert result["Solar"] == [native, current]


def test_procedural_roles_follow_reviewed_aliases_through_namespacing():
    from premise.inventory.activity_maps import expand_inventory_name_mapping

    records = [
        {
            "name": "new capacity label [CLIC vanadium]",
            "clic provenance": {
                "slug": "vanadium",
                "name": "new capacity label",
                "legacy_identities": [
                    ["legacy vanadium capacity", "capacity", "GLO", "kilowatt hour"]
                ],
            },
        }
    ]
    result = expand_inventory_name_mapping(
        records, {"legacy vanadium capacity": "VRFB"}
    )
    assert result[records[0]["name"]] == "VRFB"


def test_role_uses_reviewed_slug_with_changed_name_and_preserves_native_filters():
    native = {
        "name": "original role",
        "reference product": "product",
        "location": "GLO",
        "unit": "kilogram",
    }
    published = {
        **native,
        "name": "new scientific dataset name",
        "clic provenance": {"slug": "reviewed"},
    }
    unrelated = {**native, "clic provenance": {"slug": "another-boundary"}}
    mapping = InventorySet([native, published, unrelated]).generate_sets_from_filters(
        {
            "role": {"fltr": "original role", "clic_slugs": ["reviewed"]},
        }
    )
    assert mapping["role"] == [native, published]


def test_iam_scope_selects_only_declared_technology_roots(monkeypatch):
    data = {
        "schema_version": 1,
        "support": {},
        "sector_mappings": {"electricity": ["electricity.yaml"]},
        "mappings": {"electricity.yaml": {"Solar": ["solar"], "Coal": ["coal"]}},
    }
    monkeypatch.setattr(clic_requirements, "registry", lambda: data)
    import premise.inventory.activity_maps as maps

    monkeypatch.setattr(maps, "get_mapping", lambda *a, **k: {"Solar": {}, "Coal": {}})
    iam = SimpleNamespace(
        electricity_mix=xr.DataArray(
            [1], dims="variables", coords={"variables": ["Solar"]}
        )
    )
    assert clic_requirements.required_roots(
        ["electricity"], [{"model": "image", "iam data": iam}]
    ) == ("solar",)


def test_multiple_scenarios_union_requirements_without_unrelated_sectors(monkeypatch):
    data = {
        "schema_version": 1,
        "support": {"fuels": ["pipe"]},
        "sector_mappings": {
            "electricity": ["electricity.yaml"],
            "fuels": ["fuels.yaml"],
        },
        "mappings": {
            "electricity.yaml": {"Solar": ["solar"], "Coal": ["coal"]},
            "fuels.yaml": {"Hydrogen": ["h2"]},
        },
    }
    monkeypatch.setattr(clic_requirements, "registry", lambda: data)
    import premise.inventory.activity_maps as maps

    monkeypatch.setattr(maps, "get_mapping", lambda *a, **k: {"Solar": {}, "Coal": {}})
    scenarios = [
        {
            "iam data": SimpleNamespace(
                electricity_mix=xr.DataArray(
                    [1], dims="variables", coords={"variables": [role]}
                )
            )
        }
        for role in ["Solar", "Coal"]
    ]
    assert clic_requirements.required_roots(["electricity"], scenarios) == (
        "coal",
        "solar",
    )
