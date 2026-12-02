from pathlib import Path
from types import SimpleNamespace

import pytest
import xarray as xr
from openpyxl import load_workbook
from premise.activity_maps import InventorySet
from premise.heat import (
    BUILDING_LEGACY_INPUTS,
    BUILDINGS_MARKET,
    INDUSTRIAL_MARKET,
    Heat,
    _update_heat,
)
from premise.inventory_imports import DefaultInventory
from premise.inventory.infrastructure import utilization_config


@pytest.mark.parametrize(
    "version", ["3.8", "3.9", "3.9.1", "3.10", "3.10.1", "3.11", "3.12"]
)
def test_solid_fuel_infrastructure_scales_across_supported_ecoinvent_versions(
    version, monkeypatch
):
    technology = "heat, secondary, from biomass residual"
    product = "heat, district or industrial"
    furnace_amount = 1 / (1_000 * 3.6 * 40_000)
    furnace = {
        "type": "technosphere",
        "unit": "unit",
        "amount": furnace_amount,
        "name": "market for furnace, wood chips, with silo, 1000kW",
        "product": "furnace, wood chips, with silo, 1000kW",
    }
    dataset = {
        "name": "heat production, solid fuel test",
        "location": "EUR",
        "unit": "megajoule",
        "reference product": product,
        "exchanges": [
            {
                "type": "production",
                "unit": "megajoule",
                "product": product,
                "amount": 1.0,
            },
            furnace,
        ],
    }
    variables = {
        "heat_chp": (0.1, "EJ/yr"),
        "electricity_biomass": (0.1, "EJ/yr"),
        "capacity_biomass": (1.0, "GW"),
        "Tech|Heat|Biomass|Lifetime": (30.0, "years"),
        "Cap|Heat|+|Biomass": (2.0, "GW"),
        "SE|Heat|Biomass|+|Heat": (0.01, "EJ/yr"),
        # Biochar is active, but its separate heat route must not block this one.
        "Cap|Biochar": (0.2, "Mt Biochar/yr"),
    }
    iam_data = xr.DataArray(
        [[[value] for value, _ in variables.values()]],
        dims=("region", "variables", "year"),
        coords={
            "region": ["EUR"],
            "variables": list(variables),
            "year": [2050],
        },
        attrs={"unit": {name: unit for name, (_, unit) in variables.items()}},
    )
    electricity_mapping = {
        "Biomass CHP": {
            "iam_aliases": {"remind": "electricity_biomass"},
            "capacity_aliases": {"remind": "capacity_biomass"},
            "lifetime_aliases": {"remind": "Tech|Electricity|Biomass|Lifetime"},
        },
        "Coal CHP": {
            "iam_aliases": {"remind": "electricity_coal"},
            "capacity_aliases": {"remind": "capacity_coal"},
            "lifetime_aliases": {"remind": "Tech|Electricity|Coal|Lifetime"},
        },
    }
    monkeypatch.setattr(
        "premise.energy.heat.load_electricity_variables",
        lambda: electricity_mapping,
    )

    heat = object.__new__(Heat)
    heat.model = "remind"
    heat.version = version
    heat.year = 2050
    heat.scenario = "SSP2-PkBudg1000"
    heat.regions = ["EUR"]
    heat.ecoinvent_to_iam_loc = {}
    heat.iam_data = SimpleNamespace(data=iam_data)
    heat.database = [dataset]
    heat.heat_metadata = {
        "heat, secondary, from biomass CHP": {
            "iam_aliases": {"remind": "heat_chp"}
        },
        "heat, secondary, from coal CHP": {
            "iam_aliases": {"remind": "heat_coal_chp"}
        },
    }
    heat.heat_techs = {technology: [dataset]}

    heat.update_solid_fuel_infrastructure()

    audit = dataset["log parameters"]["solid fuel heat infrastructure"]
    assert "skipped" not in audit
    expected_load_factor = 0.01 / 0.031536
    assert audit["load factor"] == pytest.approx(expected_load_factor)
    assert furnace["amount"] == pytest.approx(
        furnace_amount * 40_000 / (8760 * expected_load_factor * 30)
    )


@pytest.mark.parametrize("year", [2020, 2025])
def test_negligible_purchased_heat_without_supply_is_excluded_and_recorded(year):
    technology = "heat, buildings, from district heating"
    heat = object.__new__(Heat)
    heat.year = year
    heat.regions = ["BRA", "EAF", "WEU", "World"]
    heat.iam_to_ecoinvent_loc = {"BRA": ["BR"], "EAF": ["KE"], "WEU": ["CH"]}
    heat.heat_metadata = {technology: {"supplier_type": "secondary_market"}}
    heat.diagnostics = {}
    values = xr.DataArray(
        [
            [[3.295e-14, 3.295e-14], [2.639e-7, 2.639e-7], [1e-12, 1e-12]],
            [[0.2609, 0.2609], [0.4923, 0.4923], [0.5, 0.5]],
        ],
        dims=("variables", "region", "year"),
        coords={
            "variables": [technology, "other heat"],
            "region": ["BRA", "EAF", "WEU"],
            "year": [2020, 2030],
        },
    )
    original = values.copy(deep=True)
    mapping = {technology: [{"location": "WEU"}, {"location": "World"}]}
    result = heat._exclude_negligible_unserved_heat(
        values, "buildings_end_use", mapping
    )

    assert result.sel(variables=technology, region="BRA", year=year).item() == 0
    assert result.sel(variables=technology, region="EAF", year=year).item() == 0
    assert result.sel(variables=technology, region="WEU", year=year).item() == 1e-12
    assert values.identical(original)
    assert result.year.values.tolist() == [year]
    records = heat.diagnostics["buildings_end_use"][
        "negligible unserved purchased heat"
    ]
    assert {row["region"] for row in records} == {"BRA", "EAF"}
    assert all(row["market volume"] <= row["tolerance"] for row in records)


@pytest.mark.parametrize("supplier_location", [None, "BRA", "BR", "RoW"])
def test_material_purchased_heat_requires_a_supported_supplier(supplier_location):
    technology = "heat, industrial, from district heating"
    heat = object.__new__(Heat)
    heat.year, heat.regions = 2020, ["BRA"]
    heat.iam_to_ecoinvent_loc = {"BRA": ["BR"]}
    heat.heat_metadata = {technology: {"supplier_type": "secondary_market"}}
    heat.diagnostics = {}
    values = xr.DataArray(
        [[[0.1]]],
        dims=("variables", "region", "year"),
        coords={"variables": [technology], "region": ["BRA"], "year": [2020]},
    )
    mapping = {technology: [{"location": supplier_location or "World"}]}
    if supplier_location is None:
        with pytest.raises(ValueError, match="exceeds closure tolerance"):
            heat._exclude_negligible_unserved_heat(
                values, "industrial_end_use", mapping
            )
    else:
        assert (
            heat._exclude_negligible_unserved_heat(
                values, "industrial_end_use", mapping
            )
            is values
        )
    assert heat.diagnostics == {}


def make_electric_supplier(amount, name="heat production, test"):
    return {
        "name": name,
        "reference product": "heat, district or industrial",
        "location": "CH",
        "unit": "megajoule",
        "exchanges": [
            {
                "name": "market for electricity, medium voltage",
                "product": "electricity, medium voltage",
                "location": "CH",
                "unit": "kilowatt hour",
                "amount": amount,
                "type": "technosphere",
            }
        ],
    }


def test_inventory_derived_electric_boiler_factor():
    heat = object.__new__(Heat)
    supplier = make_electric_supplier(0.28058361391694725)
    assert heat._supplier_conversion_factor(
        supplier, "electric_boiler"
    ) == pytest.approx(0.99)


def test_inventory_derived_heat_pump_factor():
    heat = object.__new__(Heat)
    supplier = make_electric_supplier(0.0805556)
    assert heat._supplier_conversion_factor(supplier, "heat_pump") == pytest.approx(
        3.4482746, rel=1e-6
    )


@pytest.mark.parametrize("precipitator_ratio", [None, 1, 2])
def test_biomass_furnace_scales_precipitator_with_matching_plant_allocation(precipitator_ratio):
    heat = object.__new__(Heat)
    reference = utilization_config("remind", "solid_heat")["references"]["biomass_furnace"]
    product = "heat, district or industrial"
    original = 1 / (1_000 * 3.6 * 40_000)
    furnace = {
        "type": "technosphere", "unit": "unit", "amount": original,
        "name": "market for furnace, wood chips, with silo, 1000kW",
        "product": "furnace, wood chips, with silo, 1000kW",
    }
    exchanges = [
        {"type": "production", "unit": "megajoule", "product": product, "amount": 1.0},
        furnace,
    ]
    if precipitator_ratio is not None:
        precipitator = {
            "type": "technosphere", "unit": "unit", "amount": original * precipitator_ratio,
            "name": "market for dust collector, electrostatic precipitator, for industrial use",
        }
        exchanges.append(precipitator)

    dataset = {"reference product": product, "unit": "megajoule", "exchanges": exchanges}
    records = heat._scale_solid_heat_equipment(dataset, reference, 140_160)

    assert furnace["amount"] == pytest.approx(1 / (1_000 * 3.6 * 140_160), abs=0)
    assert len(records) == (2 if precipitator_ratio == 1 else 1)
    if precipitator_ratio is not None:
        expected = furnace["amount"] if precipitator_ratio == 1 else 2 * original
        assert precipitator["amount"] == pytest.approx(expected, abs=0)


def _iam_array(variable, value, unit):
    return xr.DataArray(
        [[[value]]],
        dims=("variables", "region", "year"),
        coords={"variables": [variable], "region": ["EUR"], "year": [2050]},
        attrs={"unit": {variable: unit}},
    )


@pytest.mark.parametrize("has_chp", [True, False], ids=["with-chp", "no-chp"])
def test_remind_natural_gas_heat_infrastructure_uses_route_specific_capacity(has_chp):
    direct_technology = "heat, secondary, from natural gas residual"
    chp_technology = "heat, secondary, from natural gas CHP"

    def make_dataset(code, technology, infrastructure_name, provider_code):
        return {
            "code": code,
            "name": f"heat production, {technology}",
            "reference product": "heat, district or industrial, natural gas",
            "location": "CH",
            "unit": "megajoule",
            "regionalized": True,
            "exchanges": [
                {
                    "type": "production",
                    "amount": 1.0,
                    "unit": "megajoule",
                    "product": "heat, district or industrial, natural gas",
                },
                {
                    "type": "technosphere",
                    "amount": 1e-9,
                    "unit": "unit",
                    "name": infrastructure_name,
                    "input": ("ecoinvent-3.12-cutoff", provider_code),
                },
            ],
        }

    direct = make_dataset(
        "direct-dataset",
        direct_technology,
        "industrial furnace, natural gas",
        "gas-furnace",
    )
    chp = make_dataset(
        "chp-dataset", chp_technology, "gas power plant, 100MW electrical", "gas-chp"
    )
    furnace_provider = {
        "code": "gas-furnace",
        "name": "industrial furnace production, natural gas",
        "reference product": "industrial furnace, natural gas",
        "location": "RER",
        "unit": "unit",
        "comment": "About 100 kW gas input. Data identical to oil industrial furnace 1 MW.",
        "exchanges": [
            {
                "type": "technosphere",
                "amount": 1.0,
                "unit": "unit",
                "name": "industrial furnace, 1MW, oil",
                "input": ("ecoinvent-3.12-cutoff", "oil-furnace"),
            }
        ],
    }
    oil_furnace_provider = {
        "code": "oil-furnace",
        "name": "industrial furnace production, 1MW, oil",
        "reference product": "industrial furnace, 1MW, oil",
        "location": "CH",
        "unit": "unit",
        "comment": "Capacity 1 MW, lifetime of 20 years. The operation time is 5'000 hours per year.",
        "exchanges": [],
    }
    chp_provider = {
        "code": "gas-chp",
        "name": "gas power plant construction, 100MW electrical",
        "reference product": "gas power plant, 100MW electrical",
        "location": "RER",
        "unit": "unit",
        "comment": "Life time for operation assumed 180'000 h.",
        "exchanges": [],
    }

    heat = object.__new__(Heat)
    heat.model = "remind"
    heat.year = 2050
    heat.iam_data = SimpleNamespace(
        regions=["EUR"],
        data=xr.DataArray(
            [[[0.3 if has_chp else 0.1]], [[0.2 if has_chp else 0.0]]],
            dims=("variables", "region", "year"),
            coords={
                "variables": ["SE|Heat|+|Gas", "SE|Heat|Gas|Combined Heat and Power"],
                "region": ["EUR"],
                "year": [2050],
            },
            attrs={
                "unit": {
                    "SE|Heat|+|Gas": "EJ/yr",
                    "SE|Heat|Gas|Combined Heat and Power": "EJ/yr",
                }
            },
        ),
        heat_capacity=_iam_array(direct_technology, 25 if has_chp else 5, "GW"),
        heat_technology_lifetimes=_iam_array(direct_technology, 35, "years"),
        electricity_generation=_iam_array("Gas CHP", 0.1 if has_chp else 0.0, "EJ/yr"),
        electricity_capacity=_iam_array("Gas CHP", 10 if has_chp else 0.0, "GW"),
        electricity_technology_lifetimes=(
            _iam_array("Gas CHP", 35, "years") if has_chp else None
        ),
    )
    heat.heat_metadata = {
        direct_technology: {
            "capacity_aliases": {"remind": "Cap|Heat|+|Gas"},
            "lifetime_aliases": {"remind": "Tech|Heat|Gas|Lifetime"},
            "terms": [
                {"variable": "SE|Heat|+|Gas", "coefficient": 1},
                {"variable": "SE|Heat|Gas|Combined Heat and Power", "coefficient": -1},
            ],
        },
        chp_technology: {"iam_aliases": {"remind": "SE|Heat|Gas|Combined Heat and Power"}},
    }
    heat.heat_techs = {direct_technology: [direct], chp_technology: [chp]}
    heat.database = [direct, chp, furnace_provider, oil_furnace_provider, chp_provider]
    heat.ecoinvent_to_iam_loc = {"CH": "EUR"}
    heat.write_log = lambda **kwargs: None

    heat.update_natural_gas_infrastructure()

    direct_lf = 0.1 / (5 * 0.031536)
    assert direct["log parameters"][
        "calculated natural gas heat load factor"
    ] == pytest.approx(direct_lf)
    assert direct["log parameters"]["REMIND natural gas heat IAM region"] == "EUR"
    assert direct["exchanges"][1]["amount"] == pytest.approx(
        1e-9 * 100_000 / (8760 * direct_lf * 35)
    )
    assert direct["log parameters"]["natural gas heat infrastructure exchanges"][0][
        "capacity_basis"
    ].startswith("embedded infrastructure:")
    assert direct["log parameters"]["natural gas heat infrastructure exchanges"][0][
        "reference_lifetime_operation_hours"
    ] == pytest.approx(100_000)
    if not has_chp:
        assert chp["exchanges"][1]["amount"] == 1e-9
        assert "calculated natural gas heat load factor" not in chp.get("log parameters", {})
        return

    chp_lf = 0.2 / (20 * 0.031536)
    assert chp["log parameters"][
        "calculated natural gas heat load factor"
    ] == pytest.approx(chp_lf)
    assert chp["exchanges"][1]["amount"] == pytest.approx(
        1e-9 * 180_000 / (8760 * chp_lf * 35)
    )
    assert chp["log parameters"]["natural gas heat infrastructure exchanges"][0][
        "reference_lifetime_operation_hours"
    ] == pytest.approx(180_000)


def test_electric_heat_factor_rejects_missing_positive_input():
    heat = object.__new__(Heat)
    with pytest.raises(ValueError, match="No positive electricity input"):
        heat._supplier_conversion_factor(make_electric_supplier(0), "electric_boiler")


def test_combustion_factor_recognizes_supplier_activity_name():
    heat = object.__new__(Heat)
    heat.database = [
        {
            "exchanges": [
                {
                    "name": "biomethane, gaseous, 5 bar, from sewage sludge fermentation, at fuelling station",
                    "product": "biomethane, high pressure",
                    "unit": "kilogram",
                    "amount": 0.02,
                    "type": "technosphere",
                }
            ]
        }
    ]
    heat.fuels_specs = {"methane, from biomass": {"lhv": {"value": 47.5}}}
    heat.fuel_map_reverse = heat._build_fuel_map_reverse(
        {
            "methane, from biomass": [
                {
                    "name": "biomethane production, high pressure, vehicle grade",
                    "reference product": "biomethane, high pressure",
                }
            ]
        }
    )
    supplier = {
        "name": "heat production, biomethane boiler",
        "reference product": "heat",
        "location": "CH",
        "unit": "megajoule",
        "exchanges": [
            {
                "name": "biomethane, gaseous, 5 bar, from sewage sludge fermentation, at fuelling station",
                "product": "biomethane, high pressure",
                "location": "CH",
                "unit": "kilogram",
                "amount": 0.02,
                "type": "technosphere",
            },
            {
                "name": "market for electricity, low voltage",
                "product": "electricity, low voltage",
                "location": "CH",
                "unit": "kilowatt hour",
                "amount": 0.001,
                "type": "technosphere",
            },
        ],
    }

    assert heat._supplier_conversion_factor(supplier, "combustion") == pytest.approx(
        1 / (0.02 * 47.5)
    )


def test_combustion_factor_recognizes_cleft_timber_as_wood_fuel():
    heat = object.__new__(Heat)
    heat.database = [
        {
            "exchanges": [
                {
                    "name": "market for cleft timber, green, measured as dry mass",
                    "product": "cleft timber, green, measured as dry mass",
                    "unit": "kilogram",
                    "amount": 0.1,
                    "type": "technosphere",
                }
            ]
        }
    ]
    heat.fuels_specs = {"wood chips": {"lhv": {"value": 16.2}}}
    heat.fuel_map_reverse = heat._build_fuel_map_reverse({})
    supplier = {
        "name": "heat production, mixed logs, at wood heater 6kW",
        "reference product": "heat",
        "location": "CH",
        "unit": "megajoule",
        "exchanges": heat.database[0]["exchanges"],
    }

    assert heat._supplier_conversion_factor(supplier, "combustion") == pytest.approx(
        1 / 1.62
    )


def test_combustion_factor_recognizes_fossil_methanol_energy_content():
    heat = object.__new__(Heat)
    exchange = {
        "name": "methanol production, from coal gasification",
        "product": "methanol",
        "unit": "kilogram",
        "amount": 0.05,
        "type": "technosphere",
    }
    heat.database = [{"exchanges": [exchange]}]
    heat.fuels_specs = {"methanol, from wood": {"lhv": {"value": 19.9}}}
    heat.fuel_map_reverse = heat._build_fuel_map_reverse({})
    supplier = {
        "name": "heat production, methanol boiler",
        "reference product": "heat",
        "location": "CH",
        "unit": "megajoule",
        "exchanges": [exchange],
    }

    assert heat._supplier_conversion_factor(supplier, "combustion") == pytest.approx(
        1 / (0.05 * 19.9)
    )


def test_delivered_heat_uses_supplier_weighted_regional_factor(monkeypatch):
    heat = object.__new__(Heat)
    heat.regions = ["WEU"]
    heat.year = 2030
    heat.diagnostics = {}
    heat.heat_metadata = {
        "technology": {
            "energy_basis": "final_energy",
            "conversion": "combustion",
        }
    }
    suppliers = [
        {"name": "one", "location": "A", "share": 0.25},
        {"name": "two", "location": "B", "share": 0.75},
    ]
    monkeypatch.setattr(
        heat, "_select_suppliers", lambda technology, region: (suppliers, "contained")
    )
    monkeypatch.setattr(
        heat,
        "_supplier_conversion_factor",
        lambda supplier, conversion: {"one": 0.5, "two": 1.0}[supplier["name"]],
    )
    raw = xr.DataArray(
        [[[2.0, 4.0]]],
        dims=("variables", "region", "year"),
        coords={"variables": ["technology"], "region": ["WEU"], "year": [2020, 2030]},
        attrs={"residual": {"technology": False}},
    )

    delivered = heat.convert_to_delivered_heat(raw, "industrial_end_use")
    assert delivered.values.tolist() == [[[1.75, 3.5]]]
    assert heat.diagnostics["industrial_end_use"]["conversion factors"][0][
        "factor"
    ] == pytest.approx(0.875)


def test_supplier_weighting_preserves_inventory_exchanges():
    heat = object.__new__(Heat)
    heat.iam_to_ecoinvent_loc = {"WEU": ["CH", "FR"]}
    heat.heat_techs = {
        "technology": [
            {
                "name": "supplier",
                "reference product": "heat",
                "location": "CH",
                "unit": "megajoule",
                "production volume": 1,
                "exchanges": [{"name": "fuel one"}],
            },
            {
                "name": "supplier",
                "reference product": "heat",
                "location": "FR",
                "unit": "megajoule",
                "production volume": 3,
                "exchanges": [{"name": "fuel two"}],
            },
        ]
    }

    suppliers, fallback = heat._select_suppliers("technology", "WEU")

    assert fallback == "contained ecoinvent location"
    assert [supplier["share"] for supplier in suppliers] == [0.25, 0.75]
    assert [supplier["exchanges"][0]["name"] for supplier in suppliers] == [
        "fuel one",
        "fuel two",
    ]


def test_model_without_any_heat_layer_is_left_unchanged():
    database = [{"name": "untouched"}]
    iam_data = SimpleNamespace(
        buildings_heat_end_use=None,
        industrial_heat_end_use=None,
        secondary_heat_supply=None,
        heat_diagnostics={"buildings_end_use": {"available": False}},
    )
    scenario = {
        "database": database,
        "iam data": iam_data,
        "model": "gcam",
        "pathway": "legacy",
        "year": 2050,
    }
    result = _update_heat(scenario, "3.10", "cutoff")
    assert result["database"] is database
    assert result["database"] == [{"name": "untouched"}]


def test_relink_excludes_new_dataset_codes(monkeypatch):
    legacy_exchange = {
        "name": "old heat",
        "product": "old product",
        "location": "CH",
        "unit": "megajoule",
        "amount": 1,
        "type": "technosphere",
        "input": ("db", "old"),
    }
    external = {
        "name": "consumer",
        "reference product": "service",
        "location": "CH",
        "unit": "unit",
        "code": "external",
        "exchanges": [dict(legacy_exchange)],
    }
    generated = {
        **external,
        "name": "generated consumer",
        "code": "generated",
        "exchanges": [dict(legacy_exchange)],
    }
    heat = object.__new__(Heat)
    heat.database = [external, generated]
    heat.created_dataset_codes = {"generated"}
    heat.regions = ["WEU"]
    heat.ecoinvent_to_iam_loc = {"CH": "WEU"}
    monkeypatch.setattr(heat, "is_in_index", lambda candidate, location: True)

    heat.relink_heat_markets(
        [{"name": "old heat", "reference product": "old product"}],
        {"name": "new heat", "reference product": "new product"},
    )

    rewritten = external["exchanges"][0]
    assert rewritten["name"] == "new heat"
    assert rewritten["product"] == "new product"
    assert rewritten["location"] == "WEU"
    assert "input" not in rewritten
    assert generated["exchanges"][0] == legacy_exchange


def test_relink_sums_legacy_inputs_that_collapse_to_one_heat_market(monkeypatch):
    consumer = {
        "name": "consumer",
        "reference product": "service",
        "location": "CH",
        "unit": "unit",
        "code": "consumer",
        "exchanges": [
            {
                "name": "legacy natural gas heat",
                "product": "natural gas heat",
                "location": "CH",
                "unit": "megajoule",
                "amount": 2.0,
                "type": "technosphere",
            },
            {
                "name": "legacy other heat",
                "product": "other heat",
                "location": "CH",
                "unit": "megajoule",
                "amount": 3.0,
                "type": "technosphere",
            },
        ],
    }
    heat = object.__new__(Heat)
    heat.database = [consumer]
    heat.created_dataset_codes = set()
    heat.regions = ["WEU"]
    heat.ecoinvent_to_iam_loc = {"CH": "WEU"}
    monkeypatch.setattr(heat, "is_in_index", lambda candidate, location: True)

    heat.relink_heat_markets(
        [
            {
                "name": "legacy natural gas heat",
                "reference product": "natural gas heat",
            },
            {"name": "legacy other heat", "reference product": "other heat"},
        ],
        INDUSTRIAL_MARKET,
    )

    assert len(consumer["exchanges"]) == 1
    assert consumer["exchanges"][0]["name"] == INDUSTRIAL_MARKET["name"]
    assert consumer["exchanges"][0]["amount"] == 5.0


@pytest.mark.parametrize(
    "legacy_name,legacy_product",
    [
        (
            "market group for heat, central or small-scale, biomethane",
            "heat, central or small-scale, biomethane",
        ),
        (
            "market group for heat, central or small-scale, natural gas",
            "heat, central or small-scale, natural gas",
        ),
        (
            "market group for heat, central or small-scale, other than natural gas",
            "heat, central or small-scale, other than natural gas",
        ),
    ],
)
def test_building_legacy_market_groups_are_relinked(
    monkeypatch, legacy_name, legacy_product
):
    exchange = {
        "name": legacy_name,
        "product": legacy_product,
        "location": "RER",
        "unit": "megajoule",
        "amount": 0.5,
        "type": "technosphere",
        "input": ("db", "legacy"),
    }
    consumer = {
        "name": "building heat consumer",
        "reference product": "service",
        "location": "CH",
        "unit": "unit",
        "code": "consumer",
        "exchanges": [exchange],
    }
    heat = object.__new__(Heat)
    heat.database = [consumer]
    heat.created_dataset_codes = set()
    heat.regions = ["NEU"]
    heat.ecoinvent_to_iam_loc = {"CH": "NEU"}
    monkeypatch.setattr(heat, "is_in_index", lambda candidate, location: True)

    heat.relink_heat_markets(BUILDING_LEGACY_INPUTS, BUILDINGS_MARKET)

    rewritten = consumer["exchanges"][0]
    assert rewritten["name"] == BUILDINGS_MARKET["name"]
    assert rewritten["product"] == BUILDINGS_MARKET["reference product"]
    assert rewritten["location"] == "NEU"
    assert rewritten["amount"] == 0.5
    assert "input" not in rewritten


def test_generated_heat_cycle_is_rejected():
    first = {
        "name": "heat one",
        "reference product": "heat",
        "location": "WEU",
        "unit": "megajoule",
        "code": "one",
        "exchanges": [
            {
                "name": "heat two",
                "product": "heat",
                "location": "WEU",
                "unit": "megajoule",
                "amount": 1,
                "type": "technosphere",
            }
        ],
    }
    second = {
        **first,
        "name": "heat two",
        "code": "two",
        "exchanges": [
            {
                "name": "heat one",
                "product": "heat",
                "location": "WEU",
                "unit": "megajoule",
                "amount": 1,
                "type": "technosphere",
            }
        ],
    }
    heat = object.__new__(Heat)
    heat.database = [first, second]
    heat.created_dataset_codes = {"one", "two"}
    with pytest.raises(ValueError, match="Circular dependency"):
        heat.assert_no_heat_cycles()


@pytest.mark.parametrize(
    "filename,activity,exchange_name,amount",
    [
        (
            "lci-electric-boiler-industrial.xlsx",
            "heat production, electric boiler, industrial",
            "market for electricity, medium voltage",
            0.28058361391694725,
        ),
        (
            "lci-nuclear-heat.xlsx",
            "heat production, nuclear cogeneration",
            "electricity production, nuclear, Evolutionary Power Reactor (EPR)",
            0.05958528990799713,
        ),
    ],
)
def test_new_heat_inventory_workbooks(filename, activity, exchange_name, amount):
    path = (
        Path(__file__).parents[1]
        / "premise"
        / "data"
        / "additional_inventories"
        / filename
    )
    sheet = load_workbook(path, data_only=True).active
    assert sheet["B3"].value == activity
    rows = {
        sheet.cell(row, 1).value: sheet.cell(row, 2).value
        for row in range(1, sheet.max_row + 1)
    }
    assert rows[exchange_name] == pytest.approx(amount)


@pytest.mark.parametrize(
    "filename,activity",
    [
        (
            "lci-electric-boiler-industrial.xlsx",
            "heat production, electric boiler, industrial",
        ),
        ("lci-nuclear-heat.xlsx", "heat production, nuclear cogeneration"),
    ],
)
def test_new_heat_inventory_workbooks_are_importable(filename, activity):
    path = (
        Path(__file__).parents[1]
        / "premise"
        / "data"
        / "additional_inventories"
        / filename
    )
    inventory = DefaultInventory(
        database=[],
        version_in="3.10",
        version_out="3.10",
        path=path,
        system_model="cutoff",
        keep_uncertainty_data=False,
    )
    assert any(dataset["name"] == activity for dataset in inventory.import_db.data)


def test_new_heat_inventories_are_in_message_activity_mapping():
    inventory_dir = (
        Path(__file__).parents[1] / "premise" / "data" / "additional_inventories"
    )
    database = []
    for filename in (
        "lci-electric-boiler-industrial.xlsx",
        "lci-nuclear-heat.xlsx",
    ):
        imported = DefaultInventory(
            database=[],
            version_in="3.10",
            version_out="3.10",
            path=inventory_dir / filename,
            system_model="cutoff",
            keep_uncertainty_data=False,
        )
        database.extend(imported.import_db.data)

    mapping = InventorySet(database=database).generate_heat_map(model="message")
    assert mapping["heat, industrial, from electric boiler"]
    assert mapping["heat, secondary, from electricity"]
    assert mapping["heat, secondary, from nuclear"]
