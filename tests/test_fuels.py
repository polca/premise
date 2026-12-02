from types import SimpleNamespace

import pytest
import xarray as xr

from premise.fuels.base import Fuels
from premise.inventory.infrastructure import utilization_config


@pytest.mark.parametrize("tank_ratio", [4.7609, 2.0])
def test_remind_reformer_scales_only_tank_with_documented_allocation(tank_ratio):
    name = "hydrogen production, steam methane reforming, with CCS"
    technology = "hydrogen, from natural gas, with CCS"
    product = "hydrogen, gaseous, 25 bar"
    factory_amount = 5.348319914762801e-10
    factory, tank = [
        {"type": "technosphere", "unit": "unit", "name": name, "product": product, "amount": amount}
        for name, product, amount in (
            ("chemical factory construction, organics", "chemical factory, organics", factory_amount),
            ("market for liquid storage tank, chemicals, organics", "liquid storage tank, chemicals, organics", factory_amount * tank_ratio),
        )
    ]
    storage = {"type": "technosphere", "unit": "kilogram", "name": "CO2 transport and storage", "amount": 6.16}
    dataset = {
        "name": name, "reference product": product, "unit": "kilogram",
        "location": "USA", "exchanges": [factory, tank, storage],
    }
    units = {
        "SE|Hydrogen|Gas|+|w/ CC": "EJ/yr",
        "Cap|Hydrogen|Gas|+|w/ CC": "GW",
        "Tech|Hydrogen|Gas|w/ CC|Lifetime": "years",
    }
    fuels = object.__new__(Fuels)
    fuels.model, fuels.scenario, fuels.year = "remind", "test", 2020
    fuels.rev_fuel_map = {name: technology}
    fuels.database = [dataset]
    fuels.iam_data = SimpleNamespace(
        regions=["USA"],
        data=xr.DataArray(
            [[[0.9 * 0.031536], [1], [35]]],
            dims=("region", "variables", "year"),
            coords={"region": ["USA"], "variables": list(units), "year": [2020]},
            attrs={"unit": units},
        ),
    )

    fuels.update_reformer_infrastructure()

    ratio = (25 * 75_000_000 / 9_000) / (35 * 8760 * 0.9)
    assert factory["amount"] == pytest.approx(factory_amount * ratio, abs=0)
    expected_tank_ratio = ratio if tank_ratio == 4.7609 else 1
    assert tank["amount"] == pytest.approx(factory_amount * tank_ratio * expected_tank_ratio, abs=0)
    assert storage["amount"] == 6.16


@pytest.mark.parametrize("production", [0.38 * 0.031536, float("nan")])
def test_remind_pem_equipment_uses_operating_hours_and_system_lifetime(production):
    settings = utilization_config("remind", "electrolysis")
    inputs = {
        "SE|Hydrogen|+|Electricity": "EJ/yr",
        settings["capacity_variable"]: "GW",
        settings["lifetime_variable"]: "years",
    }
    name = "hydrogen production, gaseous, 30 bar, from PEM electrolysis, from grid electricity"
    product = "hydrogen, gaseous, 30 bar"
    equipment = [
        {
            "type": "technosphere",
            "unit": "unit",
            "name": name,
            "amount": -1e-6 if name.startswith("treatment of ") else 1e-6,
        }
        for specification in settings["equipment"].values()
        for name in (specification["fltr"][1], specification["fltr"][-1])
    ]
    electricity = {
        "type": "technosphere",
        "unit": "kilowatt hour",
        "product": "electricity, low voltage",
        "amount": 54,
    }
    dataset = {
        "name": name,
        "reference product": product,
        "unit": "kilogram",
        "location": "CH",
        "exchanges": [
            {"type": "production", "unit": "kilogram", "product": product, "amount": 1},
            electricity,
            *equipment,
        ],
    }
    fuels = object.__new__(Fuels)
    fuels.model, fuels.scenario, fuels.year = "remind", "test", 2150
    fuels.rev_fuel_map = {name: "hydrogen, from electrolysis, PEM"}
    fuels.database = [dataset]
    fuels.ecoinvent_to_iam_loc = {"CH": "NEU"}
    fuels.iam_data = SimpleNamespace(
        regions=["NEU"],
        data=xr.DataArray(
            [[[0.02, production], [1, 1], [20, 30]]],
            dims=("region", "variables", "year"),
            coords={
                "region": ["NEU"],
                "variables": list(inputs),
                "year": [2050, 2150],
            },
            attrs={"unit": inputs},
        ),
    )

    fuels.update_electrolyzer_infrastructure()

    audit = dataset["log parameters"]["PEM infrastructure"]
    assert audit["IAM region"] == "NEU"
    assert electricity["amount"] == 54
    if "skipped" in audit:
        assert audit["unavailable variables"] == ["SE|Hydrogen|+|Electricity"]
        assert equipment[0]["amount"] == 1e-6
        return

    h2 = 30 * 8760 * 0.38 * (1000 / 54)
    assert audit["installed stacks"] == 3
    assert audit["lifetime hydrogen output (kg)"] == pytest.approx(h2)
    assert [e["amount"] for e in equipment] == pytest.approx(
        [3 / h2, -3 / h2, 1 / h2, -1 / h2], abs=0
    )


def test_petrol_variants_reclassify_consumer_carbon_only_once():
    """A high biofuel share must not append the same combustion CO2 twice."""
    fuel = {
        "name": "market for petrol, low-sulfur",
        "product": "petrol, low-sulfur",
        "location": "RER",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 0.1,
    }
    fossil = {
        "name": "Carbon dioxide, fossil",
        "unit": "kilogram",
        "categories": ("air",),
        "type": "biosphere",
        "amount": 0.315,
    }
    consumer = {
        "name": "petrol consumer",
        "location": "R1",
        "exchanges": [fuel, fossil],
    }
    blend = xr.DataArray(
        [[[0.4]], [[0.6]]],
        dims=("variables", "region", "year"),
        coords={
            "variables": ["gasoline", "bioethanol"],
            "region": ["R1"],
            "year": [2050],
        },
    )
    fuels = object.__new__(Fuels)
    fuels.database = [consumer]
    fuels.fuel_map = {"gasoline": [], "bioethanol": []}
    fuels.model, fuels.system_model, fuels.year = "image", "cutoff", 2050
    fuels.regions = ["R1"]
    fuels.ecoinvent_to_iam_loc = {}
    fuels.iam_data = SimpleNamespace(production_volumes=blend, petrol_blend=blend)
    fuels.mapping = SimpleNamespace(
        generate_sets_from_filters=lambda _: {},
        generate_fuel_map=lambda **_: fuels.fuel_map,
    )
    fuels.generate_biofuel_activities = lambda: None
    fuels._filter_biodiesel_feedstocks = lambda: None
    fuels._filter_bioethanol_feedstocks = lambda: None
    created = []
    fuels.process_and_add_fuel_markets = lambda **kwargs: created.append(kwargs["name"])
    fuels.is_in_index = lambda exchange, location: exchange["name"] in created
    fuels.biosphere_flows = {
        ("Carbon dioxide, non-fossil", "air", "unspecified", "kilogram"): "bio-co2"
    }

    fuels.generate_synthetic_fuel_activities()

    assert len(created) == 3
    assert fuel["location"] == "R1"
    assert fossil["amount"] == pytest.approx(0.126)
    biogenic = [
        e for e in consumer["exchanges"] if e["name"] == "Carbon dioxide, non-fossil"
    ]
    assert len(biogenic) == 1
    assert biogenic[0]["amount"] == pytest.approx(0.189)
    assert fossil["amount"] + biogenic[0]["amount"] == pytest.approx(0.315)


def test_gcam_coal_methane_inventory_is_regionalized():
    coal_methane = {
        "name": (
            "methane, synthetic, gaseous, 5 bar, from coal-based hydrogen, "
            "at fuelling station"
        ),
        "reference product": "methane, high pressure",
        "location": "RER",
    }
    fuels = object.__new__(Fuels)
    fuels.database = [coal_methane]
    fuels.fuel_map = {"methane, from coal": [coal_methane]}
    fuels.iam_data = SimpleNamespace(
        production_volumes=None,
        natural_gas_blend=None,
    )
    fuels.mapping = SimpleNamespace(generate_fuel_map=lambda: {})

    captured = {}

    def capture_regionalization(mapping, production_volumes):
        captured.update(mapping)

    fuels.process_and_add_activities = capture_regionalization

    fuels.generate_biogas_activities()

    assert captured == {"methane, from coal": [coal_methane]}


def test_fuel_carbon_update_preserves_ordered_exchange_semantics():
    fuel_input = {
        "name": "market for test fuel",
        "product": "test fuel",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 2.0,
    }
    fossil = {
        "name": "Carbon dioxide, fossil",
        "unit": "kilogram",
        "type": "biosphere",
        "amount": 10.0,
    }
    consumer = {
        "name": "fuel consumer",
        "location": "R1",
        "exchanges": [fuel_input, fossil],
    }
    market = {
        "name": "market for test fuel",
        "location": "R1",
        "exchanges": [fuel_input.copy(), fossil.copy()],
    }
    fuels = object.__new__(Fuels)
    fuels.database = [consumer, market]
    fuels.fuel_map = {"biofuel": [], "fossil": []}
    fuels.iam_data = SimpleNamespace(production_volumes=None)
    fuels.regions = ["R1"]
    fuels.ecoinvent_to_iam_loc = {}
    fuels.biosphere_flows = {
        ("Carbon dioxide, non-fossil", "air", "unspecified", "kilogram"): "flow"
    }
    fuels.is_in_index = lambda exchange, location: location == "R1"
    fuels.get_technology_and_regional_production_shares = lambda **kwargs: (
        None,
        {("biofuel", "R1"): 0.5, ("fossil", "R1"): 0.5},
        {"R1": 1.0},
    )

    fuels.update_fuel_carbon_dioxide_emissions(
        variables=["biofuel", "fossil"],
        market_names=["market for test fuel"],
        co2_intensity=1.0,
        fossil_variables=["fossil"],
    )

    assert fuel_input["location"] == "R1"
    assert fossil["amount"] == 9.0
    assert consumer["exchanges"][-1]["name"] == "Carbon dioxide, non-fossil"
    assert consumer["exchanges"][-1]["amount"] == 1.0
    assert len(market["exchanges"]) == 2
    assert market["exchanges"][0]["location"] == "GLO"
    assert market["exchanges"][1]["amount"] == 10.0


def test_diesel_markets_receive_the_marginal_blend():
    diesel_supplier = {
        "name": "diesel production",
        "reference product": "diesel",
        "location": "WEU",
        "unit": "kilogram",
        "exchanges": [],
    }
    diesel_blend = xr.DataArray(
        [[[1.0]]],
        dims=("variables", "region", "year"),
        coords={"variables": ["diesel"], "region": ["WEU"], "year": [2050]},
    )
    production_volumes = xr.DataArray(
        [[[10.0]]],
        dims=("variables", "region", "year"),
        coords={"variables": ["diesel"], "region": ["WEU"], "year": [2050]},
    )
    fuel_map = {"diesel": [diesel_supplier]}
    fuels = object.__new__(Fuels)
    fuels.fuel_map = fuel_map
    fuels.model = "image"
    fuels.system_model = "consequential"
    fuels.iam_data = SimpleNamespace(
        diesel_blend=diesel_blend,
        production_volumes=production_volumes,
    )
    fuels.mapping = SimpleNamespace(
        generate_sets_from_filters=lambda filters: {},
        generate_fuel_map=lambda model: fuel_map,
    )
    fuels.process_and_add_activities = lambda **kwargs: None
    fuels.generate_biofuel_activities = lambda: None
    fuels._filter_biodiesel_feedstocks = lambda: None
    fuels._filter_bioethanol_feedstocks = lambda: None
    market_calls = []
    carbon_calls = []
    fuels.process_and_add_fuel_markets = lambda **kwargs: market_calls.append(kwargs)
    fuels.update_fuel_carbon_dioxide_emissions = lambda **kwargs: carbon_calls.append(
        kwargs
    )

    fuels.generate_synthetic_fuel_activities()

    assert len(market_calls) == 4
    assert all(call["technology_shares"] is diesel_blend for call in market_calls)
    assert all(call["retain_validation_technology"] for call in market_calls)
    assert len(carbon_calls) == 1
    assert carbon_calls[0]["technology_shares"] is diesel_blend


def test_fuel_carbon_update_can_use_marginal_technology_shares():
    fuel_input = {
        "name": "market for diesel",
        "product": "diesel",
        "location": "R1",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 2.0,
    }
    fossil = {
        "name": "Carbon dioxide, fossil",
        "unit": "kilogram",
        "type": "biosphere",
        "amount": 10.0,
    }
    consumer = {
        "name": "diesel consumer",
        "location": "R1",
        "exchanges": [fuel_input, fossil],
    }
    production_volumes = xr.DataArray(
        [[[0.5]], [[0.5]]],
        dims=("variables", "region", "year"),
        coords={
            "variables": ["biodiesel", "diesel"],
            "region": ["R1"],
            "year": [2050],
        },
    )
    marginal_mix = xr.DataArray(
        [[[0.0]], [[1.0]]],
        dims=("variables", "region", "year"),
        coords={
            "variables": ["biodiesel", "diesel"],
            "region": ["R1"],
            "year": [2050],
        },
    )
    fuels = object.__new__(Fuels)
    fuels.database = [consumer]
    fuels.fuel_map = {"biodiesel": [], "diesel": []}
    fuels.iam_data = SimpleNamespace(production_volumes=production_volumes)
    fuels.regions = ["R1"]
    fuels.year = 2050
    fuels.ecoinvent_to_iam_loc = {}
    fuels.is_in_index = lambda exchange, location: True

    fuels.update_fuel_carbon_dioxide_emissions(
        variables=["biodiesel", "diesel"],
        market_names=["market for diesel"],
        co2_intensity=3.15,
        fossil_variables=["diesel"],
        technology_shares=marginal_mix,
    )

    assert fossil["amount"] == 10.0
    assert len(consumer["exchanges"]) == 2
