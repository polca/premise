from types import SimpleNamespace

import pytest
import xarray as xr

from premise.fuels.base import Fuels


def test_grass_methanol_uses_dry_grass_and_balances_biogenic_carbon():
    role = "methanol, from grass"
    blend = xr.DataArray(
        [[0, 0.2]],
        dims=("variables", "year"),
        coords={"variables": [role], "year": [2030, 2050]},
    )
    fuels = object.__new__(Fuels)
    fuels.family = "uvek"
    fuels.iam_data = SimpleNamespace(petrol_blend=blend)
    fuels.geo = SimpleNamespace(ecoinvent_to_iam_location=lambda _: "WEU")
    fuels.fuel_map = {}
    fuels.add_to_index = lambda plant: None
    fuels.biosphere_flows = {
        ("Carbon dioxide, non-fossil", "air", "unspecified", "kilogram"): "bio-co2"
    }
    fuels.database = [
        {
            "name": name,
            "reference product": name,
            "location": "CH",
            "unit": unit,
            "database": "native",
            "code": name,
        }
        for name, unit in (
            ("Grass from meadow intensive IP, at field", "kilogram"),
            ("Tap water, at user", "kilogram"),
            ("Limestone, milled, loose, at plant", "kilogram"),
            (
                "Transport, freight, lorry, 16t-32t gross weight, fleet average",
                "ton kilometer",
            ),
        )
    ]
    fuels.database.append(
        {
            "name": "market group for electricity, medium voltage",
            "reference product": "electricity, medium voltage",
            "location": "WEU",
            "unit": "kilowatt hour",
            "database": "native",
            "code": "grid",
        }
    )

    fuels.year = 2030
    fuels._add_uvek_grass_methanol()
    assert role not in fuels.fuel_map
    fuels.year = 2050
    fuels._add_uvek_grass_methanol()
    fuels._add_uvek_grass_methanol()

    (plant,) = fuels.fuel_map[role]
    assert len(fuels.database) == 6
    grass, *_, carbon, production = plant["exchanges"]
    assert grass["input"] == ("native", "Grass from meadow intensive IP, at field")
    assert grass["amount"] == pytest.approx(1 / 0.658)
    assert carbon["amount"] + 44.01 / 32.04 == pytest.approx(grass["amount"] * 1.66)
    assert (production["amount"], production["unit"], production["product"]) == (
        1,
        "kilogram",
        role,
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
    fuels.mapping = SimpleNamespace(generate_fuel_map=lambda *, for_markets: {})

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
        generate_fuel_map=lambda model, *, for_markets: fuel_map,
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
