from types import SimpleNamespace

import pytest
import xarray as xr

from premise.fuels.base import Fuels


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


def test_open_prom_biofuel_configuration_covers_reported_regions():
    from premise.fuels.config import (
        BIOFUEL_SOURCES,
        REGION_BIODIESEL_FEEDSTOCK_MAP,
        REGION_BIOETHANOL_FEEDSTOCK_MAP,
        REGION_CLIMATE_MAP,
    )
    from premise.fuels.utils import fetch_mapping, get_crops_properties
    from premise.geomap import Geomap

    regions = set(Geomap.fetch_topology("open-prom")) - {"EU", "World"}
    climates = fetch_mapping(REGION_CLIMATE_MAP)["open-prom"]
    oil = fetch_mapping(REGION_BIODIESEL_FEEDSTOCK_MAP)["open-prom"]
    ethanol = fetch_mapping(REGION_BIOETHANOL_FEEDSTOCK_MAP)["open-prom"]
    activities = fetch_mapping(BIOFUEL_SOURCES)

    assert set(climates) == regions
    assert set(climates.values()) == {"temperate", "tropical"}
    assert set(oil) <= regions
    assert set(oil.values()) <= set(activities["oil"])
    for family, mapping in ethanol.items():
        options = set(activities[family])
        if family == "grain":
            options.add("wheat_rye")  # The existing inventory route uses wheat.
        assert set(mapping) <= regions
        assert set(mapping.values()) <= options
    for family, properties in get_crops_properties().items():
        defaults = properties["crop_type"]["open-prom"]
        assert set(defaults) == set(climates.values())
        assert set(defaults.values()) <= set(activities[family])
        assert "open-prom" not in properties.get("land_use", {})
        assert "open-prom" not in properties.get("land_use_change", {})


def test_open_prom_biofuels_use_mapped_crop_and_residue_routes():
    from premise.fuels.config import BIOFUEL_SOURCES, REGION_CLIMATE_MAP
    from premise.fuels.utils import fetch_mapping

    templates = fetch_mapping(BIOFUEL_SOURCES)
    families = {
        "oil": ["rapeseed", "soybean", "palm oil", "used cooking oil"],
        "sugar": ["sugarbeet", "sugarcane"],
        "wood": ["forest residues"],
    }
    fuels = object.__new__(Fuels)
    fuels.model = "open-prom"
    fuels.regions = [*fetch_mapping(REGION_CLIMATE_MAP)[fuels.model], "World"]
    fuels.iam_data = SimpleNamespace(
        production_volumes=object(), land_use=None, land_use_change=None
    )
    fuels.database = [
        {"name": templates[family][role][0], "location": "RER"}
        for family, roles in families.items()
        for role in roles
    ]
    calls = []
    fuels.process_and_add_activities = lambda **kwargs: calls.append(kwargs)

    fuels.generate_biofuel_activities()

    routes = {
        role: set(call["regions"])
        for call in calls
        for role, datasets in call["mapping"].items()
        if datasets
    }
    assert {"DEU", "FRA"} <= routes["rapeseed"]
    assert {"CAZ", "CHA", "LAM", "USA"} <= routes["soybean"]
    assert {"IND", "OAS", "SSA"} <= routes["palm oil"]
    assert "DEU" in routes["sugarbeet"] and "LAM" in routes["sugarcane"]
    assert routes["forest residues"] == routes["used cooking oil"] == set(fuels.regions)
    crop = fuels.database[0]
    assert not fuels.should_adjust_land_use(crop, "rapeseed")
    assert not fuels.should_adjust_land_use_change_emissions(crop, "rapeseed")
