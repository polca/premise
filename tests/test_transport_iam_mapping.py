from pathlib import Path
from types import SimpleNamespace

import pytest
import xarray as xr
import yaml

import premise.transport.transport as transport_module
from premise.iam.data_collection import IAMDataCollection
from premise.inventory.activity_maps import (
    aggregate_provider_roles,
    get_mapping,
    group_transport_providers,
)
from premise.inventory.clic_requirements import applicable_roles
from premise.transport import Transport
from premise.transport.transport import get_vehicles_mapping

MAPPING = (
    Path(__file__).parents[1]
    / "premise"
    / "iam_variables_mapping"
    / "transport_road_freight.yaml"
)


def test_image_bev_truck_aliases_use_preprocessed_residual_variables():
    mapping = yaml.safe_load(MAPPING.read_text(encoding="utf-8"))

    expected = {
        "truck, battery electric, 18 metric ton": (
            "Energy Service|Transportation|Freight|Medium Truck|Battery Electric",
            "Final Energy|Transportation|Freight|Medium Truck|Battery Electric|Electricity",
        ),
        "truck, battery electric, 40 metric ton": (
            "Energy Service|Transportation|Freight|Heavy Truck|Battery Electric",
            "Final Energy|Transportation|Freight|Heavy Truck|Battery Electric|Electricity",
        ),
    }

    for technology, (service, energy) in expected.items():
        assert mapping[technology]["iam_aliases"]["image"] == service
        assert mapping[technology]["energy_use_aliases"]["image"] == energy


def test_image_aggregate_truck_electricity_is_not_mapped_as_bev_service():
    mapping = yaml.safe_load(MAPPING.read_text(encoding="utf-8"))
    bev_aliases = {
        mapping[technology]["energy_use_aliases"]["image"]
        for technology in (
            "truck, battery electric, 18 metric ton",
            "truck, battery electric, 40 metric ton",
        )
    }

    assert (
        "Final Energy|Transportation|Freight|Medium Truck|Electricity"
        not in bev_aliases
    )
    assert (
        "Final Energy|Transportation|Freight|Heavy Truck|Electricity" not in bev_aliases
    )


def test_transport_does_not_retain_provider_index_as_relinking_cache(monkeypatch):
    captured = {}

    def fake_base_init(instance, *args, **kwargs):
        captured["args"] = args
        captured["kwargs"] = kwargs

    class FakeInventorySet:
        def __init__(self, **kwargs):
            pass

        @staticmethod
        def generate_transport_map(transport_type):
            return {}

        @staticmethod
        def generate_vehicle_fuel_map(transport_type):
            return {}

    monkeypatch.setattr(transport_module.BaseTransformation, "__init__", fake_base_init)
    monkeypatch.setattr(transport_module, "InventorySet", FakeInventorySet)
    monkeypatch.setattr(transport_module, "get_vehicles_mapping", lambda: {})
    monkeypatch.setattr(transport_module, "get_battery_size", lambda: {})

    provider_index = {("market", "service"): [{"location": "GLO"}]}
    iam_data = SimpleNamespace()
    Transport(
        database=[],
        iam_data=iam_data,
        model="image",
        pathway="SSP2-M",
        year=2050,
        version="3.12",
        system_model="cutoff",
        relink=False,
        vehicle_type="car",
        has_fleet=True,
        index=provider_index,
    )

    assert captured["args"] == (
        [],
        iam_data,
        "image",
        "SSP2-M",
        2050,
        "3.12",
        "cutoff",
    )
    assert captured["kwargs"] == {"cache": None, "index": None}

    Transport(
        database=[],
        iam_data=iam_data,
        model="image",
        pathway="SSP2-M",
        year=2050,
        version="3.12",
        system_model="cutoff",
        relink=False,
        vehicle_type="car",
        has_fleet=True,
        index=provider_index,
        reuse_index=True,
    )

    assert captured["kwargs"] == {"cache": None, "index": provider_index}


def test_transport_relink_scans_legacy_market_names_by_membership():
    matching = {
        "name": "old freight market",
        "product": "freight",
        "location": "GLO",
        "unit": "ton kilometer",
        "type": "technosphere",
        "amount": 2.0,
    }
    skipped_by_dataset_unit = matching.copy()
    transport = object.__new__(Transport)
    transport.vehicle_type = "truck"
    transport.model = "image"
    transport.mapping = {
        "truck": {
            "name": "transport, freight, lorry",
            "old": {"old freight market": {"image": "new freight market"}},
        }
    }
    transport.database = [
        {
            "name": "consumer",
            "location": "CH",
            "unit": "kilogram",
            "exchanges": [matching, {**matching, "unit": "kilogram"}],
        },
        {
            "name": "transport service",
            "location": "CH",
            "unit": "ton kilometer",
            "exchanges": [skipped_by_dataset_unit],
        },
    ]
    transport._find_available_transport_market = lambda **kwargs: (
        "new freight market",
        "EUR",
    )

    transport.relink_transport_datasets()

    assert matching["name"] == "new freight market"
    assert matching["product"] == "transport, freight, lorry"
    assert matching["location"] == "EUR"
    assert skipped_by_dataset_unit["name"] == "old freight market"


@pytest.mark.parametrize(
    ("mapping_file", "mode", "expected"),
    [
        (
            "transport_rail_freight.yaml",
            "Goods Transport - Rail",
            {
                "train, electric": ("Electricity", ["Electricity"]),
                "train, diesel-electric": (
                    "Diesel",
                    ["Fossil Diesel Oil", "Biodiesel"],
                ),
                "train, fuel cell": ("Hydrogen", ["Hydrogen"]),
            },
        ),
        (
            "transport_passenger_rail.yaml",
            "Passenger Transport - Rail",
            {
                "passenger train, electric": ("Electricity", ["Electricity"]),
                "passenger train, diesel": (
                    "Diesel",
                    ["Fossil Diesel Oil", "Biodiesel"],
                ),
            },
        ),
        (
            "transport_bus.yaml",
            "Passenger Transport - Busses",
            {
                "bus, diesel": ("Diesel", ["Fossil Diesel Oil", "Biodiesel"]),
                "bus, gasoline": ("Gasoline", ["Fossil Gasoline", "Biogasoline"]),
                "bus, compressed gas": ("Natural Gas", ["Natural Gas", "Biogas"]),
                "bus, liquefied petroleum gas": (
                    "Liquefied Petroleum Gas",
                    ["Liquefied Petroleum Gas"],
                ),
                "bus, fuel cell": ("Hydrogen", ["Hydrogen"]),
                "bus, battery electric": ("Electricity", ["Electricity"]),
            },
        ),
    ],
)
def test_open_prom_service_aliases_pair_activity_and_energy(
    mapping_file, mode, expected
):
    """Activity and energy have different units and cannot stand in for each other."""
    mapping = yaml.safe_load(
        MAPPING.with_name(mapping_file).read_text(encoding="utf-8")
    )
    for technology, (service, fuels) in expected.items():
        assert mapping[technology]["iam_aliases"]["open-prom"] == (
            f"Energy Service|Transportation|{mode}|{service}"
        )
        energy = mapping[technology]["energy_use_aliases"]["open-prom"]
        assert ([energy] if isinstance(energy, str) else energy) == [
            f"Final Energy|Transportation|{mode}|{fuel}" for fuel in fuels
        ]


@pytest.mark.parametrize(
    "extra_stock",
    [
        "",
        "OPEN-PROM,reference,DEU,Cap|Transportation|Passenger Cars|Other,vehicle,0,1\n",
    ],
)
def test_open_prom_car_fleet_uses_stock_not_sales(tmp_path, extra_stock):
    (tmp_path / "open-prom_reference.csv").write_text(
        "Model,Scenario,Region,Variable,Unit,2020,2050\n"
        "OPEN-PROM,reference,DEU,Cap|Transportation|Passenger Cars|EVs,vehicle,100,750\n"
        "OPEN-PROM,reference,DEU,Cap|Transportation|Passenger Cars|ICE Diesel,vehicle,400,250\n"
        "OPEN-PROM,reference,DEU,Sales|Transportation|Passenger Cars|EVs,vehicle/yr,0,1\n"
        "OPEN-PROM,reference,DEU,Sales|Transportation|Passenger Cars|ICE Diesel,vehicle/yr,0,99\n"
        "OPEN-PROM,reference,DEU,Final Energy|Transportation|Passenger Transport - Cars|Electricity,EJ/yr,0.05,0.07\n"
        + extra_stock,
        encoding="utf-8",
    )
    config = dict(
        model="open-prom",
        pathway="reference",
        year=2050,
        filepath_iam_files=tmp_path,
        key=None,
    )
    if extra_stock:
        with pytest.raises(ValueError, match="Unmapped positive passenger car stocks"):
            IAMDataCollection(**config)
        return

    iam = IAMDataCollection(**config)
    bev = "passenger car, battery electric, medium"
    diesel = "passenger car, diesel, medium"
    stock = iam.passenger_car_stock.sel(region="DEU", year=2050)
    shares = iam.passenger_car_fleet.sel(region="DEU", year=2050)
    assert stock.sel(variables=bev).item() == 750
    assert shares.sel(variables=bev).item() == pytest.approx(0.75)
    assert shares.sel(variables=diesel).item() == pytest.approx(0.25)
    assert iam.passenger_car_efficiencies is None
    assert (
        iam.production_volumes is None
        or bev not in iam.production_volumes.variables.values
    )


def test_open_prom_passenger_rail_loads_separate_service_and_energy(tmp_path):
    (tmp_path / "open-prom_reference.csv").write_text(
        "Model,Scenario,Region,Variable,Unit,2020,2050\n"
        "OPEN-PROM,reference,DEU,Energy Service|Transportation|Passenger Transport - Rail|Electricity,person kilometer/yr,30e9,45e9\n"
        "OPEN-PROM,reference,DEU,Energy Service|Transportation|Passenger Transport - Rail|Diesel,person kilometer/yr,10e9,5e9\n"
        "OPEN-PROM,reference,DEU,Final Energy|Transportation|Passenger Transport - Rail|Electricity,EJ/yr,0.05,0.07\n"
        "OPEN-PROM,reference,DEU,Final Energy|Transportation|Passenger Transport - Rail|Fossil Diesel Oil,EJ/yr,0.02,0.01\n"
        "OPEN-PROM,reference,DEU,Final Energy|Transportation|Passenger Transport - Rail|Biodiesel,EJ/yr,0.001,0.003\n",
        encoding="utf-8",
    )

    iam = IAMDataCollection(
        model="open-prom",
        pathway="reference",
        year=2050,
        filepath_iam_files=tmp_path,
        key=None,
    )

    electric = "passenger train, electric"
    diesel = "passenger train, diesel"
    service = iam.passenger_rail_service.sel(region="DEU", year=2050)
    energy = iam.passenger_rail_energy_use.sel(region="DEU", year=2050)
    assert service.attrs["unit"] == dict.fromkeys(
        (electric, diesel), "person kilometer/yr"
    )
    assert energy.attrs["unit"] == dict.fromkeys((electric, diesel), "EJ/yr")
    assert service.sel(variables=electric).item() == 45e9
    assert service.sel(variables=diesel).item() == 5e9
    assert energy.sel(variables=electric).item() == pytest.approx(0.07)
    assert energy.sel(variables=diesel).item() == pytest.approx(0.013)
    assert iam.rail_freight_fleet is None


def test_observed_transport_efficiency_requires_service_and_energy_in_2020():
    """No other powertrain or year can stand in for missing 2020 fuel use."""
    iam = object.__new__(IAMDataCollection)
    iam.min_year = 2015
    data = xr.DataArray(
        [
            [[0, 100, 100, 160], [100, 100, 100, 160]],  # diesel service
            [[1, 3, 0, 2], [3, 3, 3, 2]],  # fossil diesel
            [[0, 1, 0, 2], [1, 0, 1, 2]],  # biodiesel
            [[0, 5, 10, 50], [0, 0, 20, 70]],  # emerging H2 service
            [[0, 0, 2, 4], [0, 1, 2, 3]],  # emerging H2 fuel
        ],
        dims=("variables", "region", "year"),
        coords={
            "variables": [
                "diesel service",
                "fossil diesel",
                "biodiesel",
                "H2 service",
                "H2",
            ],
            "region": ["DEU", "FRA"],
            "year": [2015, 2020, 2030, 2050],
        },
    )
    result = iam.get_observed_transport_efficiencies(
        data,
        production_labels={"diesel": "diesel service", "hydrogen": "H2 service"},
        energy_labels={"diesel": ["fossil diesel", "biodiesel"], "hydrogen": "H2"},
    )

    assert result.sel(
        variables="diesel", region="DEU"
    ).values.tolist() == pytest.approx([1, 1, 1, 1.6])
    assert result.sel(variables="hydrogen").values.tolist() == [
        [1, 1, 1, 1],
        [1, 1, 1, 1],
    ]


def test_aggregate_provider_roles_follow_reported_roles_not_the_model_name():
    inventory = {
        "sized vehicle": {"iam_aliases": {"synthetic-a": "sized demand"}},
        "fleet": {
            "iam_aliases": {"synthetic-b": "fleet demand", "synthetic-c": "mobility"},
            "provider_roles": ["sized vehicle"],
        },
    }
    assert aggregate_provider_roles(inventory, "synthetic-a") == {}
    assert aggregate_provider_roles(inventory, "synthetic-b") == {
        "sized vehicle": ["fleet"]
    }
    assert aggregate_provider_roles(inventory, "synthetic-c") == {
        "sized vehicle": ["fleet"]
    }


def test_stock_basis_is_detected_from_units_without_a_model():
    iam = object.__new__(IAMDataCollection)
    data = xr.DataArray(
        [[[12]], [[8]]],
        dims=("variables", "region", "year"),
        coords={
            "variables": ["Fleet|EV", "Fleet|diesel"],
            "region": ["R"],
            "year": [2050],
        },
    )
    aliases = {"ev": "Fleet|EV", "diesel": "Fleet|diesel"}
    data.attrs["unit"] = {"Fleet|EV": "vehicle", "Fleet|diesel": "vehicle"}
    assert iam.get_vehicle_stock_labels(data, aliases) == aliases
    data.attrs["unit"]["Fleet|diesel"] = "kilometer/yr"
    with pytest.raises(ValueError, match="stocks and travel service"):
        iam.get_vehicle_stock_labels(data, aliases)


def test_open_prom_aggregate_truck_activity_selects_reviewed_sized_providers():
    config = yaml.safe_load(MAPPING.read_text(encoding="utf-8"))
    groups = aggregate_provider_roles(config, "open-prom")
    mapping = get_mapping(MAPPING, "ecoinvent_aliases", model="open-prom")
    only_electric = xr.DataArray(
        [[1.0, 0.0]],
        dims=("year", "variables"),
        coords={
            "year": [2050],
            "variables": ["truck, battery electric", "truck, diesel"],
        },
    )
    scenario = {
        "year": 2050,
        "iam data": SimpleNamespace(road_freight_fleet=only_electric),
    }

    assert set(mapping) == set(groups)
    assert set(applicable_roles("trucks", mapping, scenario)) == {
        role
        for role, powertrains in groups.items()
        if "truck, battery electric" in powertrains
    }
    vehicle_map = {
        "truck, battery electric, 18 metric ton": [{"name": "18-ton BEV"}],
        "truck, battery electric, 40 metric ton": [{"name": "40-ton BEV"}],
        "truck, diesel, 40 metric ton": [{"name": "40-ton diesel"}],
    }
    providers = group_transport_providers("truck", "open-prom", vehicle_map)
    assert [provider["name"] for provider in providers["truck, battery electric"]] == [
        "18-ton BEV",
        "40-ton BEV",
    ]
    assert providers["truck, diesel"] == [{"name": "40-ton diesel"}]
    assert not providers["truck, diesel hybrid"]


def test_open_prom_truck_relink_only_targets_generic_markets():
    legacy_markets = get_vehicles_mapping()["truck"]["old"]
    assert {
        name for name, labels in legacy_markets.items() if "open-prom" in labels
    } == {
        "market for transport, freight, lorry, unspecified",
        "market group for transport, freight, lorry, unspecified",
    }
