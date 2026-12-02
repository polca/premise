from pathlib import Path
from types import SimpleNamespace

import yaml
import xarray as xr

import premise.transport.transport as transport_module
from premise.transport import Transport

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
    assert captured["kwargs"] == {
        "cache": None,
        "index": None,
        "family": "ecoinvent",
        "biosphere_version": None,
    }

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

    assert captured["kwargs"] == {
        "cache": None,
        "index": provider_index,
        "family": "ecoinvent",
        "biosphere_version": None,
    }


def test_retained_uvek_vehicle_scales_its_reviewed_energy_without_a_role_alias():
    role = "passenger car, hybrid gasoline, medium"
    vehicle = {
        "name": "transport, passenger car, gasoline hybrid, Medium, EURO-6",
        "location": "WEU",
        "unit": "kilometer",
        "exchanges": [
            {
                "type": "technosphere",
                "name": "Fuel supply for gasoline vehicles",
                "product": "Fuel supply for gasoline vehicles",
                "unit": "kilogram",
                "amount": 0.1,
            },
            {
                "type": "technosphere",
                "name": "Fuel supply equipment",
                "product": "equipment",
                "unit": "kilogram",
                "amount": 0.2,
            },
        ],
    }
    transport = object.__new__(Transport)
    transport.family = "uvek"
    transport.vehicle_type = "car"
    transport.rev_map = {vehicle["name"]: role}
    transport.vehicle_fuel_map = {}
    transport.iam_data = SimpleNamespace(
        passenger_car_efficiencies=xr.DataArray([1], coords={"variables": [role]})
    )
    transport.find_iam_efficiency_change = lambda **kwargs: 2
    transport.write_log = lambda dataset: None
    adjusted = transport.adjust_transport_efficiency(vehicle)
    assert [exc["amount"] for exc in adjusted["exchanges"]] == [0.05, 0.2]


def test_transport_relink_scans_legacy_market_names_by_membership():
    matching = {
        "name": "old freight market",
        "product": "freight",
        "reference product": "freight",
        "input": ("native", "old-provider"),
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
    assert "input" not in matching
    assert matching["reference product"] == "transport, freight, lorry"
    assert skipped_by_dataset_unit["input"] == ("native", "old-provider")
    assert matching["product"] == "transport, freight, lorry"
    assert matching["location"] == "EUR"
    assert skipped_by_dataset_unit["name"] == "old freight market"


def test_remind_shipping_fleet_uses_transport_service_for_the_same_scope_as_energy():
    path = (
        Path(__file__).parents[1]
        / "premise/iam_variables_mapping/transport_sea_freight.yaml"
    )
    definitions = yaml.safe_load(path.read_text())
    for model in ("remind", "remind-eu"):
        for role, carrier in (
            ("ship, marine oil", "Fossil"),
            ("ship, biodiesel", "Biomass"),
            ("ship, ammonia", "Hydrogen"),
        ):
            service = definitions[role]["iam_aliases"][model]
            energy = definitions[role]["energy_use_aliases"][model]
            assert set(service) == {
                f"ES|Transport|Freight|Domestic Shipping|Liquids|{carrier}",
                f"ES|Transport|Bunkers|Freight|International Shipping|Liquids|{carrier}",
            }
            assert set(energy) == {name.replace("ES|", "FE|", 1) for name in service}
