"""An energy-intensity projection is not an emission-factor projection."""

from copy import deepcopy
from types import SimpleNamespace

import pytest
import xarray as xr

from premise.activity_maps import InventorySet
from premise.car_energy import apply_floor
from premise.inventory_store import compact_exchange_payload
from premise.transport import Transport
from premise.vehicle_emissions import fuel_proportional_emission


def emission(name, categories=("air", "urban air close to ground")):
    return dict(
        name=name,
        categories=categories,
        type="biosphere",
        unit="kilogram",
        amount=0.001,
        loc=0.001,
        scale=0.0001,
        **{"uncertainty type": 3},
    )


def vehicle(kind, compact=False):
    car = kind == "car"
    dataset = {
        "name": (
            "transport, passenger car, gasoline, Small, EURO-6"
            if car
            else "transport, freight, lorry, diesel, 40 metric ton"
        ),
        "location": "EUR",
        "unit": "kilometer" if car else "ton kilometer",
        "exchanges": [
            dict(name="service", type="production", amount=1),
            dict(
                name="market for petrol, low-sulfur" if car else "market for diesel",
                unit="kilogram",
                type="technosphere",
                amount=2 / 42.6 if car else 0.1,
            ),
            # Fuel-based equations in carculator_utils.inventory.
            emission("Carbon dioxide, fossil", ("air",)),
            emission("Carbon dioxide, non-fossil", ("air", "unspecified")),
            emission("Sulfur dioxide", ("air",)),
            emission("Methane, fossil", ("air", "unspecified")),
            # HBEFA distance/start/evaporation factors, including compartmented
            # methane, must not inherit a fuel-efficiency projection.
            *[
                emission(name)
                for name in (
                    "Nitrogen oxides",
                    "Particulates, < 2.5 um",
                    "Carbon monoxide, fossil",
                    "Methane, fossil",
                    "Methane, non-fossil",
                    "Ammonia",
                    "Dinitrogen monoxide",
                    "NMVOC, non-methane volatile organic compounds",
                    "Benzene",
                    "Formaldehyde",
                    "Benzo(a)pyrene",
                )
            ],
            emission("1,1,1,2-Tetrafluoroethane", ("air",)),
            emission("Copper", ("soil", "agricultural")),
            emission("Water", ("natural resource", "in water")),
            dict(
                name="treatment of tyre wear emissions, passenger car",
                type="technosphere",
                unit="kilogram",
                amount=0.002,
            ),
            dict(
                name="lorry production, diesel, 40 metric ton",
                product="truck",
                type="technosphere",
                unit="unit",
                amount=1e-7,
            ),
            dict(
                name="market for diesel engine",
                product="diesel engine",
                type="technosphere",
                unit="kilogram",
                amount=0.01,
            ),
        ],
    }
    if compact:
        dataset["exchanges"] = [
            compact_exchange_payload(e) for e in dataset["exchanges"]
        ]
    return dataset


def transformer(dataset, kind, factor):
    tr = object.__new__(Transport)
    tr.vehicle_type = kind
    tr.year, tr.model, tr.scenario = 2050, "remind", "SSP2-NPi"
    values = xr.DataArray([1], dims="variables", coords={"variables": ["vehicle"]})
    tr.iam_data = SimpleNamespace(
        passenger_car_efficiencies=values, road_freight_efficiencies=values
    )
    tr.rev_map = {dataset["name"]: "vehicle"}
    tr.vehicle_fuel_map = {"vehicle": [{"name": "diesel"}]}
    tr.find_iam_efficiency_change = lambda **kwargs: 1 / factor
    tr.write_log = lambda *args: None
    return tr


@pytest.mark.parametrize(
    "source_kind", ["direct intensity", "energy/service", "unavailable"]
)
def test_vehicle_records_the_regional_iam_efficiency_source(source_kind):
    dataset = vehicle("car")
    transform = transformer(dataset, "car", 1.0)
    transform.iam_data.passenger_car_efficiencies.attrs[
        "vehicle efficiency sources"
    ] = {
        "vehicle": {
            "intensity variable": "Energy intensity|Car",
            "intensity unit": "MJ/vehkm",
            "reference year": 2020,
            "by region": {"EUR": source_kind, "USA": "direct intensity"},
        }
    }
    transform.adjust_transport_efficiency(dataset)
    record = dataset["log parameters"]["IAM efficiency source"]
    assert record["kind"] == source_kind
    assert record["reference year"] == 2020
    assert record["intensity variable"] == (
        "Energy intensity|Car" if source_kind == "direct intensity" else None
    )


@pytest.mark.parametrize(
    "supplier, product",
    [
        (
            "petrol production, 5% ethanol by volume from biomass",
            "petrol, 5% ethanol by volume from biomass",
        ),
        ("Fuel supply for gasoline vehicles", "Fuel supply for gasoline vehicles"),
        (
            "xx Petrol, 5% vol. ethanol, from biomass, at service station",
            "xx Petrol, 5% vol. ethanol, from biomass, at service station",
        ),
    ],
)
def test_gasoline_two_wheeler_efficiency_scales_fuel_by_product(supplier, product):
    motorbike = "motorbike, gasoline, 11-35kW, EURO-5"
    dataset = {
        "name": f"transport, {motorbike}",
        "location": "EUR",
        "unit": "kilometer",
        "exchanges": [
            dict(
                name=motorbike,
                product=motorbike,
                type="technosphere",
                unit="unit",
                amount=0.001,
            ),
            dict(
                name=supplier,
                product=product,
                type="technosphere",
                unit="kilogram",
                amount=0.04,
            ),
            dict(
                name="lubricating oil",
                product="lubricating oil",
                type="technosphere",
                unit="kilogram",
                amount=0.002,
            ),
        ],
    }
    role = "motorcycle, 50-250cc, gasoline"
    transform = transformer(dataset, "two-wheeler", 0.8)
    transform.iam_data.two_wheelers_efficiencies = xr.DataArray(
        [1.25], dims="variables", coords={"variables": [role]}
    )
    transform.rev_map[dataset["name"]] = role
    transform.vehicle_fuel_map = {role: [{"name": "gasoline"}]}

    transform.adjust_transport_efficiency(dataset)

    assert [exchange["amount"] for exchange in dataset["exchanges"]] == pytest.approx(
        [0.001, 0.032, 0.002]
    )


def test_proxy_metadata_names_actual_series_without_transient_fields():
    dataset = vehicle("car")
    original_comment = dataset.get("comment")
    transform = transformer(dataset, "car", 1.0)
    source = {
        "intensity variable": "Energy intensity|Large Car|BEV",
        "intensity unit": "MJ/vehkm",
        "fallback intensity variable": "Energy intensity|Large Car and SUV|BEV",
        "fallback intensity unit": "MJ/vehkm",
        "reference year": 2020,
        "by region": {"EUR": "proxy intensity"},
    }
    transform.iam_data.passenger_car_efficiencies.attrs[
        "vehicle efficiency sources"
    ] = {"vehicle": source}
    for _ in range(2):
        transform.adjust_transport_efficiency(dataset)
        record = dataset["log parameters"]["IAM efficiency source"]
        assert record["kind"] == "proxy intensity"
        assert record["intensity variable"] == source["fallback intensity variable"]
        assert record["native intensity variable"] == source["intensity variable"]
        assert record["intensity unit"] == "MJ/vehkm"
        assert dataset.get("comment") == original_comment
    source["by region"]["EUR"] = "direct intensity"
    transform.adjust_transport_efficiency(dataset)
    assert (
        dataset["log parameters"]["IAM efficiency source"]["intensity variable"]
        == source["intensity variable"]
    )


@pytest.mark.parametrize("kind", ["car", "truck"])
@pytest.mark.parametrize("factor", [1.0, 0.8, 1.2])
@pytest.mark.parametrize("compact", [False, True])
def test_only_fuel_driven_flows_follow_iam_energy(kind, factor, compact):
    ds = vehicle(kind, compact)
    before = [deepcopy(dict(e)) for e in ds["exchanges"]]
    transformer(ds, kind, factor).adjust_transport_efficiency(ds)
    assert ds["exchanges"][1]["amount"] == pytest.approx(before[1]["amount"] * factor)
    # Deliberately specify the four expected flows independently of the selector.
    for i in range(2, 6):
        for field in ("amount", "loc", "scale"):
            assert ds["exchanges"][i][field] == pytest.approx(before[i][field] * factor)
    for i in [0, *range(6, len(before))]:
        assert dict(ds["exchanges"][i]) == before[i]


@pytest.mark.parametrize(
    "technology,size,plug_in",
    [
        *[
            (f"passenger car, plugin gasoline hybrid, {size}", size, True)
            for size in ("large", "medium", "mini", "medium SUV", "small", "van")
        ],
        ("passenger car, hybrid gasoline, medium", "medium", False),
    ],
)
@pytest.mark.parametrize("factor", [1.0, 0.8, 1.2])
@pytest.mark.parametrize("compact", [False, True])
def test_packaged_hybrid_fuel_mapping_scales_petrol_and_electricity(
    technology, size, plug_in, factor, compact
):
    """Use the real mappings: PHEVs must retain the same fuel/grid energy ratio."""
    ds = vehicle("car")
    label = "plugin gasoline hybrid" if plug_in else "gasoline hybrid"
    ds["name"] = f"transport, passenger car, {label}, {size.title()}, EURO-6"
    ds["exchanges"].append(
        dict(
            name="market group for electricity, low voltage",
            product="electricity, low voltage",
            unit="kilowatt hour",
            type="technosphere",
            amount=0.1 if plug_in else 0,
        )
    )
    # A fuel-labelled manufacturing input is never an operating fuel purchase.
    ds["exchanges"].append(
        dict(
            name="market for petrol engine",
            product="petrol engine",
            unit="kilogram",
            type="technosphere",
            amount=0.05,
        )
    )
    suppliers = [
        dict(
            name=e["name"],
            **{"reference product": e.get("product", e["name"])},
            unit=e["unit"],
            location="EUR",
            exchanges=[],
        )
        for e in ds["exchanges"]
        if e["type"] == "technosphere"
    ]
    suppliers.append(
        dict(
            name="market for gasoline",
            **{"reference product": "gasoline"},
            unit="kilogram",
            location="EUR",
            exchanges=[],
        )
    )
    if compact:
        ds["exchanges"] = [compact_exchange_payload(e) for e in ds["exchanges"]]
    before = [deepcopy(dict(e)) for e in ds["exchanges"]]
    transport = transformer(ds, "car", factor)
    transport.vehicle_fuel_map = {
        "vehicle": InventorySet(suppliers).generate_vehicle_fuel_map("car")[technology]
    }
    transport.adjust_transport_efficiency(ds)
    petrol = ds["exchanges"][1]["amount"]
    grid = ds["exchanges"][-2]["amount"]
    assert petrol * 42.6 == pytest.approx(2 * factor)
    assert grid == pytest.approx((0.1 if plug_in else 0) * factor)
    assert petrol * 42.6 + grid * 3.6 == pytest.approx(
        (2.36 if plug_in else 2) * factor
    )
    assert dict(ds["exchanges"][-1]) == before[-1]
    for i in range(6, len(before) - 2):
        assert dict(ds["exchanges"][i]) == before[i]


@pytest.mark.parametrize("compact", [False, True])
def test_floor_keeps_hbefa_factors_and_uses_final_fuel_demand(compact):
    ds = vehicle("car", compact)
    before = [deepcopy(dict(e)) for e in ds["exchanges"]]
    # 2 -> 0.8 MJ/km under IAM; existing floor then raises it to 0.852.
    transformer(ds, "car", 0.4).adjust_transport_efficiency(ds)
    assert ds["exchanges"][1]["amount"] * 42.6 == pytest.approx(0.852)
    for i in range(2, 6):
        assert ds["exchanges"][i]["amount"] == pytest.approx(0.001 * 0.852 / 2)
    for i in range(6, len(before)):
        assert dict(ds["exchanges"][i]) == before[i]
    assert apply_floor(ds) is None


@pytest.mark.parametrize("powertrain", ["battery electric", "plugin gasoline hybrid"])
def test_electrified_cars_use_the_same_physical_emission_rules(powertrain):
    ds = vehicle("car")
    ds["name"] = f"transport, passenger car, {powertrain}, Small"
    electricity = dict(
        name="market group for electricity, low voltage",
        type="technosphere",
        unit="kilowatt hour",
        amount=0.2,
    )
    ds["exchanges"].append(electricity)
    tr = transformer(ds, "car", 0.8)
    tr.vehicle_fuel_map = {"vehicle": [{"name": "petrol"}, {"name": "electricity"}]}
    before = [deepcopy(dict(e)) for e in ds["exchanges"]]
    tr.adjust_transport_efficiency(ds)
    assert electricity["amount"] == pytest.approx(0.16)
    assert ds["exchanges"][1]["amount"] == pytest.approx(before[1]["amount"] * 0.8)
    for i in range(6, len(before) - 1):
        assert dict(ds["exchanges"][i]) == before[i]


@pytest.mark.parametrize("family, expected_power", [("uvek", 0.16), ("ecoinvent", 0.2)])
def test_migrated_car_power_matches_reviewed_energy_product_and_unit(
    family, expected_power
):
    ds = vehicle("car")
    ds["name"] = "transport, passenger car, battery electric, Medium"
    power = dict(
        name="renamed European electricity supplier",
        product="electricity, low voltage",
        type="technosphere",
        unit="kilowatt hour",
        amount=0.2,
    )
    medium_voltage = {**power, "product": "electricity, medium voltage"}
    storage = {**power, "product": "electricity storage capacity"}
    ds["exchanges"] += [power, medium_voltage, storage]
    tr = transformer(ds, "car", 0.8)
    tr.family = family
    tr.vehicle_fuel_map = {
        "vehicle": [
            {
                "name": "Electricity, low voltage, at grid",
                "reference product": "Electricity, low voltage, at grid",
                "unit": "kilowatt hour",
            }
        ]
    }

    tr.adjust_transport_efficiency(ds)

    assert power["amount"] == pytest.approx(expected_power)
    assert medium_voltage["amount"] == storage["amount"] == 0.2


@pytest.mark.parametrize("categories", [("air",), ["air", "unspecified"], "air"])
def test_generic_air_leakage_is_distinct_from_combustion(categories):
    assert fuel_proportional_emission(emission("Methane, fossil", categories))
    assert not fuel_proportional_emission(emission("Methane, fossil"))


@pytest.mark.parametrize(
    "name", ["Carbon monoxide", "Sulfur dioxide", "Methane, fossil"]
)
def test_names_alone_do_not_establish_a_fuel_relationship(name):
    assert not fuel_proportional_emission(emission(name, ("water",)))
    assert not fuel_proportional_emission(emission(name, ()))
    assert not fuel_proportional_emission(
        dict(name=name, categories=("air",), type="technosphere")
    )


@pytest.mark.parametrize("kind", ["car", "truck"])
@pytest.mark.parametrize("factor", [-1, float("inf"), float("nan")])
def test_invalid_road_vehicle_scaling_fails_before_exchange_changes(kind, factor):
    ds = vehicle(kind)
    before = deepcopy(ds)
    with pytest.raises(ValueError, match="positive and finite"):
        transformer(ds, kind, factor).adjust_transport_efficiency(ds)
    assert ds == before
