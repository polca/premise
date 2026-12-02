# content of test_electricity.py
import copy
import math
import os
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import xarray as xr

from premise.data_collection import IAMDataCollection
import premise.electricity.electricity as electricity_module
from premise.electricity import Electricity, _CoalPowerPlantData
from premise.electricity.electricity import (
    _reference_capacity_from_infrastructure_exchange,
    power_plant_reference_capacity_kw,
)
from premise.filesystem_constants import DATA_DIR

LHV_FUELS = DATA_DIR / "fuels_lower_heating_value.txt"


@pytest.mark.parametrize("year,expected", [(2020, 30), (2030, 50), (2040, 70)])
@pytest.mark.parametrize("variables", [["solar", "wind"], ["wind", "solar"]])
def test_market_production_sums_all_selected_technologies(year, expected, variables):
    data = xr.DataArray(
        [[[10, 30], [20, 40]]],
        dims=("region", "variables", "year"),
        coords={"region": ["R1"], "variables": ["solar", "wind"], "year": [2020, 2040]},
    )
    assert (
        electricity_module.select_or_interpolate(
            data, year, region="R1", variables=variables
        )
        == expected
    )


def test_supplier_pruning_never_drops_an_entire_technology():
    first = {"name": "first"}
    second = {"name": "second"}

    retained = Electricity.prune_and_normalize_suppliers(
        [(first, 0.0004), (second, 0.0006)]
    )

    assert retained == [(second, 1.0)]


def test_supplier_pruning_renormalizes_retained_providers():
    retained = Electricity.prune_and_normalize_suppliers(
        [({"name": "first"}, 0.2), ({"name": "second"}, 0.8)]
    )

    assert sum(share for _, share in retained) == pytest.approx(1.0)


def test_consequential_msw_map_uses_electricity_conversion_provider():
    valid = {
        "name": (
            "electricity, from municipal waste incineration to generic market "
            "for electricity, medium voltage"
        ),
        "reference product": "electricity, medium voltage",
        "unit": "kilowatt hour",
    }
    treatment = {
        "name": "treatment of municipal solid waste, municipal incineration",
        "reference product": "municipal solid waste",
        "unit": "kilogram",
    }
    electricity = object.__new__(Electricity)
    electricity.system_model = "consequential"
    electricity.database = [treatment, valid]
    electricity.powerplant_map = {"Biomass MSW": [treatment]}

    electricity.complete_consequential_powerplant_map()

    assert electricity.powerplant_map["Biomass MSW"] == [treatment, valid]


@pytest.mark.parametrize(
    "name,expected",
    [
        ("market for gas power plant, 100MW electrical", 100_000),
        ("market for photovoltaic plant, 570kWp", 570),
        ("market for wind power plant, 800kW, fixed parts", 800),
        ("market for wind power plant, 1-3MW turbine", 2_000),
        ("market for wind power plant, >3MW turbine", None),
        ("market for wind power plant, 3MW turbine, 5MW heat output", None),
        ("market for hydropower plant, reservoir, alpine region", None),
    ],
)
def test_power_plant_reference_capacity_from_product_name(name, expected):
    assert power_plant_reference_capacity_kw(name) == expected


@pytest.mark.parametrize(
    "comment,expected",
    [
        (
            "The sample includes Donaukraftwerk Greifenstein (Brux 1983; max. Leistung 237 MW).",
            237_000,
        ),
        ("This gas power plant has a net capacity of 250 MWe.", 250_000),
        (
            "A representative sample of 42 run-of-river power plants combine for 13,787 MW.",
            13_787_000,
        ),
        (
            "A sample of 52 reservoir power plants has an annual gross production output of 17.8 TWh and an installed capacity of 9,130 MW.",
            9_130_000,
        ),
        (
            "The inventory is based on a sample of 20 reservoir power plants that total 22583 MW.",
            22_583_000,
        ),
        ("The plant class covers capacities from 100 MW to 500 MW.", None),
        ("The dust collector connects to a furnace with capacity between 500 and 1000 kW.", None),
        (
            "Based on reference plants of 100 MW and 500 MW with a share of 30 % and 70 %, respectively.",
            380_000,
        ),
        (
            "Reference plants of 500 MW and 100 MW have a share of 30 % and 70 %, respectively.",
            220_000,
        ),
        (
            "Reference plants of 100 MW and 500 MW have a share of 30 % and 70 %.",
            None,
        ),
    ],
)
def test_power_plant_reference_capacity_from_comment(comment, expected):
    assert power_plant_reference_capacity_kw("generic power plant", comment) == expected


def test_run_of_river_uses_greifenstein_reference_capacity():
    comment = (
        "The sample includes Donaukraftwerk Greifenstein "
        "(Brux 1983; max. Leistung 237 MW)."
    )
    assert power_plant_reference_capacity_kw(
        "market for hydropower plant, run-of-river", comment
    ) == 237_000


def test_run_of_river_row_copy_uses_swiss_fleet_capacity():
    comment = (
        "Only a representative sample of 5 run-of-river power plants in "
        "Switzerland and Austria is used for calculating the inputs. "
        "The data have been directly applied to preliminary describe "
        "plant-mixes in other countries."
    )
    assert power_plant_reference_capacity_kw(
        "hydropower plant construction, run-of-river", comment
    ) == 3_570_000


def test_run_of_river_swiss_fleet_uses_aggregate_capacity():
    comment = (
        "The determined specific data was then related to the entire power plant "
        "park of Switzerland with an annual net electricity output of 15484 GWh/a. "
        "Donaukraftwerk Greifenstein (Brux 1983; max. Leistung 237 MW)."
    )
    assert power_plant_reference_capacity_kw(
        "hydropower plant construction, run-of-river", comment
    ) == 3_570_000


def test_alpine_reservoir_row_copy_uses_aggregate_capacity():
    comment = (
        "This study addresses Swiss dams only. The data have been directly "
        "applied to preliminary describe dam-mixes in the alpine region."
    )
    assert power_plant_reference_capacity_kw(
        "hydropower plant construction, reservoir, alpine region", comment
    ) == 9_130_000


def test_power_plant_reference_capacity_uses_supplier_mix_for_market():
    market = {
        "name": "market for sample power plant",
        "reference product": "sample power plant",
        "location": "GLO",
        "unit": "unit",
        "comment": "A market mix of 100 MW and 500 MW with shares of 30 % and 70 %, respectively.",
        "exchanges": [
            {"type": "production", "product": "sample power plant", "unit": "unit", "amount": 1.0},
            {"type": "technosphere", "name": "sample power plant construction, 100MW", "product": "sample power plant", "location": "GLO", "unit": "unit", "amount": 0.25},
            {"type": "technosphere", "name": "sample power plant construction, 500MW", "product": "sample power plant", "location": "GLO", "unit": "unit", "amount": 0.75},
        ],
    }
    exchange = {
        "type": "technosphere",
        "name": market["name"],
        "product": market["reference product"],
        "location": "GLO",
        "unit": "unit",
    }

    capacity, basis = _reference_capacity_from_infrastructure_exchange(
        exchange, [market]
    )

    assert capacity == pytest.approx(400_000)
    assert basis == "supplier-share-weighted market capacity"


@pytest.mark.parametrize(
    "generation_ej, expected_load_factor",
    [
        (1.5768, 0.5),
        (3.1536, 1.0),
        (3.46896, 1.0),
        (0.0, None),
        (-1.5768, None),
        (float("nan"), None),
    ],
    ids=["normal", "full", "capped", "zero", "negative", "nonfinite"],
)
def test_remind_power_plant_infrastructure_uses_lifetime_generation(
    generation_ej, expected_load_factor
):
    technology = "Gas CC"

    def iam_data(value, unit):
        return xr.DataArray(
            [[[value]]],
            dims=("region", "variables", "year"),
            coords={"region": ["World"], "variables": [technology], "year": [2050]},
            attrs={"unit": {technology: unit}},
        )

    plant_amount = 1e-11
    dataset = {
        "name": "electricity production, natural gas, combined cycle power plant",
        "reference product": "electricity, high voltage",
        "location": "GLO",
        "unit": "kilowatt hour",
        "exchanges": [
            {
                "name": "electricity production, natural gas, combined cycle power plant",
                "product": "electricity, high voltage",
                "unit": "kilowatt hour",
                "amount": 1.0,
                "type": "production",
            },
            {
                "name": "market for gas power plant, combined cycle, 400MW electrical",
                "product": "gas power plant, combined cycle, 400MW electrical",
                "unit": "unit",
                "amount": plant_amount,
                "type": "technosphere",
            },
        ],
    }
    electricity = Electricity.__new__(Electricity)
    electricity.model = "remind"
    electricity.year = 2050
    electricity.iam_data = SimpleNamespace(
        electricity_generation=iam_data(generation_ej, "EJ/yr"),
        electricity_capacity=iam_data(100, "GW"),
        electricity_technology_lifetimes=iam_data(40, "years"),
    )
    electricity.geo = SimpleNamespace(
        ecoinvent_to_iam_location=lambda location: "World"
    )
    electricity.database = []
    electricity.powerplant_map = {technology: [dataset]}
    logs = []
    electricity.write_log = lambda **kwargs: logs.append(kwargs)

    electricity.update_power_plant_infrastructure()

    exchange = dataset["exchanges"][1]
    parameters = dataset["log parameters"]
    if expected_load_factor is None:
        assert exchange["amount"] == plant_amount
        assert "calculated electricity load factor" not in parameters
        assert not logs
        return

    expected_amount = 1 / (400_000 * expected_load_factor * 8760 * 40)
    assert exchange["amount"] == pytest.approx(expected_amount, abs=0)
    assert parameters["calculated electricity load factor"] == pytest.approx(
        expected_load_factor
    )
    assert parameters["REMIND electricity plant lifetime"] == pytest.approx(40)
    assert parameters["REMIND electricity plant lifetime unit"] == "years"
    assert parameters["electricity infrastructure exchanges"][0]["reference_capacity_kW"] == 400_000
    assert logs == [{"dataset": dataset, "status": "updated"}]


@pytest.mark.parametrize(
    "suffix,product,capacity_labels,source_yields",
    [
        (", commercial", "electricity, medium voltage", ("250 kWp", "10 MW"), (924, 980)),
        (", domestic", "electricity, low voltage", ("10 kWp", "10 kWp"), (924, 647)),
        (", residential", "electricity, low voltage", ("10 kWp", "10 kWp"), (924, 647)),
        ("", "electricity, low voltage", ("10 kWp", "10 MW"), (924, 980)),
        (
            ", production mix",
            "electricity, photovoltaic, at plant",
            ("10 kWp", "10 MW"),
            (924, 980),
        ),
    ],
)
def test_remind_national_pv_adapter_preserves_country_supplier_shares(
    suffix, product, capacity_labels, source_yields
):
    technology = "Solar PV Centralized"

    def iam_data(value, unit):
        return xr.DataArray(
            [[[value]]],
            dims=("region", "variables", "year"),
            coords={"region": ["World"], "variables": [technology], "year": [2050]},
            attrs={"unit": {technology: unit}},
        )

    shares = (0.7, 0.3)
    capacity_by_label = {"250 kWp": 250, "10 kWp": 10, "10 MW": 10_000}
    mounting_by_yield = {924: "flat-roof", 647: "facade", 980: "ground-mounted"}
    capacities = tuple(capacity_by_label[label] for label in capacity_labels)
    mountings = tuple(mounting_by_yield[value] for value in source_yields)
    source_lifetime = 30
    infrastructure = []
    for share, capacity, source_yield, capacity_label, mounting in zip(
        shares, capacities, source_yields, capacity_labels, mountings
    ):
        infrastructure.append(
            {
                "name": (
                    "photovoltaic installation construction, "
                    f"{capacity_label}, {mounting}, single-crystalline silicon"
                ),
                "product": f"photovoltaic installation, {capacity_label}",
                "location": "GLO",
                "unit": "unit",
                "amount": share / (capacity * source_yield * source_lifetime),
                "type": "technosphere",
            }
        )
    dataset = {
        "name": "electricity production, photovoltaic" + suffix,
        "reference product": product,
        "location": "CH",
        "unit": "kilowatt hour",
        "pv mix origin": "reported national mix",
        "pv yield origin": "reported national yield",
        "pv lifetime years": source_lifetime,
        "exchanges": [
            {
                "name": "electricity production, photovoltaic" + suffix,
                "product": product,
                "location": "CH",
                "unit": "kilowatt hour",
                "amount": 1.0,
                "type": "production",
            },
            *infrastructure,
        ],
    }
    electricity = Electricity.__new__(Electricity)
    electricity.model = "remind"
    electricity.year = 2050
    electricity.iam_data = SimpleNamespace(
        regions=["World"],
        electricity_generation=iam_data(1.5768, "EJ/yr"),
        electricity_capacity=iam_data(100, "GW"),
        electricity_technology_lifetimes=iam_data(40, "years"),
    )
    electricity.ecoinvent_to_iam_loc = {"CH": "World"}
    electricity.geo = SimpleNamespace(
        ecoinvent_to_iam_location=lambda location: "World"
    )
    electricity.database = [dataset]
    electricity.powerplant_map = {
        technology: [dataset] if suffix == ", commercial" else []
    }
    electricity.write_log = lambda **kwargs: None

    electricity.update_power_plant_infrastructure()

    iam_load_factor = 0.5
    for exchange, share, capacity in zip(infrastructure, shares, capacities):
        expected = share / (capacity * iam_load_factor * 8760 * 40)
        assert exchange["amount"] == pytest.approx(expected, rel=1e-12, abs=0)
    records = dataset["log parameters"]["electricity infrastructure exchanges"]
    assert [record["PV electricity share"] for record in records] == pytest.approx(
        shares
    )
    assert dataset["log parameters"]["electricity infrastructure exchange audit"] == (
        "updated national PV installation exchanges while preserving supplier shares"
    )


def test_texas_oil_chp_correction_uses_companion_combustion_factor():
    def activity(name, product, fuel, combustion, treatment):
        return {
            "name": name,
            "location": "US-TRE",
            "reference product": product,
            "exchanges": [
                {
                    "name": "heavy fuel oil",
                    "product": "heavy fuel oil",
                    "amount": fuel,
                    "unit": "kilogram",
                    "type": "technosphere",
                },
                {
                    "name": "Carbon dioxide, fossil",
                    "amount": treatment,
                    "unit": "kilogram",
                    "type": "biosphere",
                },
                {
                    "name": "Carbon dioxide, fossil",
                    "amount": combustion,
                    "unit": "kilogram",
                    "type": "biosphere",
                },
            ],
        }

    reference = activity(
        "electricity production, oil", "electricity, high voltage", 0.3, 0.96, 0.008
    )
    chp_power = activity(
        "heat and power co-generation, oil", "electricity, high voltage",
        0.22, 0.871, 0.006,
    )
    chp_heat = activity(
        "heat and power co-generation, oil",
        "heat, district or industrial, other than natural gas",
        0.011, 0.044, 0.0003,
    )
    electricity = Electricity.__new__(Electricity)
    electricity.version = "3.12"
    electricity.system_model = "cutoff"
    electricity.database = [reference, chp_power, chp_heat]
    electricity.write_log = lambda **kwargs: None

    electricity.correct_texas_oil_chp_combustion_co2()
    electricity.correct_texas_oil_chp_combustion_co2()

    assert chp_power["exchanges"][2]["amount"] == pytest.approx(.22 * 3.2)
    assert chp_heat["exchanges"][2]["amount"] == pytest.approx(.011 * 3.2)
    assert chp_power["exchanges"][1]["amount"] == .006
    assert chp_heat["exchanges"][1]["amount"] == .0003
    assert reference["exchanges"][2]["amount"] == .96
    assert chp_power["log parameters"]["Texas oil combustion CO2 reference"] == (
        "electricity production, oil | electricity, high voltage | US-TRE"
    )


def test_peru_oil_correction_uses_distillate_factor_once():
    original = 0.871561877768164
    diesel = {
        "name": "diesel", "amount": 0.246942532034313, "unit": "kilogram",
        "type": "technosphere",
    }
    combustion = {
        "name": "Carbon dioxide, fossil", "amount": original, "unit": "kilogram",
        "type": "biosphere",
    }
    power = {
        "name": "electricity production, oil", "location": "PE",
        "reference product": "electricity, high voltage",
        "exchanges": [diesel, combustion],
    }
    electricity = Electricity.__new__(Electricity)
    electricity.version = "3.12"
    electricity.system_model = "cutoff"
    electricity.database = [power]
    electricity.write_log = lambda **kwargs: None

    electricity.correct_peru_oil_power_combustion_co2()
    electricity.correct_peru_oil_power_combustion_co2()

    assert combustion["amount"] == pytest.approx(original * 22_300 / 25_000)
    assert diesel["amount"] == 0.246942532034313


def test_remind_coal_pc_capacity_subtracts_igg_and_chp():
    technology = "Coal PC"

    def iam_data(variables, values, unit):
        return xr.DataArray(
            np.asarray(values, dtype=float).reshape(1, len(variables), 1),
            dims=("region", "variables", "year"),
            coords={"region": ["World"], "variables": variables, "year": [2050]},
            attrs={"unit": dict.fromkeys(variables, unit)},
        )

    dataset = {
        "name": "electricity production, hard coal",
        "reference product": "electricity, high voltage",
        "location": "GLO",
        "unit": "kilowatt hour",
        "exchanges": [
            {
                "name": "electricity production, hard coal",
                "product": "electricity, high voltage",
                "unit": "kilowatt hour",
                "amount": 1.0,
                "type": "production",
            },
            {
                "name": "market for gas power plant, 100MW electrical",
                "product": "gas power plant, 100MW electrical",
                "unit": "unit",
                "amount": 1e-11,
                "type": "technosphere",
            },
        ],
    }
    electricity = Electricity.__new__(Electricity)
    electricity.model = "remind"
    electricity.year = 2050
    electricity.iam_data = SimpleNamespace(
        electricity_generation=iam_data([technology], [1.5768], "EJ/yr"),
        electricity_capacity=iam_data(
            ["Coal PC", "Coal IGCC", "Coal CHP"], [200, 50, 10], "GW"
        ),
        electricity_technology_lifetimes=iam_data([technology], [40], "years"),
    )
    electricity.geo = SimpleNamespace(
        ecoinvent_to_iam_location=lambda location: "World"
    )
    electricity.database = []
    electricity.powerplant_map = {technology: [dataset]}
    electricity.write_log = lambda **kwargs: None

    electricity.update_power_plant_infrastructure()

    generation_kwh = 1.5768e18 / 3.6e6
    load_factor = generation_kwh / (140e6 * 8760)
    assert dataset["exchanges"][1]["amount"] == pytest.approx(
        1 / (100_000 * load_factor * 8760 * 40)
    )
    assert dataset["log parameters"]["calculated electricity load factor"] == pytest.approx(
        load_factor
    )
    assert dataset["log parameters"][
        "REMIND electricity capacity subtracted technologies"
    ] == ["Coal IGCC", "Coal CHP"]


def test_remind_biomass_igcc_capacity_subtracts_chp():
    technology = "Biomass IGCC"

    def iam_data(variables, values, unit):
        return xr.DataArray(
            np.asarray(values, dtype=float).reshape(1, len(variables), 1),
            dims=("region", "variables", "year"),
            coords={"region": ["World"], "variables": variables, "year": [2050]},
            attrs={"unit": dict.fromkeys(variables, unit)},
        )

    dataset = {
        "name": "electricity production, at biomass-fired IGCC power plant",
        "reference product": "electricity, high voltage",
        "location": "GLO",
        "unit": "kilowatt hour",
        "exchanges": [
            {
                "name": "electricity production, at biomass-fired IGCC power plant",
                "product": "electricity, high voltage",
                "unit": "kilowatt hour",
                "amount": 1.0,
                "type": "production",
            },
            {
                "name": "market for gas power plant, 100MW electrical",
                "product": "gas power plant, 100MW electrical",
                "unit": "unit",
                "amount": 1e-11,
                "type": "technosphere",
            },
        ],
    }
    electricity = Electricity.__new__(Electricity)
    electricity.model = "remind"
    electricity.year = 2050
    electricity.iam_data = SimpleNamespace(
        electricity_generation=iam_data([technology], [0.5725767], "EJ/yr"),
        electricity_capacity=iam_data(
            ["Biomass IGCC", "Biomass CHP"], [100, 30], "GW"
        ),
        electricity_technology_lifetimes=iam_data([technology], [40], "years"),
    )
    electricity.geo = SimpleNamespace(
        ecoinvent_to_iam_location=lambda location: "World"
    )
    electricity.database = []
    electricity.powerplant_map = {technology: [dataset]}
    electricity.write_log = lambda **kwargs: None

    electricity.update_power_plant_infrastructure()

    generation_kwh = 0.5725767e18 / 3.6e6
    load_factor = generation_kwh / (70e6 * 8760)
    assert dataset["exchanges"][1]["amount"] == pytest.approx(
        1 / (100_000 * load_factor * 8760 * 40)
    )
    assert dataset["log parameters"]["calculated electricity load factor"] == pytest.approx(
        load_factor
    )
    assert dataset["log parameters"][
        "REMIND electricity capacity subtracted technologies"
    ] == ["Biomass CHP"]


@pytest.mark.parametrize("version", ["3.11", "3.12"])
def test_biomass_chp_scales_components_on_orc_electrical_capacity(version):
    technology = "Biomass CHP"

    def iam_data(value, unit):
        return xr.DataArray(
            [[[value]]],
            dims=("region", "variables", "year"),
            coords={"region": ["World"], "variables": [technology], "year": [2050]},
            attrs={"unit": {technology: unit}},
        )

    dataset = {
        "name": "heat and power co-generation, wood chips, 6667 kW",
        "reference product": "electricity, high voltage",
        "location": "GLO",
        "unit": "kilowatt hour",
        "exchanges": [
            {
                "name": "electricity production",
                "product": "electricity, high voltage",
                "unit": "kilowatt hour",
                "amount": 1.0,
                "type": "production",
            },
            {
                "name": "market for dust collector, electrostatic precipitator",
                "product": "dust collector, electrostatic precipitator",
                "location": "GLO",
                "unit": "unit",
                "amount": 2e-11,
                "type": "technosphere",
            },
            {
                "name": "market for furnace, wood chips, with silo, 5000kW",
                "product": "furnace, wood chips, with silo, 5000kW",
                "location": "GLO",
                "unit": "unit",
                "amount": 4e-11,
                "type": "technosphere",
            },
            {
                "name": "market for heat and power co-generation unit, organic Rankine cycle, 1000kW electrical",
                "product": "heat and power co-generation unit, organic Rankine cycle, 1000kW electrical",
                "location": "GLO",
                "unit": "unit",
                "amount": 2e-11,
                "type": "technosphere",
            },
        ],
    }
    electricity = Electricity.__new__(Electricity)
    electricity.model = "remind"
    electricity.version = version
    electricity.year = 2050
    electricity.iam_data = SimpleNamespace(
        electricity_generation=iam_data(1.5768, "EJ/yr"),
        electricity_capacity=iam_data(100, "GW"),
        electricity_technology_lifetimes=iam_data(40, "years"),
    )
    electricity.geo = SimpleNamespace(
        ecoinvent_to_iam_location=lambda location: "World"
    )
    electricity.database = []
    electricity.powerplant_map = {technology: [dataset]}
    electricity.write_log = lambda **kwargs: None

    electricity.update_power_plant_infrastructure()

    hours = 0.5 * 8760 * 40
    base = 2e-11 * 80_004 / hours if version == "3.12" else 1 / (1_000 * hours)
    assert dataset["exchanges"][1]["amount"] == pytest.approx(base, abs=0)
    assert dataset["exchanges"][2]["amount"] == pytest.approx(2 * base, abs=0)
    assert dataset["exchanges"][3]["amount"] == pytest.approx(base, abs=0)
    records = dataset["log parameters"]["electricity infrastructure exchanges"]
    assert [record["provider_capacity_kW"] for record in records] == [None, 5_000, 1_000]
    assert {record["reference_capacity_kW"] for record in records} == {1_000}
    assert dataset["log parameters"]["electricity infrastructure exchange audit"] == (
        "updated CHP components using shared ORC electrical capacity"
    )


def test_remind_power_plant_infrastructure_reuses_shared_gas_turbine_alias():
    technology = "Gas OC"

    def iam_data(value, unit):
        return xr.DataArray(
            [[[value]]],
            dims=("region", "variables", "year"),
            coords={"region": ["World"], "variables": ["Gas ST"], "year": [2050]},
            attrs={"unit": {"Gas ST": unit}},
        )

    dataset = {
        "name": "electricity production, natural gas, conventional power plant",
        "reference product": "electricity, high voltage",
        "location": "GLO",
        "unit": "kilowatt hour",
        "exchanges": [
            {
                "name": "electricity production, natural gas, conventional power plant",
                "product": "electricity, high voltage",
                "unit": "kilowatt hour",
                "amount": 1.0,
                "type": "production",
            },
            {
                "name": "market for gas power plant, 100MW electrical",
                "product": "gas power plant, 100MW electrical",
                "location": "GLO",
                "unit": "unit",
                "amount": 1e-10,
                "type": "technosphere",
            },
        ],
    }
    electricity = Electricity.__new__(Electricity)
    electricity.model = "remind"
    electricity.year = 2050
    electricity.iam_data = SimpleNamespace(
        electricity_generation=iam_data(0.3942, "EJ/yr"),
        electricity_capacity=iam_data(25, "GW"),
        electricity_technology_lifetimes=iam_data(40, "years"),
    )
    electricity.geo = SimpleNamespace(
        ecoinvent_to_iam_location=lambda location: "World"
    )
    electricity.database = []
    electricity.powerplant_map = {technology: [dataset]}
    electricity.write_log = lambda **kwargs: None

    electricity.update_power_plant_infrastructure()

    assert dataset["log parameters"]["calculated electricity load factor"] == pytest.approx(0.5)
    assert dataset["exchanges"][1]["amount"] == pytest.approx(
        1 / (100_000 * 0.5 * 8760 * 40)
    )


def test_remind_power_plant_infrastructure_skips_unknown_reference_capacity():
    technology = "Gas CC"
    data = xr.DataArray(
        [[[1.5768]]],
        dims=("region", "variables", "year"),
        coords={"region": ["World"], "variables": [technology], "year": [2050]},
        attrs={"unit": {technology: "EJ/yr"}},
    )
    dataset = {
        "name": "electricity production, natural gas, combined cycle power plant",
        "reference product": "electricity, high voltage",
        "location": "GLO",
        "unit": "kilowatt hour",
        "exchanges": [
            {
                "name": "electricity production, natural gas, combined cycle power plant",
                "product": "electricity, high voltage",
                "unit": "kilowatt hour",
                "amount": 1.0,
                "type": "production",
            },
            {
                "name": "market for gas power plant",
                "product": "gas power plant",
                "unit": "unit",
                "amount": 1e-11,
                "type": "technosphere",
            },
        ],
    }
    electricity = Electricity.__new__(Electricity)
    electricity.model = "remind"
    electricity.year = 2050
    electricity.iam_data = SimpleNamespace(
        electricity_generation=data,
        electricity_capacity=xr.DataArray(
            [[[100]]],
            dims=("region", "variables", "year"),
            coords={"region": ["World"], "variables": [technology], "year": [2050]},
            attrs={"unit": {technology: "GW"}},
        ),
        electricity_technology_lifetimes=xr.DataArray(
            [[[40]]],
            dims=("region", "variables", "year"),
            coords={"region": ["World"], "variables": [technology], "year": [2050]},
            attrs={"unit": {technology: "years"}},
        ),
    )
    electricity.geo = SimpleNamespace(
        ecoinvent_to_iam_location=lambda location: "World"
    )
    electricity.database = []
    electricity.powerplant_map = {technology: [dataset]}
    electricity.write_log = lambda **kwargs: None

    electricity.update_power_plant_infrastructure()

    assert dataset["exchanges"][1]["amount"] == 1e-11
    parameters = dataset["log parameters"]
    assert parameters["calculated electricity load factor"] == pytest.approx(0.5)
    assert parameters["REMIND electricity plant lifetime"] == pytest.approx(40)
    assert parameters["electricity infrastructure exchange audit"] == "some exchanges need capacity review"
    assert parameters["electricity infrastructure exchanges"][0]["reference_capacity_kW"] is None


def test_remind_power_plant_infrastructure_flags_missing_exchange():
    technology = "Gas CC"
    dataset = {
        "name": "electricity production, natural gas, combined cycle power plant",
        "reference product": "electricity, high voltage",
        "location": "GLO",
        "unit": "kilowatt hour",
        "exchanges": [
            {
                "name": "electricity production, natural gas, combined cycle power plant",
                "product": "electricity, high voltage",
                "unit": "kilowatt hour",
                "amount": 1.0,
                "type": "production",
            }
        ],
    }
    electricity = Electricity.__new__(Electricity)
    electricity.model = "remind"
    electricity.year = 2050
    electricity.iam_data = SimpleNamespace()
    electricity.database = []
    electricity.powerplant_map = {technology: [dataset]}
    electricity.update_power_plant_infrastructure()

    assert dataset["log parameters"]["electricity infrastructure exchange audit"] == (
        "no matching unit-based infrastructure exchange"
    )
    assert dataset["log parameters"]["electricity infrastructure exchanges"] == []


@pytest.mark.parametrize("system_model", ["cutoff", "consequential"])
@pytest.mark.parametrize(
    "model,technology,expected_proxies",
    [("image", "Coal PC", 0), ("tiam-ucl", "Coal USC", 2)],
)
def test_missing_power_plants_follow_scenario_technology_scope(
    monkeypatch, system_model, model, technology, expected_proxies
):
    proxy = electricity_module.load_electricity_variables()["Coal USC"]["proxy"]
    original = {
        "name": proxy["name"],
        "reference product": proxy["reference product"],
        "location": "ZA",
        "unit": "kilowatt hour",
        "parameters": {"efficiency": 0.45},
        "exchanges": [
            {
                "name": proxy["name"],
                "product": proxy["reference product"],
                "unit": "kilowatt hour",
                "amount": 1.0,
                "type": "production",
                "input": ("source", "plant"),
            }
        ],
    }
    source = copy.deepcopy(original)
    electricity = object.__new__(Electricity)
    electricity.model = model
    electricity.system_model = system_model
    electricity.database = [original]
    # The represented technology only produces in the future. Market windows
    # extending beyond the current year must still be able to use its proxies.
    electricity.year = 2020
    electricity.iam_data = SimpleNamespace(
        electricity_mix=xr.DataArray(
            [[[0.0, 1.0]]],
            dims=("region", "variables", "year"),
            coords={
                "region": ["World"],
                "variables": [technology],
                "year": [2020, 2050],
            },
        )
    )
    electricity.powerplant_fuels_map = {"Coal USC": []}
    electricity.fuels_specs = {}
    electricity.fuel_map_reverse = {}
    indexed = []
    electricity.add_to_index = indexed.append
    completed = []
    electricity.complete_consequential_powerplant_map = lambda: completed.append(True)

    def fetch_proxies(*, datasets):
        regional = copy.deepcopy(datasets[0])
        regional["location"] = "World"
        return {"World": regional}

    electricity.fetch_proxies = fetch_proxies
    monkeypatch.setattr(
        electricity_module, "find_fuel_efficiency", lambda **kwargs: 0.45
    )

    class Mapping:
        def __init__(self, database, model):
            self.database = database

        def generate_powerplant_map(self):
            return {technology: self.database}

    monkeypatch.setattr(electricity_module, "InventorySet", Mapping)

    electricity.create_missing_power_plant_datasets()

    assert original == source
    assert len(electricity.database) == 1 + expected_proxies
    assert completed == [True]
    assert electricity.powerplant_map == {technology: electricity.database}
    assert electricity.powerplant_map_rev[original["name"]] == technology
    assert len(indexed) == expected_proxies // 2
    for dataset in electricity.database[1:]:
        assert dataset["name"] == proxy["new name"]
        assert dataset["exchanges"][0]["name"] == proxy["new name"]
        assert "input" not in dataset["exchanges"][0]
        assert "parameters" not in dataset


def test_coal_power_plant_data_caches_selections_and_emission_factors():
    data = xr.DataArray(
        np.array([[[[100.0, 2.0, 0.4]]]]),
        dims=("country", "fuel", "CHP", "variable"),
        coords={
            "country": ["CH"],
            "fuel": ["Anthracite coal"],
            "CHP": [False],
            "variable": ["generation", "SO2", "efficiency"],
        },
    )

    class CountingData:
        def __init__(self, array):
            self.array = array
            self.country = array.country
            self.selections = 0

        def sel(self, **kwargs):
            self.selections += 1
            return self.array.sel(**kwargs)

    counting_data = CountingData(data)
    coal_data = _CoalPowerPlantData(counting_data)

    assert coal_data.contains_country("CH")
    assert not coal_data.contains_country("FR")
    assert coal_data.value("CH", "Anthracite coal", False, "efficiency") == 0.4
    assert coal_data.value("CH", "Anthracite coal", False, "efficiency") == 0.4
    assert coal_data.emission_factor("CH", "Anthracite coal", False, "SO2") == 2e-5
    assert coal_data.emission_factor("CH", "Anthracite coal", False, "SO2") == 2e-5
    assert counting_data.selections == 3


def test_electricity_efficiency_reuses_technology_region_change(monkeypatch):
    efficiencies = xr.DataArray(
        [[[1.1]]],
        dims=("region", "variables", "year"),
        coords={"region": ["World"], "variables": ["Coal PC"], "year": [2050]},
    )
    datasets = [
        {
            "name": f"coal power plant {index}",
            "reference product": "electricity",
            "location": "GLO",
            "unit": "kilowatt hour",
            "exchanges": [],
        }
        for index in range(2)
    ]
    electricity = Electricity.__new__(Electricity)
    electricity.iam_data = SimpleNamespace(
        electricity_technology_efficiencies=efficiencies,
        electricity_mix=efficiencies,
    )
    electricity.powerplant_map = {"Coal PC": datasets}
    electricity.powerplant_fuels_map = {"Coal PC": []}
    electricity.get_iam_mapping = lambda **kwargs: {"Coal PC": {"fuel filters": []}}
    electricity.is_in_index = lambda dataset: True
    electricity.geo = SimpleNamespace(
        ecoinvent_to_iam_location=lambda location: "World"
    )
    electricity.use_absolute_efficiency = False
    electricity.fuels_specs = {}
    electricity.fuel_map_reverse = {}
    electricity.powerplant_min_efficiency = {}
    electricity.powerplant_max_efficiency = {}
    electricity.update_ecoinvent_efficiency_parameter = lambda *args: None
    electricity.write_log = lambda **kwargs: None
    calls = []

    def efficiency_change(**kwargs):
        calls.append((kwargs["variable"], kwargs["location"]))
        return 1.1

    electricity.find_iam_efficiency_change = efficiency_change
    monkeypatch.setattr(
        electricity_module, "find_fuel_efficiency", lambda **kwargs: 0.5
    )
    monkeypatch.setattr(electricity_module, "rescale_exchanges", lambda *args: None)

    electricity.update_electricity_efficiency()

    assert calls == [("Coal PC", "World")]
    assert all(
        dataset["log parameters"]["new efficiency"] == pytest.approx(0.55)
        for dataset in datasets
    )


def get_db():
    dummy_db = [
        {
            "name": "fake activity",
            "reference product": "fake product",
            "location": "IAI Area, Africa",
            "unit": "kilogram",
            "exchanges": [
                {
                    "name": "fake activity",
                    "product": "fake product",
                    "amount": 1,
                    "type": "production",
                    "unit": "kilogram",
                    "input": ("dummy_db", "6543541"),
                },
                {
                    "name": "1,4-Butanediol",
                    "categories": ("air", "urban air close to ground"),
                    "amount": 1,
                    "type": "biosphere",
                    "unit": "kilogram",
                    "input": ("dummy_bio", "123"),
                },
            ],
        }
    ]
    version = 3.12
    return dummy_db, version


def hydro_water_exchange(name, categories, amount):
    return {
        "name": name,
        "categories": categories,
        "amount": amount,
        "type": "biosphere",
        "unit": "cubic meter",
    }


def hydro_withdrawal(amount):
    return hydro_water_exchange(
        "Water, turbine use, unspecified natural origin",
        ("natural resource", "in water"),
        amount,
    )


def test_correct_hydropower_water_emissions_rescales_uncertainty():
    original_amount = 0.029221678
    water_to_air = {
        "name": "Water",
        "categories": ("air",),
        "amount": original_amount,
        "type": "biosphere",
        "unit": "cubic meter",
        "uncertainty type": 2,
        "loc": math.log(original_amount),
        "scale": 0.4,
    }
    unmatched_exchange = {
        "name": "Water",
        "categories": ("soil",),
        "amount": 2.0,
        "type": "biosphere",
        "unit": "cubic meter",
        "uncertainty type": 2,
        "loc": math.log(2.0),
        "scale": 0.2,
    }
    non_swiss_water = {
        "name": "Water",
        "categories": ("air",),
        "amount": 0.5,
        "type": "biosphere",
        "unit": "cubic meter",
        "uncertainty type": 2,
        "loc": math.log(0.5),
        "scale": 0.3,
    }
    electricity = Electricity.__new__(Electricity)
    electricity.database = [
        {
            "name": "electricity production, hydro, reservoir, alpine region",
            "location": "CH",
            "unit": "kilowatt hour",
            "exchanges": [
                water_to_air,
                unmatched_exchange,
                hydro_withdrawal(0.81),
                hydro_water_exchange("Water", ("water",), 0.780778322),
            ],
        },
        {
            "name": "electricity production, hydro, reservoir, alpine region",
            "location": "FR",
            "unit": "kilowatt hour",
            "exchanges": [non_swiss_water],
        },
    ]

    electricity.correct_hydropower_water_emissions()

    assert water_to_air["amount"] == pytest.approx(0.00175)
    assert math.exp(water_to_air["loc"]) == pytest.approx(water_to_air["amount"])
    assert water_to_air["scale"] == pytest.approx(0.4)
    assert water_to_air["uncertainty type"] == 2
    assert unmatched_exchange["amount"] == pytest.approx(2.0)
    assert unmatched_exchange["loc"] == pytest.approx(math.log(2.0))
    assert non_swiss_water["amount"] == pytest.approx(0.5)
    assert non_swiss_water["loc"] == pytest.approx(math.log(0.5))


def test_correct_hydropower_water_emissions_handles_zero_amount():
    water_to_reservoir = {
        "name": "Water",
        "categories": ("water",),
        "amount": 0.0,
        "type": "biosphere",
        "unit": "cubic meter",
        "uncertainty type": 2,
        "loc": 0.0,
        "scale": 0.4,
        "minimum": 0.0,
        "maximum": 1.0,
        "negative": False,
    }
    electricity = Electricity.__new__(Electricity)
    electricity.database = [
        {
            "name": "electricity production, hydro, reservoir, alpine region",
            "location": "CH",
            "unit": "kilowatt hour",
            "exchanges": [
                water_to_reservoir,
                hydro_withdrawal(0.81),
                hydro_water_exchange("Water", ("air",), 0.029221678),
            ],
        }
    ]

    electricity.correct_hydropower_water_emissions()

    assert water_to_reservoir["amount"] == pytest.approx(0.80825)
    assert water_to_reservoir["loc"] == pytest.approx(0.80825)
    assert water_to_reservoir["uncertainty type"] == 0
    for field in ("scale", "shape", "minimum", "maximum", "negative"):
        assert field not in water_to_reservoir


# This won't work with PRs because PRs from outside contributors don't have
# access to secrets (for good reason).
if "IAM_FILES_KEY" in os.environ:
    key = os.environ["IAM_FILES_KEY"]
else:
    # This won't work on most computers :)
    if Path("/Users/romain/Dropbox/Notebooks/key.txt").is_file():
        with open("/Users/romain/Dropbox/Notebooks/key.txt") as f:
            lines = f.readlines()
        key = lines[0]
    else:
        key = None


if key:
    rdc = IAMDataCollection(
        model="remind",
        pathway="SSP2-NPi",
        year=2012,
        filepath_iam_files=DATA_DIR / "iam_output_files",
        key=str.encode(key),
    )
    db, _ = get_db()
    el = Electricity(
        database=db,
        iam_data=rdc,
        model="remind",
        pathway="SSP2-NPi",
        year=2012,
        version="3.12",
        system_model="cutoff",
    )


@pytest.mark.skipif(not key, reason="No access to decryption key")
def test_losses():
    assert len(el.network_loss) == 13


@pytest.mark.skipif(not key, reason="No access to decryption key")
def test_powerplant_map():
    s = el.powerplant_map["Biomass IGCC CCS"]
    assert isinstance(s, list)
