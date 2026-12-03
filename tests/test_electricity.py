# content of test_electricity.py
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
from premise.filesystem_constants import DATA_DIR

LHV_FUELS = DATA_DIR / "fuels_lower_heating_value.txt"


@pytest.mark.parametrize(
    "family, fallback_locations",
    [
        ("uvek", [["RoW"], ["GLO"], ["RER"], ["CH"]]),
        ("ecoinvent", [["RER"], ["RoW"], ["CH"]]),
    ],
)
def test_generation_supplier_fallback_keeps_regional_suppliers_first(
    family, fallback_locations
):
    electricity = Electricity.__new__(Electricity)
    electricity.family = family
    electricity.geo = SimpleNamespace(iam_to_ecoinvent_location=lambda _: ["ZA"])

    assert electricity._generation_supplier_locations("SAF") == (
        ["SAF"],
        ["ZA"],
        *fallback_locations,
    )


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


def test_uvek_wood_power_efficiency_counts_reviewed_dry_wood_helper():
    helper = {
        "name": (
            "Wood chips, German and Swedish forest mix, measured as dry mass, "
            "at forest road [BrightPath UVEK conversion 98f04340]"
        ),
        "reference product": "forest wood chips, measured as dry mass",
        "location": "Europe without Switzerland",
        "unit": "kilogram",
        "clic provenance": {"role": "generated helper"},
    }
    mapping, _, reverse = electricity_module.create_fuel_map(
        [helper], version="2026", model="image", family="uvek"
    )
    suppliers = mapping.generate_powerplant_fuels_map()["Biomass ST"]
    assert suppliers == [helper]
    efficiency = electricity_module.find_fuel_efficiency(
        dataset={
            "name": "wood power",
            "location": "World",
            "exchanges": [
                {
                    "name": helper["name"],
                    "type": "technosphere",
                    "unit": "kilogram",
                    "amount": 1,
                }
            ],
        },
        energy_out=3.6,
        fuel_specs={"wood chips": {"lhv": {"value": 16.2}}},
        fuel_map_reverse=reverse,
        fuel_filters=[supplier["name"] for supplier in suppliers],
    )
    assert efficiency == pytest.approx(3.6 / 16.2)


def test_uvek_cofiring_counts_native_coal_supply_mix():
    name = "Hard coal supply mix"
    coal = dict(name=name, location="RER", unit="kilogram", exchanges=[])
    coal["reference product"] = name
    mapping, _, reverse = electricity_module.create_fuel_map(
        [coal], version="2026", model="tiam-ucl", family="uvek"
    )
    fuel_map = mapping.generate_powerplant_fuels_map()
    assert reverse[name] == "hard coal"
    for role in ("Coal CF 50-50", "Coal CF 80-20"):
        assert fuel_map[role] == [coal]
        efficiency = electricity_module.find_fuel_efficiency(
            dataset={
                "name": "coal and wood power",
                "location": "RER",
                "exchanges": [
                    {
                        "name": name,
                        "type": "technosphere",
                        "unit": "kilogram",
                        "amount": 0.3,
                    },
                ],
            },
            energy_out=3.6,
            fuel_specs={"hard coal": {"lhv": {"value": 26.4}}},
            fuel_map_reverse=reverse,
            fuel_filters=[supplier["name"] for supplier in fuel_map[role]],
            fuel_only=True,
        )
        assert efficiency == pytest.approx(3.6 / (0.3 * 26.4))


@pytest.mark.parametrize(
    ("technology", "name"),
    [
        ("Nuclear", "Electricity, nuclear, at power plant boiling water reactor"),
        ("Oil CHP", "Electricity, at cogen 1MWth, diesel, allocation exergy"),
    ],
)
def test_uvek_fixed_native_efficiency_keeps_fuel_validation_for_other_providers(
    technology, name
):
    dataset = {"name": name, "location": "CH"}
    efficiencies = xr.DataArray([1.0], coords={"variables": [technology]})
    electricity = Electricity.__new__(Electricity)
    electricity.family = "uvek"
    electricity.iam_data = SimpleNamespace(
        electricity_technology_efficiencies=efficiencies,
        electricity_mix=efficiencies,
    )
    electricity.powerplant_map = {technology: [dataset]}
    electricity.powerplant_fuels_map = {technology: []}
    electricity.is_in_index = lambda dataset: True
    electricity.fuels_specs = {}
    electricity.fuel_map_reverse = {}

    electricity.update_electricity_efficiency()
    assert dataset == {"name": name, "location": "CH"}

    dataset["clic provenance"] = {"role": "published"}
    with pytest.raises(ValueError, match="No fuel filters configured"):
        electricity.update_electricity_efficiency()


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
    dataset = datasets[0]
    dataset["exchanges"] = [
        {"type": "production", "unit": "kilowatt hour", "amount": 1},
        {"type": "technosphere", "unit": "unit", "amount": 0.002},
        {"type": "biosphere", "unit": "square meter-year", "amount": 0.005},
        {"type": "biosphere", "unit": "square meter", "amount": 0.01},
        {"type": "technosphere", "unit": "kilogram", "amount": 0.3},
        {"type": "biosphere", "unit": "kilogram", "amount": 1.1},
    ]
    electricity.update_electricity_efficiency()

    assert calls == [("Coal PC", "World")]
    assert all(
        dataset["log parameters"]["new efficiency"] == pytest.approx(0.55)
        for dataset in datasets
    )
    assert [exchange["amount"] for exchange in dataset["exchanges"]] == pytest.approx(
        [1, 0.002, 0.005, 0.01, 0.3 / 1.1, 1]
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
    version = 3.5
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
        version="3.5",
        system_model="cutoff",
    )


@pytest.mark.skipif(not key, reason="No access to decryption key")
def test_losses():
    assert len(el.network_loss) == 13


@pytest.mark.skipif(not key, reason="No access to decryption key")
def test_powerplant_map():
    s = el.powerplant_map["Biomass IGCC CCS"]
    assert isinstance(s, list)


def test_uvek_generation_shares_use_comparable_volumes_and_avoid_overlap():
    def plant(location, comment=None):
        return {
            "name": "oil power",
            "reference product": "electricity",
            "location": location,
            "unit": "kilowatt hour",
            "comment": comment,
            "exchanges": [{"type": "production", "unit": "kilowatt hour", "amount": 1}],
        }

    de = plant("DE", "Production volume: 2 TWh in 2000")
    it = plant("IT", "Production volume: 6000 GWh in 2000")
    portfolio = plant("UCTE")
    for member in (de, it):
        portfolio["exchanges"].append(
            {
                "type": "technosphere",
                "name": member["name"],
                "product": member["reference product"],
                "location": member["location"],
                "unit": member["unit"],
                "amount": 0.5,
            }
        )
    owner = Electricity.__new__(Electricity)
    owner.family = "uvek"
    plants = [de, it]
    assert owner.generation_supplier_shares(plants, plants, "EUR") == (
        [(de, 0.25), (it, 0.75)],
        False,
    )
    # The same countries cannot be bought again through the aggregate supply.
    suppliers = [de, it, portfolio]
    assert owner.generation_supplier_shares(suppliers, suppliers, "EUR") == (
        [(portfolio, 1.0)],
        False,
    )
    it["comment"] = "Production volume: 6000 GWh in 2001"
    assert owner.generation_supplier_shares(plants, plants, "EUR") == (
        [(de, 0.5), (it, 0.5)],
        True,
    )

    de["exchanges"][0]["production volume"] = 0
    de["production volume"] = 2e9
    it["exchanges"][0]["production volume"] = 6e9
    assert owner.generation_supplier_shares(plants, plants, "EUR") == (
        [(de, 0.25), (it, 0.75)],
        False,
    )


def test_ucte_oil_portfolio_skips_generator_efficiency_scaling(monkeypatch):
    name = "Electricity, oil, at power plant"
    purchase = dict(
        type="technosphere",
        name=name,
        unit="kilowatt hour",
        location="DE",
        amount=0.99982,
    )
    dataset = dict(
        name=name, location="UCTE", unit="kilowatt hour", exchanges=[purchase]
    )
    owner = Electricity.__new__(Electricity)
    owner.family = "uvek"
    definitions = SimpleNamespace(variables=SimpleNamespace(values=["Oil ST"]))
    owner.iam_data = SimpleNamespace(
        electricity_technology_efficiencies=definitions, electricity_mix=definitions
    )
    owner.powerplant_map = {"Oil ST": [dataset]}
    owner.powerplant_fuels_map = {}
    owner.is_in_index = lambda dataset: True
    owner.get_iam_mapping = lambda **kwargs: {"Oil ST": {"fuel filters": ["fuel oil"]}}

    def unexpected(**kwargs):
        pytest.fail("The regional electricity portfolio was treated as a generator.")

    monkeypatch.setattr(electricity_module, "find_fuel_efficiency", unexpected)
    owner.update_electricity_efficiency()
    assert purchase["amount"] == 0.99982


@pytest.mark.parametrize("role", ["Coal IGCC", "Coal IGCC CCS"])
def test_uvek_igcc_fuel_map_includes_native_delivered_coal(role):
    name = "Hard coal mix, at regional storage"
    coal = dict(name=name, location="RER", unit="kilogram", exchanges=[])
    coal["reference product"] = name
    mapping, _, reverse = electricity_module.create_fuel_map(
        [coal], version="2026", model="remind", family="uvek"
    )
    assert coal in mapping.generate_powerplant_fuels_map()[role]
    assert reverse[name] == "hard coal"


@pytest.mark.parametrize(
    "fuel_amount, target, expected",
    [
        (0.2840909090909091, 0.55, 0.735 * (3.6 / (0.2840909090909091 * 26.4)) / 0.55),
        (None, 0.55, None),  # auxiliary energy cannot replace combustion fuel
        (1e-7, 0.55, None),  # an implausible estimate must not be clipped and used
        (0.2840909090909091, 1e-7, None),  # reject implausible absolute targets
    ],
)
def test_igcc_efficiency_requires_a_credible_fuel_basis(fuel_amount, target, expected):
    coal = "Hard coal mix, at regional storage"
    dataset = {
        "name": "electricity production, at hard coal-fired IGCC power plant",
        "location": "CHA",
        "unit": "kilowatt hour",
        "exchanges": [
            {"type": "production", "name": "IGCC output", "amount": 1.0},
            {"type": "biosphere", "name": "Carbon dioxide, fossil", "amount": 0.735},
            {
                "type": "technosphere",
                "name": "auxiliary energy",
                "unit": "megajoule",
                "amount": 0.000735,
            },
        ],
    }
    if fuel_amount is not None:
        dataset["exchanges"].append(
            {
                "type": "technosphere",
                "name": coal,
                "unit": "kilogram",
                "amount": fuel_amount,
            }
        )

    owner = Electricity.__new__(Electricity)
    owner.family = "uvek"
    definitions = SimpleNamespace(variables=SimpleNamespace(values=["Coal IGCC"]))
    owner.iam_data = SimpleNamespace(
        electricity_technology_efficiencies=definitions, electricity_mix=definitions
    )
    owner.powerplant_map = {"Coal IGCC": [dataset]}
    owner.powerplant_fuels_map = {"Coal IGCC": [coal]}
    owner.is_in_index = lambda dataset: True
    owner.geo = SimpleNamespace(ecoinvent_to_iam_location=lambda loc: loc)
    owner.use_absolute_efficiency = True
    owner.find_iam_efficiency_change = lambda **kwargs: target
    owner.fuels_specs = {"hard coal": {"lhv": {"value": 26.4}}}
    owner.fuel_map_reverse = {coal: "hard coal"}
    owner.write_log = lambda **kwargs: None
    owner.update_ecoinvent_efficiency_parameter = lambda *args: None

    if expected is None:
        with pytest.warns(UserWarning, match="efficiency scaling skipped"):
            owner.update_electricity_efficiency()
        assert dataset["exchanges"][1]["amount"] == 0.735
        assert "new efficiency" not in dataset.get("log parameters", {})
    else:
        owner.update_electricity_efficiency()
        assert dataset["exchanges"][1]["amount"] == pytest.approx(expected)
        assert dataset["log parameters"]["old efficiency"] == pytest.approx(0.48)
    assert dataset["exchanges"][0]["amount"] == 1.0
