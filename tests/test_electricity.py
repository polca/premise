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


@pytest.mark.parametrize("system_model", ["cutoff", "consequential"])
@pytest.mark.parametrize(
    "model,technology,expected_proxies",
    [("image", "Coal PC", 0), ("tiam-ucl", "Coal USC", 2)],
)
@pytest.mark.parametrize("published", [False, True])
def test_missing_power_plants_follow_scenario_technology_scope(
    monkeypatch, system_model, model, technology, expected_proxies, published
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
    if published:
        original["name"] = "published coal power plant"
        original["exchanges"][0]["name"] = original["name"]
        original["clic provenance"] = {
            "slug": "coal-power",
            "legacy_identities": [
                [proxy["name"], proxy["reference product"], "ZA", original["unit"]]
            ],
            "role_bindings": ["electricity.yaml:Coal SC"],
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
        assert "clic provenance" not in dataset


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
        version="3.8",
        system_model="cutoff",
    )


@pytest.mark.skipif(not key, reason="No access to decryption key")
def test_losses():
    assert len(el.network_loss) == 13


@pytest.mark.skipif(not key, reason="No access to decryption key")
def test_powerplant_map():
    s = el.powerplant_map["Biomass IGCC CCS"]
    assert isinstance(s, list)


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
