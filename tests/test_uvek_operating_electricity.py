"""Regional electricity applies to reviewed operating loads."""

from copy import deepcopy

import pytest

from premise.core.operating_electricity import (
    electricity_market_key,
    relink_uvek_operating_electricity,
)


def operating_load(voltage, amount, comment):
    _, product, unit = electricity_market_key(voltage)
    return {
        "name": (
            f"European {voltage}-voltage electricity, delivered, excluding Russian national grid"
            " [BrightPath UVEK conversion ab12cd34] [CLIC brightpath-uvek-import-test]"
        ),
        "product": product,
        "unit": unit,
        "location": "RER",
        "type": "technosphere",
        "amount": amount,
        "comment": comment,
        "input": ("test", "European electricity"),
    }


def grid_index(voltage, unit="kilowatt hour"):
    name, product, _ = electricity_market_key(voltage)
    return {(name, product): [{"location": "MEX", "unit": unit}]}


def test_compression_facility_keeps_its_grid_and_operating_power_goes_local():
    capital = operating_load(
        "medium", 0.001, "compression facility\nConversion rationale"
    )
    operation = operating_load("medium", 0.12, "operation\nConversion rationale")
    before = deepcopy(capital)
    activity = {
        "name": "carbon dioxide compression, transport and storage",
        "location": "MEX",
        "exchanges": [capital, operation],
    }

    assert relink_uvek_operating_electricity(activity, grid_index("medium")) == 1
    assert capital == before
    assert operation["amount"] == 0.12
    assert operation["comment"] == "operation\nConversion rationale"
    assert operation["location"] == "MEX"
    assert "input" not in operation
    assert relink_uvek_operating_electricity(activity, grid_index("medium")) == 0


@pytest.mark.parametrize("unit, expected", [("kilowatt hour", 2), ("megajoule", 0)])
def test_oxyfuel_credit_and_purchase_keep_their_sign_and_reference_amount(
    unit, expected
):
    consumption = operating_load("low", 0.12, "compression")
    credit = operating_load("low", -0.02, "electricity saved at kiln")
    activity = {
        "name": "carbon dioxide, captured, at cement production plant, using oxyfuel",
        "location": "MEX",
        "exchanges": [consumption, credit],
    }
    assert (
        relink_uvek_operating_electricity(activity, grid_index("low", unit)) == expected
    )
    assert [row["location"] for row in activity["exchanges"]] == [
        "MEX" if expected else "RER"
    ] * 2
    assert [row["amount"] for row in activity["exchanges"]] == [0.12, -0.02]
    assert [row["comment"] for row in activity["exchanges"]] == [
        "compression",
        "electricity saved at kiln",
    ]


def test_equipment_production_is_outside_operating_scope():
    electricity = operating_load("medium", 3.0, "")
    activity = {
        "name": "electrolyzer production, 1MWe, PEM, stack",
        "location": "MEX",
        "exchanges": [electricity],
    }
    before = deepcopy(activity)
    assert relink_uvek_operating_electricity(activity, grid_index("medium")) == 0
    assert activity == before


@pytest.mark.parametrize(
    "owner, voltage, expected",
    [
        ("Diesel, at refinery", "medium", 1),
        ("Diesel, at refinery", "low", 0),
        ("Transport, freight, rail, electricity only", "medium", 1),
        (
            "Transport, passenger car, plugin gasoline hybrid, Compact, 2021, EURO-6d",
            "low",
            1,
        ),
        ("Reinforcing steel, at plant", "medium", 0),
    ],
)
def test_native_operating_rules_keep_specialized_power_and_reference_amount(
    owner, voltage, expected
):
    name = f"Electricity, {voltage} voltage, production ENTSO-E, at grid"
    direct = dict(
        name=name,
        product=name,
        location="ENTSO-E",
        unit="kilowatt hour",
        type="technosphere",
        amount=0.25,
        scale=0.1,
    )
    rail = dict(
        direct,
        name="Electricity, railway, at grid",
        product="Electricity, railway, at grid",
    )
    before_direct, before_rail = direct.copy(), rail.copy()
    activity = {"name": owner, "location": "MEX", "exchanges": [direct, rail]}

    assert relink_uvek_operating_electricity(activity, grid_index(voltage)) == expected
    assert rail == before_rail
    if expected:
        market, product, unit = electricity_market_key(voltage)
        assert direct == dict(
            before_direct, name=market, product=product, location="MEX", unit=unit
        )
    else:
        assert direct == before_direct


def test_global_stationary_battery_grid_moves_only_charging_and_losses():
    name = "Electricity, low voltage, at grid"
    electricity = dict(
        name=name,
        product="electricity, low voltage",
        location="GLO",
        unit="kilowatt hour",
        type="technosphere",
    )
    charge = dict(electricity, amount=1.0)
    losses = dict(electricity, amount=0.33, comment="Loss")
    capacity = dict(
        electricity,
        name="market for battery capacity",
        product="electricity storage capacity",
        amount=0.0004,
    )
    old_capacity = capacity.copy()
    activity = {
        "name": "electricity supply, from stationary battery (CONT scenario)",
        "location": "MEX",
        "exchanges": [charge, losses, capacity],
    }

    assert relink_uvek_operating_electricity(activity, grid_index("low")) == 2
    assert charge["location"] == losses["location"] == "MEX"
    assert [e["amount"] for e in (charge, losses)] == [1.0, 0.33]
    assert losses["comment"] == "Loss"
    assert capacity == old_capacity
