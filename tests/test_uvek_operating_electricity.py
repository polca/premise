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
