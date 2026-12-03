import copy, json, math
from types import SimpleNamespace
import numpy as np
import pytest, xarray as xr, yaml
import premise.emissions.emissions as module
from premise.inventory.inventory_store import (
    create_inventory_store,
    get_scenario_inventory,
)


@pytest.fixture
def case(tmp_path, monkeypatch):
    def build(role="Power", location="NEU", amount=2.0, uncertainty=2, handover=False):
        caller = {
            "name": "Plant",
            "reference product": "electricity",
            "location": location,
            "unit": "kilowatt hour",
            "database": "source",
            "code": "plant",
            "metadata": {"nested": [1]},
            "exchanges": [
                {
                    "type": "production",
                    "name": "Plant",
                    "product": "electricity",
                    "location": location,
                    "unit": "kilowatt hour",
                    "amount": 1.0,
                },
                {
                    "type": "technosphere",
                    "name": "Burner",
                    "product": "combustion",
                    "location": "CH" if handover else "RER",
                    "unit": "megajoule",
                    "amount": amount,
                    "input": ("source", "handover" if handover else "burner"),
                    "uncertainty type": uncertainty,
                    "loc": math.log(abs(amount)) if uncertainty == 2 else amount,
                    "scale": 0.2,
                },
            ],
        }
        burner = {
            "name": "Burner",
            "reference product": "combustion",
            "location": "RER",
            "unit": "megajoule",
            "database": "source",
            "code": "burner",
            "exchanges": [
                {
                    "type": "production",
                    "name": "Burner",
                    "product": "combustion",
                    "location": "RER",
                    "unit": "megajoule",
                    "amount": 1.0,
                    "input": ("source", "burner"),
                },
                {
                    "type": "technosphere",
                    "name": "Fuel",
                    "product": "fuel",
                    "location": "RER",
                    "unit": "kilogram",
                    "amount": 0.1,
                    "input": ("source", "fuel"),
                },
                {
                    "type": "biosphere",
                    "name": "Nitrogen oxides",
                    "categories": ("air", "urban air close to ground"),
                    "unit": "kilogram",
                    "amount": 2.0,
                    "uncertainty type": 3,
                    "loc": 2.0,
                    "scale": 0.1,
                    "input": ("bio", "NOx"),
                },
                {
                    "type": "biosphere",
                    "name": "Ammonia",
                    "categories": ("water", "river"),
                    "unit": "kilogram",
                    "amount": 1.0,
                    "input": ("bio", "NH3water"),
                },
                {
                    "type": "biosphere",
                    "name": "Carbon dioxide, fossil",
                    "categories": ("air",),
                    "unit": "kilogram",
                    "amount": 8.0,
                    "input": ("bio", "CO2"),
                },
            ],
        }
        fuel = {
            "name": "Fuel",
            "reference product": "fuel",
            "location": "RER",
            "unit": "kilogram",
            "database": "source",
            "code": "fuel",
            "exchanges": [
                {
                    "type": "production",
                    "name": "Fuel",
                    "product": "fuel",
                    "location": "RER",
                    "unit": "kilogram",
                    "amount": 1.0,
                }
            ],
        }
        data = [caller, burner, fuel]
        if handover:
            data.append(
                {
                    "name": "Burner",
                    "reference product": "combustion",
                    "location": "CH",
                    "unit": "megajoule",
                    "database": "source",
                    "code": "handover",
                    "exchanges": [
                        {
                            "type": "production",
                            "name": "Burner",
                            "product": "combustion",
                            "location": "CH",
                            "unit": "megajoule",
                            "amount": 1.0,
                        },
                        {
                            "type": "technosphere",
                            "name": "Burner",
                            "product": "combustion",
                            "location": "RER",
                            "unit": "megajoule",
                            "amount": 1.0,
                            "input": ("source", "burner"),
                        },
                    ],
                }
            )
        select = lambda a: {
            k: a[k] for k in ("name", "reference product", "location", "unit")
        }
        review = {
            "bindings": [
                {
                    "caller": select(caller),
                    "supplier": {
                        "name": "Burner",
                        "reference product": "combustion",
                        "location": "CH" if handover else "RER",
                        "unit": "megajoule",
                    },
                    "sector": role,
                }
            ]
        }
        (tmp_path / "review.json").write_text(json.dumps(review))
        mapping = {
            r: {
                "ecoinvent_aliases": {"fltr": {"name": ["eci only"]}},
                "uvek_aliases": {
                    "fltr": {"name": ["Plant"]},
                    "exact": True,
                    "emission_sources": {
                        "fltr": {"name": ["Burner"] if r == "Industry" else []},
                        "exact": True,
                        "emission_compartments": ["air"],
                        "context_resources": ["review.json"],
                    },
                },
            }
            for r in ("Industry", "Power")
        }
        path = tmp_path / "mapping.yaml"
        path.write_text(yaml.safe_dump(mapping))
        monkeypatch.setattr(module, "GAINS_MAPPING", path)
        monkeypatch.setattr(module, "DATA_DIR", tmp_path)
        monkeypatch.setattr(
            module,
            "Geomap",
            lambda model: SimpleNamespace(
                ecoinvent_to_iam_location=lambda location: {
                    "RER": "EUR",
                    "CH": "NEU",
                    "LA": "World",
                    "FJ": "World",
                    "GN": "World",
                }.get(location, location)
            ),
        )
        values = np.full((2, 2, 2, 2), 100.0)
        # Explicit axes: baseline100, projected ratios differ by sector and region.
        values[:, 0, 1, :] = np.array([50.0, 20.0])[:, None]
        values[:, 1, 1, :] = np.array([25.0, 10.0])[:, None]
        gains = xr.DataArray(
            values,
            dims=("region", "sector", "year", "pollutant"),
            coords={
                "region": ["EUR", "NEU"],
                "sector": ["Industry", "Power"],
                "year": [2020, 2050],
                "pollutant": ["NOx", "NH3"],
            },
        )
        source = create_inventory_store(data, backend="compact")
        scenario = {
            "model": "remind",
            "pathway": "test",
            "year": 2050,
            "iam data": SimpleNamespace(
                gains_data_IAM=gains, regions=["EUR", "NEU", "World"]
            ),
            "_inventory_store": source,
        }
        return scenario, source, copy.deepcopy(data), review, mapping, path

    return build


def update(scenario):
    return module._update_emissions(scenario, "2026", "cutoff", "CLE", "uvek", "3.10")


def payload(store):
    return store.materialize()


@pytest.mark.parametrize("amount", [-2.0, 2.0])
@pytest.mark.parametrize("uncertainty", [2, 3])
def test_operating_region_copy_preserves_signed_purchase_and_upstream_inventory(
    case, amount, uncertainty
):
    s, source, before, *_ = case(amount=amount, uncertainty=uncertainty)
    raw = payload(source)
    update(s)
    data = payload(s["_inventory_store"])
    assert payload(source) == raw
    c = next(a for a in data if module._EMISSION_SOURCE_MARKER in a)
    assert c["location"] == "NEU"
    assert next(e for e in c["exchanges"] if e["name"] == "Nitrogen oxides")[
        "amount"
    ] == pytest.approx(0.2)
    assert next(e for e in c["exchanges"] if e["type"] == "technosphere") == next(
        e for e in raw[1]["exchanges"] if e["type"] == "technosphere"
    )
    assert next(e for e in c["exchanges"] if e["name"] == "Ammonia")["amount"] == 1.0
    assert (
        next(e for e in c["exchanges"] if e["name"] == "Carbon dioxide, fossil")[
            "amount"
        ]
        == 8.0
    )
    edge = data[0]["exchanges"][1]
    old = raw[0]["exchanges"][1]
    assert {
        k: v for k, v in edge.items() if k not in ("name", "location", "input")
    } == {k: v for k, v in old.items() if k not in ("name", "location", "input")}


def test_matching_unique_sector_and_region_reuses_existing_supplier(case):
    s, source, *_ = case(role="Industry", location="EUR")
    update(s)
    assert len(s["_inventory_store"]) == 3
    assert (
        s["emissions diagnostics"]["copies"] == 0
        and s["emissions diagnostics"]["reused_positions"] == 1
    )


def test_replay_preserves_all_exchanges_and_does_not_add_datasets(case):
    s, source, *_ = case()
    update(s)
    before = payload(s["_inventory_store"])
    update(s)
    assert payload(s["_inventory_store"]) == before
    assert s["emissions diagnostics"]["copies"] == 0


def test_only_deterministic_same_service_handover_is_followed(case):
    s, source, *_ = case(handover=True)
    update(s)
    data = payload(s["_inventory_store"])
    assert len(data) == 5
    assert (
        next(a for a in data if module._EMISSION_SOURCE_MARKER in a)["location"]
        == "NEU"
    )
    assert data[0]["exchanges"][1]["amount"] == 2.0


def test_uncertain_handover_is_preserved(case):
    s, source, *_ = case(handover=True)
    with source.transaction("uncertain handover") as tx:
        handover, _, edge_ids = next(
            row
            for row in source._iter_storage_activities()
            if row[1]["code"] == "handover"
        )
        eid = edge_ids[-1]
        tx.patch_exchange(
            eid, {"uncertainty type": 2, "loc": 0.0, "scale": 0.1}, activity_id=handover
        )
    update(s)
    assert (
        s["emissions diagnostics"]["copies"] == 0
        and s["emissions diagnostics"]["nonemitting_positions"] == 1
    )


def test_conflicting_review_does_not_commit(case):
    s, source, before, review, mapping, path = case()
    review["bindings"].append({**review["bindings"][0], "sector": "Industry"})
    (path.parent / "review.json").write_text(json.dumps(review))
    raw = payload(source)
    with pytest.raises(ValueError, match="Conflicting"):
        update(s)
    assert (
        s["_inventory_store"] is source
        and payload(source) == raw
        and "emissions diagnostics" not in s
    )


def test_wrong_reference_does_not_commit(case):
    s, source, *_ = case()
    raw = payload(source)
    with source.transaction("bad reference") as tx:
        aid, _, edge_ids = next(
            row
            for row in source._iter_storage_activities()
            if row[1]["code"] == "burner"
        )
        eid = edge_ids[0]
        tx.patch_exchange(eid, {"amount": -1.0}, activity_id=aid)
    raw = payload(source)
    with pytest.raises(ValueError, match="exact \\+1"):
        update(s)
    assert s["_inventory_store"] is source and payload(source) == raw


def test_shared_factor_failure_does_not_commit_prepared_fork(case, monkeypatch):
    s, source, *_ = case()
    raw = payload(source)

    def fail(self, store):
        raise RuntimeError("deliberate failure")

    monkeypatch.setattr(module.Emissions, "update_emissions_in_store", fail)
    with pytest.raises(RuntimeError, match="deliberate"):
        update(s)
    assert (
        s["_inventory_store"] is source and payload(source) == raw and "cache" not in s
    )


def test_metadata_family_filters_remain_separate(case):
    s, source, *_ = case()
    native = module.Emissions._compile_store_gains_mapping(source, family="uvek")
    legacy = module.Emissions._compile_store_gains_mapping(source)
    assert native == {"Burner": "Industry"} and legacy == {}


def test_world_operating_region_uses_the_shared_weighted_world_factor(case):
    scenario, source, *_ = case(location="World")
    scenario["iam data"].regions = ["EUR", "NEU"]
    update(scenario)
    copies = [
        a
        for a in payload(scenario["_inventory_store"])
        if module._EMISSION_SOURCE_MARKER in a
    ]
    assert len(copies) == 1 and copies[0]["location"] == "World"
    emission = next(e for e in copies[0]["exchanges"] if e["name"] == "Nitrogen oxides")
    assert emission["amount"] == pytest.approx(0.35)


def test_audit_metadata_states_the_declared_scope_without_inventory_wide_claim(case):
    scenario, source, *_ = case()
    update(scenario)
    audit = scenario["native sector audits"]["emissions"]
    assert (
        audit["mapping_scope"]
        == "declared native and CLIC process filters with reviewed source contexts"
    )
    assert audit["unclassified_processes_preserved"] is True
    assert "full_sector_mapping_complete" not in audit
