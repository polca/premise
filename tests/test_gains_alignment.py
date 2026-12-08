"""GAINS pollutant tables retain differing sector/region coverage across xarray defaults."""

import json
from contextlib import nullcontext
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from premise.iam import data_collection as module
from premise.emissions.emissions import Emissions


@pytest.fixture
def gains_tables(tmp_path, monkeypatch):
    directory = tmp_path / "GAINS_emission_factors" / "iam_data" / "fixture"
    directory.mkdir(parents=True)
    years = list(range(1990, 2055, 5))
    observations = {
        "NOx": [
            ("A", "industry", list(range(10, 23))),
            ("B", "industry", list(range(13))),
        ],
        "SO2": [
            ("A", "industry", list(range(30, 43))),
            ("A", "transport", list(range(50, 63))),
            ("C", "transport", list(range(70, 83))),
        ],
    }
    for pollutant, rows in observations.items():
        records = [
            {
                "Region": region,
                "EMF30 Sector": sector,
                **dict(zip(map(str, years), values, strict=True)),
            }
            for region, sector, values in rows
        ]
        pd.DataFrame(records).to_csv(directory / f"{pollutant}.csv", index=False)
    mapping = tmp_path / "regions.yaml"
    mapping.write_text(json.dumps({r: {"image": f"IAM_{r}"} for r in "ABC"}))
    monkeypatch.setattr(module, "DATA_DIR", tmp_path)
    monkeypatch.setattr(module, "GAINS_GEO_MAP", mapping)
    module.get_gains_IAM_data.cache_clear()
    yield years, observations
    module.get_gains_IAM_data.cache_clear()


@pytest.mark.parametrize("new_defaults", [False, True])
@pytest.mark.filterwarnings("error::FutureWarning")
def test_gains_outer_alignment_preserves_observations_and_missing_coverage(
    gains_tables, new_defaults
):
    option = "use_new_combine_kwarg_defaults"
    supported = option in xr.get_options()
    if new_defaults and not supported:
        pytest.skip("Installed xarray does not expose the future-defaults switch.")
    context = xr.set_options(**{option: new_defaults}) if supported else nullcontext()
    with context:
        result = module.get_gains_IAM_data("image", "fixture")
    years, observations = gains_tables
    assert set(result.region.values) == {"IAM_A", "IAM_B", "IAM_C"}
    assert set(result.sector.values) == {"industry", "transport"}
    assert set(result.pollutant.values) == {"NOx", "SO2"}
    np.testing.assert_array_equal(result.year.values, years)
    observed = set()
    for pollutant, rows in observations.items():
        for region, sector, values in rows:
            key = (pollutant, f"IAM_{region}", sector)
            observed.add(key)
            np.testing.assert_array_equal(
                result.sel(
                    pollutant=pollutant, region=f"IAM_{region}", sector=sector
                ).values,
                values,
            )
    for pollutant in result.pollutant.values:
        for region in result.region.values:
            for sector in result.sector.values:
                if (pollutant, region, sector) not in observed:
                    assert np.isnan(
                        result.sel(
                            pollutant=pollutant, region=region, sector=sector
                        ).values
                    ).all()


def test_gains_merges_absolute_totals_and_shares_only_factors():
    source = xr.DataArray(
        [[100.0, 50.0], [300.0, 270.0], [500.0, 100.0]],
        coords={"region": ["A", "B", "C"], "year": [2020, 2050]},
        dims=("region", "year"),
    )
    geo_map = {
        "A": {"model": "North"},
        "B": {"model": "North"},
        "C": {"model": ["West1", "West2"]},
    }
    mapped = module._map_gains_regions(source, geo_map, "model")

    np.testing.assert_allclose(mapped.sel(region="North"), [400, 320])
    assert not {"West1", "West2"}.intersection(mapped.region.values)
    xr.testing.assert_allclose(mapped.sum("region"), source.sum("region"))

    emissions = SimpleNamespace(year=2050, add_world_region=Emissions.add_world_region)
    factors = Emissions.prepare_data(emissions, mapped)
    assert set(factors.region.values) == {"North", "West1", "West2", "World"}
    assert factors.sel(region="North").item() == pytest.approx(320 / 400)
    assert factors.sel(region="West1").item() == pytest.approx(100 / 500)
    assert factors.sel(region="West2").item() == pytest.approx(100 / 500)
    assert factors.sel(region="World").item() == pytest.approx(420 / 900)


def test_gains_group_totals_preserve_missing_coverage():
    source = xr.DataArray(
        [[np.nan, 10.0], [np.nan, np.nan]],
        coords={"region": ["A", "B"], "year": [2020, 2050]},
        dims=("region", "year"),
    )
    geo_map = {"A": {"model": "North"}, "B": {"model": "North"}}
    mapped = module._map_gains_regions(source, geo_map, "model")
    np.testing.assert_allclose(mapped.sel(region="North"), [np.nan, 10.0])


def test_gains_rejects_overlapping_target_groups_without_allocation():
    source = xr.DataArray([10, 20], coords={"region": ["A", "B"]}, dims="region")
    geo_map = {"A": {"model": ["West1", "West2"]}, "B": {"model": "West2"}}
    with pytest.raises(ValueError, match="Overlapping GAINS region groups.*West2"):
        module._map_gains_regions(source, geo_map, "model")
