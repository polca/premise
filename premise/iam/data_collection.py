"""
data_collection.py contains the IAMDataCollection class which collects a number of data,
mostly from the IAM file. This class will have offer market shares, efficiency
and emission values for different sectors, carbon capture rates, etc.
"""

import copy
import csv
import os
from functools import lru_cache
from io import BytesIO, StringIO
from itertools import chain
from pathlib import Path
from typing import Dict, List, Union, Any

import numpy as np
import pandas as pd
import xarray as xr
import yaml
from cryptography.fernet import Fernet
from prettytable import PrettyTable

from ..core.filesystem_constants import DATA_DIR, VARIABLES_DIR
from .geomap import Geomap
from ..energy.heat_data import (
    evaluate_heat_layers,
    heat_expression_variables,
    load_heat_mapping,
)
from .marginal_mixes import consequential_method
from .scenario_downloader import (
    download_csv,
    get_scenario_file_stems,
    get_scenario_url,
)
from ..core.runtime_cache import (
    cache_iam_resource,
    file_signature,
    get_cached_iam_resource,
    load_yaml_cached,
    secret_fingerprint,
    stable_fingerprint,
)

IAM_ELEC_VARS = VARIABLES_DIR / "electricity.yaml"
IAM_FUELS_VARS = VARIABLES_DIR / "fuels.yaml"
IAM_BIOMASS_VARS = VARIABLES_DIR / "biomass.yaml"
IAM_CROPS_VARS = VARIABLES_DIR / "crops.yaml"
IAM_CEMENT_VARS = VARIABLES_DIR / "cement.yaml"
IAM_STEEL_VARS = VARIABLES_DIR / "steel.yaml"
IAM_CDR_VARS = VARIABLES_DIR / "carbon_dioxide_removal.yaml"
IAM_HEATING_VARS = VARIABLES_DIR / "heat.yaml"
IAM_FINAL_ENERGY_VARS = VARIABLES_DIR / "final_energy.yaml"
IAM_OTHER_VARS = VARIABLES_DIR / "other.yaml"
IAM_TRANS_ROADFREIGHT_VARS = VARIABLES_DIR / "transport_road_freight.yaml"
IAM_TRANS_PASSENGER_RAIL_VARS = VARIABLES_DIR / "transport_passenger_rail.yaml"
IAM_TRANS_RAILFREIGHT_VARS = VARIABLES_DIR / "transport_rail_freight.yaml"
IAM_TRANS_SEAFREIGHT_VARS = VARIABLES_DIR / "transport_sea_freight.yaml"
IAM_TRANS_PASS_CARS_VARS = VARIABLES_DIR / "transport_passenger_cars.yaml"
IAM_TRANS_BUS_VARS = VARIABLES_DIR / "transport_bus.yaml"
IAM_TRANS_TWO_WHEELERS_VARS = VARIABLES_DIR / "transport_two_wheelers.yaml"

VEHICLES_MAP = DATA_DIR / "transport" / "vehicles_map.yaml"
CROPS_PROPERTIES = VARIABLES_DIR / "crops.yaml"
GAINS_GEO_MAP = VARIABLES_DIR / "gains_regions.yaml"
GAINS_SHARED_REGIONS_ATTR = "gains_shared_regions"
COAL_POWER_PLANTS_DATA = DATA_DIR / "electricity" / "coal_power_emissions_2012_v1.csv"
BATTERY_MOBILE_SCENARIO_DATA = DATA_DIR / "battery" / "mobile_scenarios.csv"
BATTERY_STATIONARY_SCENARIO_DATA = DATA_DIR / "battery" / "stationary_scenarios.csv"
CDRAliasSpec = Union[str, List[str], Dict[str, List[str]]]


def print_missing_variables(missing_vars, file_name: str = None):
    if missing_vars:
        print(f"The following variables are missing from the IAM file: {file_name}")
    table = PrettyTable(
        [
            "Variable",
        ]
    )
    for v in missing_vars:
        table.add_row([v])
    print(table)


def get_delimiter(data=None, filepath=None) -> str:
    sniffer = csv.Sniffer()
    if filepath:
        with open(filepath, "r", encoding="utf-8") as stream:
            data = stream.readline()
    delimiter = str(sniffer.sniff(data).delimiter)
    return delimiter


@lru_cache(maxsize=1)
def get_crops_properties() -> dict:
    """
    Return a dictionary with crop names as keys and IAM labels as values
    relating to land use change CO2 per crop type
    :return: dict
    """
    return load_yaml_cached(CROPS_PROPERTIES)


@lru_cache(maxsize=8)
def get_oil_product_volumes(model) -> pd.DataFrame:
    """
    Load the file `oil_product_volumes.csv` that contains recent oil product volumes
    consumed in each country. This file is used to estimate the split of gasoline, diesel, LPG and kerosene
    from the `liquid fossil` category in the IAM data.
    """
    filepath = DATA_DIR / "fuels" / "oil_product_volumes.csv"
    df = pd.read_csv(
        filepath,
        delimiter=get_delimiter(filepath=filepath),
        low_memory=False,
        na_filter=False,
    )

    geo = Geomap(model=model)

    df["region"] = df.apply(lambda x: geo.ecoinvent_to_iam_location(x.country), axis=1)
    df = df.drop("country", axis=1)
    df = df.groupby(["region"]).sum()
    # add the world
    df.loc["World"] = df.sum()
    # normalize by the sum
    df = df.div(df.sum(axis=1), axis=0)

    return df


@lru_cache(maxsize=1)
def get_metals_intensity_factors_data() -> xr.DataArray:
    """
    Read the materials intensity factors csv file and return an `xarray` with dimensions:

    * year
    * metal
    * origin_val
    * variable

    This data is further used in metals.py.
    """

    filepath = Path(DATA_DIR / "metals" / "metals_db.csv")
    df = pd.read_csv(filepath)
    from ..materials.metals_rules import MetalsConfigError, INTENSITY_UNITS

    keys = ["metal", "origin_var", "year"]
    df["year"] = pd.to_numeric(df["year"], errors="raise")
    if not np.isfinite(df["year"]).all() or (df["year"] % 1 != 0).any():
        raise MetalsConfigError("Metal intensity years must be finite integers.")
    if df[keys + ["unit"]].isna().any().any() or df.duplicated(keys).any():
        raise MetalsConfigError(
            "Metal intensities require unique, complete metal/technology/year keys."
        )
    units = df.groupby("origin_var")["unit"].agg(set)
    if any(len(values) != 1 or not values <= INTENSITY_UNITS for values in units):
        raise MetalsConfigError("Metal intensities have unknown or inconsistent units.")
    values = df[["mean", "median", "min", "max"]].apply(pd.to_numeric, errors="raise")
    if (
        not np.isfinite(values.to_numpy()).all()
        or (values < 0).any().any()
        or (values["median"] < values["min"]).any()
        or (values["median"] > values["max"]).any()
    ):
        raise MetalsConfigError(
            "Metal intensities must be finite, nonnegative, and have min <= median <= max."
        )
    df[values.columns] = values
    source_years = df.groupby(["metal", "origin_var"])["year"].agg(["min", "max"])
    df = df.melt(
        id_vars=["metal", "year", "origin_var"],
        value_vars=["mean", "median", "min", "max"],
    )

    array = (
        df.groupby(["metal", "origin_var", "year", "variable"])
        .mean()["value"]
        .to_xarray()
    )

    # Interpolate only between observations. Endpoint filling supports array
    # selection; consumers must check the per-series observation range before
    # applying an intensity. A global year range is not evidence for every pair.
    array = array.interpolate_na(dim="year", method="linear")
    array = array.bfill(dim="year")
    array = array.ffill(dim="year")
    # Absent metal/technology pairs remain missing; measured zero is meaningful.
    array = array.assign_coords(
        source_year_min=source_years["min"].to_xarray(),
        source_year_max=source_years["max"].to_xarray(),
        intensity_unit=(
            "origin_var",
            [next(iter(units.loc[v])) for v in array.origin_var.values],
        ),
    )

    return array


@lru_cache(maxsize=8)
def get_gains_IAM_data(model, gains_scenario):
    filepath = Path(
        DATA_DIR / "GAINS_emission_factors" / "iam_data" / gains_scenario
    ).glob("*")

    list_arrays = []

    for file in filepath:
        df = pd.read_csv(
            file, sep=get_delimiter(filepath=file), encoding="utf-8", low_memory=False
        )
        df = df.rename(columns={"Region": "region", "EMF30 Sector": "sector"})
        df = df.rename(columns={str(v): int(v) for v in range(1990, 2055, 5)})

        df["pollutant"] = file.stem

        array = (
            df.melt(
                id_vars=["region", "sector", "pollutant"],
                value_vars=range(1990, 2055, 5),
                var_name="year",
                value_name="value",
            )
            .groupby(["region", "sector", "year", "pollutant"])["value"]
            .mean()
            .to_xarray()
        )

        array = array.interpolate_na(
            dim="year", method="nearest", fill_value="extrapolate"
        )
        array = array.bfill(dim="year")
        array = array.ffill(dim="year")

        list_arrays.append(array)

    # Pollutant tables cover different sectors; retain their union explicitly
    # rather than relying on xarray's changing alignment defaults.
    arr = xr.concat(list_arrays, dim="pollutant", join="outer")

    return _map_gains_regions(arr, load_yaml_cached(GAINS_GEO_MAP), model)


def _map_gains_regions(data: xr.DataArray, geo_map: dict, model: str) -> xr.DataArray:
    """Sum absolute emissions for disjoint IAM region groups.

    Keep each shared GAINS series in a single group until the emissions
    transformation converts absolute totals to scaling factors.
    """
    sources_by_group = {}
    group_by_target = {}
    for source in data.region.values:
        mapping = geo_map[source][model]
        targets = (mapping,) if isinstance(mapping, str) else tuple(sorted(set(mapping)))
        if not targets:
            raise ValueError(f"No GAINS region targets for {source!r} in {model!r}.")
        for target in targets:
            if group_by_target.setdefault(target, targets) != targets:
                raise ValueError(
                    f"Overlapping GAINS region groups for {model!r}: {target!r}."
                )
        sources_by_group.setdefault(targets, []).append(source)

    shared = {}
    groups = []
    for targets, sources in sources_by_group.items():
        if len(targets) == 1:
            group = targets[0]
        else:
            group = f"GAINS:{'+'.join(targets)}"
            shared[group] = targets
        values = data.sel(region=sources).sum("region", skipna=True, min_count=1)
        groups.append(values.expand_dims(region=[group]))

    result = xr.concat(groups, dim="region").transpose(*data.dims)
    if shared:
        result.attrs[GAINS_SHARED_REGIONS_ATTR] = shared
    return result


def fix_efficiencies(data: xr.DataArray, min_year: int) -> xr.DataArray:
    """
    Fix the efficiency data to ensure plausibility.

    """

    # If we are looking at a year post 2020
    # and the ratio in efficiency change is inferior to 1
    # we correct it to 1, as we do not accept
    # that efficiency degrades over time
    data.loc[dict(year=[y for y in data.year.values if y > 2020])] = np.clip(
        data.loc[dict(year=[y for y in data.year.values if y > 2020])],
        1,
        None,
    )

    # Inversely, if we are looking at a year prior to 2020
    # and the ratio in efficiency change is superior to 1
    # we correct it to 1, as we do not accept
    # that efficiency in the past was higher than now
    data.loc[dict(year=[y for y in data.year.values if y < 2020])] = np.clip(
        data.loc[dict(year=[y for y in data.year.values if y < 2020])],
        None,
        1,
    )

    # ensure that efficiency can not decrease over time
    while data.diff(dim="year").min().values < 0:
        diff = data.diff(dim="year")
        diff = xr.concat([data.sel(year=min_year), diff], dim="year")
        diff.values[diff.values > 0] = 0
        diff *= -1
        data += diff

    # convert NaNs
    # back-fill missing values with nearest available
    data = data.fillna(data.ffill(dim="variables"))
    # forward-fill missing values with nearest available
    data = data.fillna(data.bfill(dim="variables"))
    data = data.fillna(1)

    # only consider efficiency change between
    # 50% and 300% relative to 2020
    data.values = np.clip(data, 0.5, None)
    data.values = np.clip(data, None, 2)

    return data


def flatten(list_to_flatten):
    rt = []
    for i in list_to_flatten:
        if isinstance(i, list):
            rt.extend(flatten(i))
        else:
            rt.append(i)
    return rt


def cdr_alias_candidates(spec: CDRAliasSpec) -> List[str]:
    """List names to load; plain lists add components, fallback lists choose one."""
    if isinstance(spec, str):
        return [spec]
    if isinstance(spec, dict):
        if set(spec) != {"fallback"}:
            raise ValueError("CDR alias mappings must contain only 'fallback'.")
        candidates = spec["fallback"]
        if not isinstance(candidates, list) or not candidates:
            raise ValueError("CDR fallback aliases require a nonempty ordered list.")
    elif isinstance(spec, list):
        candidates = spec
    else:
        raise ValueError(
            "CDR aliases must be names, additive lists or fallback mappings."
        )
    if any(not isinstance(name, str) or not name.strip() for name in candidates):
        raise ValueError("CDR alias candidates must be nonempty variable names.")
    return list(candidates)


def _read_tabular_from_resource(resource) -> pd.DataFrame:
    """Read a binary resource as CSV, fall back to Excel."""
    raw = resource.raw_read()
    try:
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            text = raw.decode("latin-1")
        sample = text.splitlines()[0] if text else ""
        delimiter = csv.Sniffer().sniff(sample).delimiter if sample else ","
        return pd.read_csv(BytesIO(raw), delimiter=delimiter)
    except Exception:
        return pd.read_excel(BytesIO(raw))


def _apply_headers(df: pd.DataFrame, resource) -> pd.DataFrame:
    """Assign headers from the resource if present; raise a clear error if mismatched."""
    try:
        if hasattr(resource, "headers") and resource.headers:
            df.columns = resource.headers
    except ValueError as err:
        raise ValueError(
            "The number of headers in the scenario data file is not correct. "
            "Check that the values in the scenario data file are separated by commas, not semicolons."
        ) from err
    return df


def _to_xarray(subset: pd.DataFrame) -> Any:
    """
    Common path: melt -> groupby mean -> to_xarray, set dtypes and add 'unit' attrs.
    Expects columns: region, variables, unit, plus wide 'year' columns.
    """
    arr = (
        subset.melt(
            id_vars=["region", "variables", "unit"],
            var_name="year",
            value_name="value",
        )[["region", "variables", "year", "value"]]
        .groupby(["region", "variables", "year"])["value"]
        .mean()
        .to_xarray()
    )
    # types
    arr = arr.astype(np.float64)
    arr.coords["year"] = arr.coords["year"].astype(np.int64)

    # add units per variable
    units = subset.groupby("variables")["unit"].first().to_dict()
    arr.attrs["unit"] = units
    return arr


def _pv_variable_map(cfg: Dict) -> Dict[str, str]:
    """
    Map internal variable names -> external variable labels for production volume.
    """
    out = {}
    for k, v in cfg.get("production pathways", {}).items():
        try:
            out[k] = v["production volume"]["variable"]
        except KeyError:
            continue
    return out


def _efficiency_variables(cfg: Dict) -> Dict[str, List[str]]:
    """
    Collect all efficiency variable labels grouped by a key (pathway or market group).
    Returns dict of group_name -> [external variable labels].
    """
    groups: Dict[str, List[str]] = {}

    # from production pathways
    for k, v in cfg.get("production pathways", {}).items():
        vars_ = []
        for e in v.get("efficiency", []):
            if "variable" in e:
                vars_.append(e["variable"])
        if vars_:
            groups[k] = vars_

    # from markets (a list of dicts, each possibly with 'efficiency': [ ... ])
    for m_idx, market in enumerate(cfg.get("markets", []) or []):
        vars_ = []
        for e in market.get("efficiency", []):
            if "variable" in e:
                vars_.append(e["variable"])
        if vars_:
            groups[f"market {m_idx}"] = vars_

    return groups


def _efficiency_ref_years(cfg: Dict) -> Dict[str, Dict[str, Any]]:
    """
    Build {variable_label: {'reference year': int|None, 'absolute': bool}}
    from both production pathways and markets.
    """
    ref_years: Dict[str, Dict[str, Any]] = {}

    # production pathways
    for v in cfg.get("production pathways", {}).values():
        for e in v.get("efficiency", []):
            var = e.get("variable")
            if var:
                ref_years[var] = {
                    "reference year": e.get("reference year", None),
                    "absolute": bool(e.get("absolute", False)),
                }

    # markets
    for market in cfg.get("markets", []) or []:
        for e in market.get("efficiency", []):
            var = e.get("variable")
            if var:
                ref_years[var] = {
                    "reference year": e.get("reference year", None),
                    "absolute": bool(e.get("absolute", False)),
                }

    return ref_years


class IAMDataCollection:
    """
    :var model: name of the IAM model (e.g., "remind")
    :var pathway: name of the IAM scenario (e.g., "SSP2-Base")
    :var year: year to produce the database for
    :var system_model: "cutoff" or "consequential".
    """

    def __init__(
        self,
        model: str,
        pathway: str,
        year: int,
        filepath_iam_files: Path,
        key: bytes,
        external_scenarios: dict = None,
        system_model: str = "cutoff",
        system_model_args: dict = None,
        gains_scenario: str = "CLE",
        use_absolute_efficiency: bool = False,
    ) -> None:
        self.model = model
        self.pathway = pathway
        self.year = year
        self.external_scenarios = external_scenarios
        self.system_model_args = system_model_args
        self.use_absolute_efficiency = use_absolute_efficiency
        self.gains_scenario = gains_scenario
        self.system_model = system_model
        self.min_year = 2005
        self.max_year = 2100
        self.filepath_iam_files = filepath_iam_files
        key = key or None

        electricity_prod_vars = self.__get_iam_variable_labels(
            IAM_ELEC_VARS, variable="iam_aliases"
        )
        electricity_eff_vars = self.__get_iam_variable_labels(
            IAM_ELEC_VARS, variable="eff_aliases"
        )

        fuel_prod_vars = self.__get_iam_variable_labels(
            IAM_FUELS_VARS, variable="iam_aliases"
        )

        fuel_eff_vars = self.__get_iam_variable_labels(
            IAM_FUELS_VARS, variable="eff_aliases"
        )

        cement_prod_vars = self.__get_iam_variable_labels(
            IAM_CEMENT_VARS, variable="iam_aliases"
        )

        cement_energy_vars = self.__get_iam_variable_labels(
            IAM_CEMENT_VARS, variable="energy_use_aliases"
        )

        cement_eff_vars = self.__get_iam_variable_labels(
            IAM_CEMENT_VARS, variable="eff_aliases"
        )

        steel_prod_vars = self.__get_iam_variable_labels(
            IAM_STEEL_VARS, variable="iam_aliases"
        )

        steel_energy_vars = self.__get_iam_variable_labels(
            IAM_STEEL_VARS, variable="energy_use_aliases"
        )

        steel_eff_vars = self.__get_iam_variable_labels(
            IAM_STEEL_VARS, variable="eff_aliases"
        )

        cdr_prod_vars = self.__get_iam_variable_labels(
            IAM_CDR_VARS, variable="iam_aliases"
        )

        cdr_energy_vars = self.__get_cdr_energy_variable_labels(IAM_CDR_VARS)
        cdr_efficiency_vars = self.__get_cdr_energy_variable_labels(
            IAM_CDR_VARS, variable="efficiency_use_aliases"
        )
        cdr_energy_use_vars = self.__flatten_cdr_energy_variable_labels(cdr_energy_vars)
        cdr_efficiency_use_vars = self.__flatten_cdr_energy_variable_labels(
            cdr_efficiency_vars
        )

        biomass_prod_vars = self.__get_iam_variable_labels(
            IAM_BIOMASS_VARS, variable="iam_aliases"
        )

        biomass_eff_vars = self.__get_iam_variable_labels(
            IAM_BIOMASS_VARS, variable="eff_aliases"
        )

        land_use_vars = self.__get_iam_variable_labels(
            IAM_CROPS_VARS, variable="land_use"
        )
        land_use_change_vars = self.__get_iam_variable_labels(
            IAM_CROPS_VARS, variable="land_use_change"
        )

        heat_mapping = load_heat_mapping(IAM_HEATING_VARS, self.model)
        heat_raw_vars = heat_expression_variables(heat_mapping)

        final_energy_vars = self.__get_iam_variable_labels(
            IAM_FINAL_ENERGY_VARS, variable="iam_aliases"
        )

        other_vars = self.__get_iam_variable_labels(
            IAM_OTHER_VARS, variable="iam_aliases"
        )

        roadfreight_prod_vars = self.__get_iam_variable_labels(
            IAM_TRANS_ROADFREIGHT_VARS, variable="iam_aliases"
        )

        roadfreight_energy_vars = self.__get_iam_variable_labels(
            IAM_TRANS_ROADFREIGHT_VARS, variable="energy_use_aliases"
        )

        roadfreight_intensity_vars = self.__get_iam_variable_labels(
            IAM_TRANS_ROADFREIGHT_VARS, variable="energy_intensity_aliases"
        )

        railfreight_prod_vars = self.__get_iam_variable_labels(
            IAM_TRANS_RAILFREIGHT_VARS, variable="iam_aliases"
        )

        railfreight_energy_vars = self.__get_iam_variable_labels(
            IAM_TRANS_RAILFREIGHT_VARS, variable="energy_use_aliases"
        )

        passenger_rail_prod_vars = self.__get_iam_variable_labels(
            IAM_TRANS_PASSENGER_RAIL_VARS, variable="iam_aliases"
        )

        passenger_rail_energy_vars = self.__get_iam_variable_labels(
            IAM_TRANS_PASSENGER_RAIL_VARS, variable="energy_use_aliases"
        )

        seafreight_prod_vars = self.__get_iam_variable_labels(
            IAM_TRANS_SEAFREIGHT_VARS, variable="iam_aliases"
        )

        seafreight_energy_vars = self.__get_iam_variable_labels(
            IAM_TRANS_SEAFREIGHT_VARS, variable="energy_use_aliases"
        )

        passenger_cars_prod_vars = self.__get_iam_variable_labels(
            IAM_TRANS_PASS_CARS_VARS, variable="iam_aliases"
        )

        passenger_cars_energy_vars = self.__get_iam_variable_labels(
            IAM_TRANS_PASS_CARS_VARS, variable="energy_use_aliases"
        )

        passenger_cars_intensity_vars = self.__get_iam_variable_labels(
            IAM_TRANS_PASS_CARS_VARS, variable="energy_intensity_aliases"
        )

        passenger_cars_intensity_fallback_vars = self.__get_iam_variable_labels(
            IAM_TRANS_PASS_CARS_VARS, variable="energy_intensity_fallback_aliases"
        )

        bus_prod_vars = self.__get_iam_variable_labels(
            IAM_TRANS_BUS_VARS, variable="iam_aliases"
        )

        bus_energy_vars = self.__get_iam_variable_labels(
            IAM_TRANS_BUS_VARS, variable="energy_use_aliases"
        )

        two_wheelers_prod_vars = self.__get_iam_variable_labels(
            IAM_TRANS_TWO_WHEELERS_VARS, variable="iam_aliases"
        )

        two_wheelers_energy_vars = self.__get_iam_variable_labels(
            IAM_TRANS_TWO_WHEELERS_VARS, variable="energy_use_aliases"
        )

        # Collect aliases in declaration order, then flatten additive lists.

        new_vars = flatten(
            chain(
                electricity_prod_vars.values(),
                electricity_eff_vars.values(),
                fuel_prod_vars.values(),
                fuel_eff_vars.values(),
                cement_prod_vars.values(),
                cement_energy_vars.values(),
                cement_eff_vars.values(),
                steel_prod_vars.values(),
                steel_energy_vars.values(),
                [cdr_alias_candidates(v) for v in cdr_prod_vars.values()],
                [cdr_alias_candidates(v) for v in cdr_energy_use_vars.values()],
                [cdr_alias_candidates(v) for v in cdr_efficiency_use_vars.values()],
                biomass_prod_vars.values(),
                biomass_eff_vars.values(),
                land_use_vars.values(),
                land_use_change_vars.values(),
                heat_raw_vars,
                other_vars.values(),
                roadfreight_prod_vars.values(),
                roadfreight_energy_vars.values(),
                roadfreight_intensity_vars.values(),
                railfreight_prod_vars.values(),
                railfreight_energy_vars.values(),
                passenger_rail_prod_vars.values(),
                passenger_rail_energy_vars.values(),
                seafreight_prod_vars.values(),
                seafreight_energy_vars.values(),
                passenger_cars_prod_vars.values(),
                passenger_cars_energy_vars.values(),
                passenger_cars_intensity_vars.values(),
                passenger_cars_intensity_fallback_vars.values(),
                bus_prod_vars.values(),
                bus_energy_vars.values(),
                two_wheelers_prod_vars.values(),
                two_wheelers_energy_vars.values(),
            )
        )

        # if "liquid fossil fuels" is in the list of fuel variables
        # we add the split of gasoline, diesel, LPG and kerosene
        # to `data`, because it means it's not already in the IAM file.

        data = self.__get_iam_data(
            key=key,
            filedir=filepath_iam_files,
            variables=new_vars,
            split_fossil_liquid_fuels=(
                {
                    k: v
                    for k, v in fuel_prod_vars.items()
                    if k
                    in [
                        "gasoline",
                        "diesel",
                        "kerosene",
                        "liquid fossil fuels",
                        "heavy fuel oil",
                        "liquefied petroleum gas",
                    ]
                }
                if "liquid fossil fuels" in fuel_prod_vars
                else None
            ),
        )

        self.data = data

        reported_cdr_gaps = self.__report_cdr_data_coverage(
            data, cdr_prod_vars, cdr_energy_vars, cdr_efficiency_vars
        )
        cdr_prod_vars, cdr_energy_vars, cdr_efficiency_vars = (
            self.__resolve_cdr_alias_fallbacks(
                data,
                cdr_prod_vars,
                cdr_energy_vars,
                cdr_efficiency_vars,
                reported_missing_variables=reported_cdr_gaps,
            )
        )
        cdr_energy_use_vars = self.__flatten_cdr_energy_variable_labels(cdr_energy_vars)
        cdr_efficiency_energy_vars = self.__group_cdr_energy_variable_labels(
            cdr_energy_vars
        )
        cdr_efficiency_index_vars = self.__group_cdr_energy_variable_labels(
            cdr_efficiency_vars
        )

        self.regions = data.region.values.tolist()
        self.system_model = system_model
        # Inputs retained before normalization/marginalization allow validation
        # to recompute consequential mixes independently from the arrays used
        # by transformations.
        self._validation_market_inputs = {}
        self._validation_market_oracles = {}

        self.gains_data_IAM = get_gains_IAM_data(
            self.model, gains_scenario=gains_scenario
        )

        self.electricity_mix = self.__fetch_market_data(
            data=data,
            input_vars=electricity_prod_vars,
            system_model=self.system_model,
            sector="electricity",
        )

        self.petrol_blend = self.__fetch_market_data(
            data=data,
            input_vars={
                k: v
                for k, v in fuel_prod_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in [
                        "gasoline",
                        "ethanol",
                        "methanol",
                        "bioethanol",
                        "petrol,",
                    ]
                )
            },
            system_model=self.system_model,
            sector="petrol",
        )

        self.diesel_blend = self.__fetch_market_data(
            data=data,
            input_vars={
                k: v
                for k, v in fuel_prod_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in [
                        "diesel",
                        "biodiesel",
                    ]
                )
            },
            system_model=self.system_model,
            sector="diesel",
        )

        self.natural_gas_blend = self.__fetch_market_data(
            data=data,
            input_vars={
                k: v
                for k, v in fuel_prod_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in ["biogas", "methane", "natural gas", "biomethane"]
                )
            },
            system_model=self.system_model,
            sector="gas",
        )

        self.hydrogen_blend = self.__fetch_market_data(
            data=data,
            input_vars={
                k: v
                for k, v in fuel_prod_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in [
                        "hydrogen",
                    ]
                )
            },
            system_model=self.system_model,
            sector="hydrogen",
        )

        self.kerosene_blend = self.__fetch_market_data(
            data=data,
            input_vars={
                k: v
                for k, v in fuel_prod_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in [
                        "kerosene",
                    ]
                )
            },
            system_model=self.system_model,
            sector="kerosene",
        )

        self.lpg_blend = self.__fetch_market_data(
            data=data,
            input_vars={
                k: v
                for k, v in fuel_prod_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in [
                        "liquefied petroleum gas",
                    ]
                )
            },
            system_model=self.system_model,
            sector="lpg",
        )

        self.cement_technology_mix = self.__fetch_market_data(
            data=data,
            input_vars=cement_prod_vars,
            system_model=self.system_model,
            sector="cement",
        )
        self.steel_technology_mix = self.__fetch_market_data(
            data=data,
            input_vars=steel_prod_vars,
            system_model=self.system_model,
            sector="steel",
        )
        self.cdr_technology_mix = self.__fetch_market_data(
            data=data,
            input_vars=cdr_prod_vars,
            system_model=self.system_model,
            sector="cdr",
            reported_missing_variables=reported_cdr_gaps,
        )

        self.biomass_mix = self.__fetch_market_data(
            data=data,
            input_vars=biomass_prod_vars,
            system_model=self.system_model,
            sector="biomass",
        )

        self.other_vars = self.__fetch_market_data(
            data=data,
            input_vars=other_vars,
            normalize=False,
            system_model="cutoff",
        )

        self.road_freight_fleet = self.__fetch_market_data(
            data=data,
            input_vars=roadfreight_prod_vars,
            system_model=self.system_model,
            sector="road transport",
        )

        self.rail_freight_fleet = self.__fetch_market_data(
            data=data,
            input_vars=railfreight_prod_vars,
            system_model=self.system_model,
            sector="rail transport",
        )

        # Keep the reported passenger-km and traction energy separate.
        # There is no matching diesel-only passenger-km inventory yet.
        self.passenger_rail_service = self.__fetch_market_data(
            data=data,
            input_vars=passenger_rail_prod_vars,
            normalize=False,
        )
        self.passenger_rail_energy_use = self.__fetch_market_data(
            data=data,
            input_vars=passenger_rail_energy_vars,
            normalize=False,
        )

        self.sea_freight_fleet = self.__fetch_market_data(
            data=data,
            input_vars=seafreight_prod_vars,
            system_model=self.system_model,
            sector="sea transport",
        )

        self.passenger_car_stock = None
        car_service_vars = passenger_cars_prod_vars
        car_stock_vars = self.get_vehicle_stock_labels(data, passenger_cars_prod_vars)
        if car_stock_vars:
            self.passenger_car_stock = self.__fetch_market_data(
                data=data,
                input_vars=car_stock_vars,
                normalize=False,
            )
            stock = self.passenger_car_stock
            # Equal mileage per in-use car: vehicle shares are also km shares.
            self.passenger_car_fleet = (
                (stock / stock.sum(dim="variables"))
                .fillna(0)
                .assign_attrs(unit=dict.fromkeys(stock.variables.values, "1"))
            )
            car_service_vars = {}
        else:
            self.passenger_car_fleet = self.__fetch_market_data(
                data=data,
                input_vars=car_service_vars,
                system_model=self.system_model,
                sector="passenger car",
            )

        self.bus_fleet = self.__fetch_market_data(
            data=data,
            input_vars=bus_prod_vars,
            system_model=self.system_model,
            sector="passenger bus",
        )

        self.two_wheelers_fleet = self.__fetch_market_data(
            data=data,
            input_vars=two_wheelers_prod_vars,
            system_model=self.system_model,
            sector="two-wheeler",
        )

        heat_layers, self.heat_diagnostics = evaluate_heat_layers(data, heat_mapping)
        self.buildings_heat_end_use = heat_layers["buildings_end_use"]
        self.industrial_heat_end_use = heat_layers["industrial_end_use"]
        self.secondary_heat_supply = heat_layers["secondary_supply"]

        # Third-party integrations historically accessed these two attributes.
        # Keep the names as aliases while the premise heat transformation uses
        # the explicit layer names above.
        self.buildings_heating_mix = self.buildings_heat_end_use
        self.industrial_heat_mix = self.industrial_heat_end_use

        self.final_energy_use = self.__fetch_market_data(
            data=data,
            input_vars=final_energy_vars,
        )

        self.cdr_energy_use = self.__fetch_market_data(
            data=data,
            input_vars=cdr_energy_use_vars,
            normalize=False,
            reported_missing_variables=reported_cdr_gaps,
        )

        self.electricity_technology_efficiencies = self.get_iam_efficiencies(
            data=data,
            efficiency_labels=electricity_eff_vars,
            use_absolute_efficiency=self.use_absolute_efficiency,
        )

        self.cement_technology_efficiencies = self.get_iam_efficiencies(
            data=data,
            efficiency_labels=cement_eff_vars,
            energy_labels=cement_energy_vars,
            production_labels=cement_prod_vars,
        )

        self.steel_technology_efficiencies = self.get_iam_efficiencies(
            data=data,
            production_labels=steel_prod_vars,
            energy_labels=steel_energy_vars,
            efficiency_labels=steel_eff_vars,
        )

        self.petrol_technology_efficiencies = self.get_iam_efficiencies(
            data=data,
            efficiency_labels={
                k: v
                for k, v in fuel_eff_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in ["gasoline", "ethanol", "methanol", "bioethanol"]
                )
            },
        )

        self.diesel_technology_efficiencies = self.get_iam_efficiencies(
            data=data,
            efficiency_labels={
                k: v
                for k, v in fuel_eff_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in [
                        "diesel",
                        "biodiesel",
                    ]
                )
            },
        )

        self.gas_technology_efficiencies = self.get_iam_efficiencies(
            data=data,
            efficiency_labels={
                k: v
                for k, v in fuel_eff_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in ["biogas", "methane", "natural gas", "biomethane"]
                )
            },
        )

        self.hydrogen_technology_efficiencies = self.get_iam_efficiencies(
            data=data,
            efficiency_labels={
                k: v
                for k, v in fuel_eff_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in [
                        "hydrogen",
                    ]
                )
            },
        )

        self.kerosene_technology_efficiencies = self.get_iam_efficiencies(
            data=data,
            efficiency_labels={
                k: v
                for k, v in fuel_eff_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in [
                        "kerosene",
                    ]
                )
            },
        )

        self.lpg_technology_efficiencies = self.get_iam_efficiencies(
            data=data,
            efficiency_labels={
                k: v
                for k, v in fuel_eff_vars.items()
                if any(
                    k.lower().startswith(x)
                    for x in [
                        "liquefied petroleum gas",
                    ]
                )
            },
        )

        self.cdr_technology_efficiencies = self.get_iam_efficiencies_by_carrier(
            data=data,
            production_labels=cdr_prod_vars,
            energy_labels_by_carrier=cdr_efficiency_energy_vars,
            efficiency_labels_by_carrier=cdr_efficiency_index_vars,
            reported_missing_variables=reported_cdr_gaps,
        )

        self.road_freight_efficiencies = self.get_vehicle_efficiencies(
            data=data,
            production_labels=roadfreight_prod_vars,
            energy_labels=roadfreight_energy_vars,
            intensity_labels=roadfreight_intensity_vars,
        )
        # we may want to limit the efficiency change for vehicles
        # as we know those won't improve a lot more in the future
        if (
            self.road_freight_efficiencies is not None
            and self.use_absolute_efficiency == False
        ):
            self.road_freight_efficiencies = self.road_freight_efficiencies.clip(
                None, 1.25
            )

        self.rail_freight_efficiencies = self.get_transport_efficiencies(
            data=data,
            production_labels=railfreight_prod_vars,
            energy_labels=railfreight_energy_vars,
        )

        self.sea_freight_efficiencies = self.get_iam_efficiencies(
            data=data,
            production_labels=seafreight_prod_vars,
            energy_labels=seafreight_energy_vars,
        )
        # we may want to limit the efficiency change for vehicles
        # as we know those won't improve a lot more in the future
        if (
            self.sea_freight_efficiencies is not None
            and self.use_absolute_efficiency == False
        ):
            self.sea_freight_efficiencies = self.sea_freight_efficiencies.clip(
                None, 1.25
            )

        self.passenger_car_efficiencies = self.get_vehicle_efficiencies(
            data=data,
            production_labels=car_service_vars,
            energy_labels=passenger_cars_energy_vars,
            intensity_labels=passenger_cars_intensity_vars,
            intensity_fallback_labels=passenger_cars_intensity_fallback_vars,
        )
        # we may want to limit the efficiency change for vehicles
        # as we know those won't improve a lot more in the future
        if (
            self.passenger_car_efficiencies is not None
            and self.use_absolute_efficiency == False
        ):
            self.passenger_car_efficiencies = self.passenger_car_efficiencies.clip(
                None, 1.25
            )

        self.bus_efficiencies = self.get_transport_efficiencies(
            data=data,
            production_labels=bus_prod_vars,
            energy_labels=bus_energy_vars,
        )
        # we may want to limit the efficiency change for vehicles
        # as we know those won't improve a lot more in the future
        if self.bus_efficiencies is not None and self.use_absolute_efficiency == False:
            self.bus_efficiencies = self.bus_efficiencies.clip(None, 1.25)

        self.two_wheelers_efficiencies = self.get_iam_efficiencies(
            data=data,
            production_labels=two_wheelers_prod_vars,
            energy_labels=two_wheelers_energy_vars,
        )
        # we may want to limit the efficiency change for vehicles
        # as we know those won't improve a lot more in the future
        if (
            self.two_wheelers_efficiencies is not None
            and self.use_absolute_efficiency == False
        ):
            self.two_wheelers_efficiencies = self.two_wheelers_efficiencies.clip(
                None, 1.25
            )

        self.land_use = self.__get_iam_production_volumes(
            data=data, input_vars=land_use_vars, fill=True
        )

        self.land_use_change = self.__get_iam_production_volumes(
            data=data, input_vars=land_use_change_vars, fill=True
        )

        self.metals_intensity_factors = get_metals_intensity_factors_data()

        self.production_volumes = self.__get_iam_production_volumes(
            data=data,
            reported_missing_variables=reported_cdr_gaps,
            input_vars={
                **electricity_prod_vars,
                **fuel_prod_vars,
                **cement_prod_vars,
                **steel_prod_vars,
                **cdr_prod_vars,
                **biomass_prod_vars,
                **roadfreight_prod_vars,
                **railfreight_prod_vars,
                **seafreight_prod_vars,
                **car_service_vars,
                **bus_prod_vars,
                **two_wheelers_prod_vars,
                **final_energy_vars,
            },
        )

        heat_production_volumes = [
            array
            for array in (
                self.buildings_heat_end_use,
                self.industrial_heat_end_use,
                self.secondary_heat_supply,
            )
            if array is not None
        ]
        if heat_production_volumes:
            arrays = (
                [self.production_volumes] if self.production_volumes is not None else []
            )
            self.production_volumes = xr.concat(
                [*arrays, *heat_production_volumes], dim="variables"
            )

        self.coal_power_plants = self.fetch_external_data_coal_power_plants()

        self.battery_mobile_scenarios = (
            self.fetch_external_data_battery_mobile_scenarios()
        )
        self.battery_stationary_scenarios = (
            self.fetch_external_data_battery_stationary_scenarios()
        )

    def fetch_external_data_battery_mobile_scenarios(self):
        """
        Fetch external data on mobile battery scenarios.
        """
        if not BATTERY_MOBILE_SCENARIO_DATA.is_file():
            return None

        data = pd.read_csv(
            BATTERY_MOBILE_SCENARIO_DATA,
            delimiter=get_delimiter(filepath=BATTERY_MOBILE_SCENARIO_DATA),
            low_memory=False,
            na_filter=False,
        )

        # Preserve solid-state chemistry identities. Missing inventories are
        # reported by the market update; they are not sodium-ion batteries.

        # add NMC900 to NMC900-Si
        data.loc[data["chemistry"] == "NMC900", "chemistry"] = "NMC900-Si"

        return (
            data.groupby(
                [
                    "scenario",
                    "chemistry",
                    "year",
                ]
            )
            .sum()["value"]
            .to_xarray()
        )

    def fetch_external_data_battery_stationary_scenarios(
        self, exclude_chemistries: List[str] = None
    ):
        """
        Fetch external data on stationary battery scenarios.
        """

        if not BATTERY_STATIONARY_SCENARIO_DATA.is_file():
            return None

        data = pd.read_csv(
            BATTERY_STATIONARY_SCENARIO_DATA,
            delimiter=get_delimiter(filepath=BATTERY_STATIONARY_SCENARIO_DATA),
            low_memory=False,
            na_filter=False,
        )

        if exclude_chemistries is not None:
            data = data[~data["chemistry"].isin(exclude_chemistries)]

        grouped_data = (
            data.groupby(
                [
                    "scenario",
                    "chemistry",
                    "year",
                ]
            )["value"]
            .sum()
            .reset_index()
        )

        total_shares = (
            grouped_data.groupby(["scenario", "year"])["value"].sum().reset_index()
        )
        total_shares = total_shares.rename(columns={"value": "total_share"})

        merged_data = pd.merge(grouped_data, total_shares, on=["scenario", "year"])

        # Scale the remaining shares so that they sum up to one
        merged_data["scaled_value"] = merged_data["value"] / merged_data["total_share"]

        xarray_data = merged_data.set_index(["scenario", "chemistry", "year"])[
            "scaled_value"
        ].to_xarray()

        return xarray_data

    @staticmethod
    def __as_list(value: Any) -> List[Any]:
        if value is None:
            return []
        if isinstance(value, list):
            return value
        return [value]

    def __get_iam_variable_labels(
        self, filepath: Path, variable: str
    ) -> Dict[str, CDRAliasSpec]:
        """Load technology aliases for the current IAM model from YAML.

        Preserve file order and alias structures for downstream selection.

        :param filepath: mapping file to read through the YAML resource cache
        :param variable: alias group, such as iam_aliases or eff_aliases
        :return: technology labels mapped to this model's aliases
        """

        out = load_yaml_cached(filepath)

        return {
            key: values[variable][self.model]
            for key, values in out.items()
            if variable in values
            and self.model in values[variable]
            and values[variable][self.model] is not None
        }

    def __report_cdr_data_coverage(
        self, data, production_labels, energy_labels, efficiency_labels
    ):
        """Report unavailable CDR requirements once without altering their inputs.

        Related variables are explanatory context, never replacement aliases.
        Shared missing requirements retain all their technology assignments.
        """
        available = set(data.variables.values)
        mapping = load_yaml_cached(IAM_CDR_VARS)
        gaps = {}

        def collect(technology, kind, carrier, spec):
            candidates = cdr_alias_candidates(spec)
            if isinstance(spec, dict):
                if any(name in available for name in candidates):
                    return
                mode = "fallback"
            else:
                mode = "additive" if isinstance(spec, list) else "single"
            missing = tuple(name for name in candidates if name not in available)
            if not missing:
                return
            key = mode, missing
            gap = gaps.setdefault(
                key,
                {
                    "selection": mode,
                    "missing_variables": list(missing),
                    "requirements": [],
                    "available_components": [],
                    "related_variables": [],
                    "notes": [],
                    "status": "missing export",
                },
            )
            gap["requirements"].append(
                {"technology": technology, "kind": kind, "carrier": carrier}
            )
            note = (
                mapping.get(technology, {})
                .get("coverage_notes", {})
                .get(self.model, {})
            )
            for field, names in (
                ("available_components", candidates if mode == "additive" else []),
                ("related_variables", note.get("related_variables", [])),
            ):
                for name in names:
                    if name in available and name not in gap[field]:
                        gap[field].append(name)
            explanation = note.get("explanation")
            if explanation and explanation not in gap["notes"]:
                gap["notes"].append(explanation)
            if gap["available_components"]:
                gap["status"] = "missing additive components"
            elif gap["related_variables"]:
                gap["status"] = "insufficient technology detail"

        for technology, spec in production_labels.items():
            collect(technology, "production", None, spec)
        for kind, labels in (
            ("energy", energy_labels),
            ("efficiency", efficiency_labels),
        ):
            for technology, carriers in labels.items():
                for carrier, spec in carriers.items():
                    collect(technology, kind, carrier, spec)

        self.cdr_data_coverage = list(gaps.values())
        if gaps:
            print(
                f"CDR data coverage for {self.model} / {self.pathway}: "
                f"{getattr(self, 'iam_source_file', self.filepath_iam_files)}"
            )
            print(
                "Missing export: requested names are absent from this file; "
                "this does not establish that the model lacks the technology."
            )
            print(
                "Insufficient technology detail: related series exist but are "
                "not equivalent replacements. No proxy quantities are supplied "
                "for these gaps."
            )
            for gap in self.cdr_data_coverage:
                requirements = [
                    f"{r['technology']} ({r['kind']}"
                    + (f", {r['carrier']}" if r["carrier"] else "")
                    + ")"
                    for r in gap["requirements"]
                ]
                print(f"- {'; '.join(requirements)}: {gap['status']}")
                if gap["selection"] == "fallback":
                    print("  None of the alternative names is present.")
                for name in gap["missing_variables"]:
                    print(f"  Missing: {name}")
                for name in gap["available_components"]:
                    print(f"  Available additive component: {name}")
                for name in gap["related_variables"]:
                    print(f"  Related series (not substituted): {name}")
                for note in gap["notes"]:
                    print(f"  Note: {note}")
        return {
            name for gap in self.cdr_data_coverage for name in gap["missing_variables"]
        }

    def __resolve_cdr_alias_fallbacks(
        self,
        data,
        production_labels,
        energy_labels,
        efficiency_labels,
        reported_missing_variables=(),
    ):
        """Resolve explicit alternatives once for every CDR consumer.

        Availability means that the named series exists, including series whose
        observations are zero or missing. No regional or annual values are
        imputed from a lower-priority alias. Ordinary additive lists pass through.
        """
        available = set(data.variables.values)
        missing = []

        def resolve(labels, prefix=""):
            result = {}
            for label, spec in labels.items():
                candidates = cdr_alias_candidates(spec)
                if not isinstance(spec, dict):
                    result[label] = spec
                    continue
                selected = next((v for v in candidates if v in available), None)
                if selected is None:
                    if not set(candidates).issubset(reported_missing_variables):
                        missing.append(
                            f"{prefix}{label} (none of: {'; '.join(candidates)})"
                        )
                else:
                    result[label] = selected
            return result

        production = resolve(production_labels)
        energy = {
            technology: resolve(labels, f"{technology} - ")
            for technology, labels in energy_labels.items()
        }
        efficiency = {
            technology: resolve(labels, f"{technology} - ")
            for technology, labels in efficiency_labels.items()
        }
        if missing:
            print_missing_variables(missing, str(self.filepath_iam_files))
        return production, energy, efficiency

    def __get_cdr_energy_variable_labels(
        self, filepath: Path, variable: str = "energy_use_aliases"
    ) -> Dict[str, Dict[str, CDRAliasSpec]]:
        """
        Loads CDR IAM labels grouped by explicit energy carrier.

        ``carbon_dioxide_removal.yaml`` stores CDR efficiency-scaling aliases as
        technology -> carrier -> IAM model -> variable(s), unlike the shared
        sector mappings where aliases are technology -> IAM model -> variable(s).
        """

        dict_vars = {}

        out = load_yaml_cached(filepath)

        for technology, values in out.items():
            energy_aliases = values.get(variable, {})
            if not energy_aliases:
                continue

            # Backward compatibility with the previous flat model -> alias shape.
            if self.model in energy_aliases and not isinstance(
                energy_aliases[self.model], dict
            ):
                aliases = energy_aliases[self.model]
                if aliases is not None:
                    dict_vars[technology] = {"energy": aliases}
                continue

            for carrier, model_aliases in energy_aliases.items():
                if not isinstance(model_aliases, dict):
                    continue
                if (
                    self.model in model_aliases
                    and model_aliases[self.model] is not None
                ):
                    dict_vars.setdefault(technology, {})[carrier] = model_aliases[
                        self.model
                    ]

        return dict_vars

    def __flatten_cdr_energy_variable_labels(
        self, energy_labels: Dict[str, Dict[str, CDRAliasSpec]]
    ) -> Dict[str, CDRAliasSpec]:
        return {
            f"{technology} - {carrier}": aliases
            for technology, carrier_labels in energy_labels.items()
            for carrier, aliases in carrier_labels.items()
        }

    def __group_cdr_energy_variable_labels(
        self, energy_labels: Dict[str, Dict[str, Union[str, List[str]]]]
    ) -> Dict[str, Dict[str, List[str]]]:
        grouped_labels = {"electricity": {}, "heat": {}}

        for technology, carrier_labels in energy_labels.items():
            electricity_aliases = self.__as_list(carrier_labels.get("electricity"))
            if electricity_aliases:
                grouped_labels["electricity"][technology] = electricity_aliases

            heat_aliases = []
            for carrier, aliases in carrier_labels.items():
                if carrier == "electricity":
                    continue
                heat_aliases.extend(self.__as_list(aliases))

            if heat_aliases:
                grouped_labels["heat"][technology] = heat_aliases

        return grouped_labels

    def __get_iam_data(
        self,
        key: bytes,
        filedir: Path,
        variables: List,
        split_fossil_liquid_fuels: dict = None,
    ) -> xr.DataArray:
        """
        Read the IAM result file and return an `xarray` with dimensions:

        * region
        * variable
        * year

        :param key: encryption key, if provided by user
        :param filedir: file path to IAM file
        :param variables: list of variables to extract from IAM file

        :return: a multidimensional array with IAM data

        """

        # Build accepted file names based on self.model and self.pathway. IMAGE
        # files can use either premise's hyphens or the archive's underscores.
        file_stems = get_scenario_file_stems(self.model, self.pathway)
        file_name = file_stems[0]

        # Possible file extensions
        extensions = [".csv", ".mif", ".xls", ".xlsx"]

        file_path = None

        # Check for file with any of the possible extensions
        for file_stem in file_stems:
            for ext in extensions:
                potential_file_path = Path(filedir) / (file_stem + ext)
                if potential_file_path.exists():
                    file_path = potential_file_path
                    print(f"Found file: {file_path.stem}")
                    break
            if file_path is not None:
                break

        if file_path is None:
            if key is None:
                raise FileNotFoundError(
                    f"Either 1) the file {file_name} cannot found with any supported extension in {filedir}"
                    f"or 2) no decryption key provided to download the file from Zenodo. "
                    f"Please provide a decryption key or place the file in the specified directory."
                )
            else:
                # If key is provided, download the file
                download_folder = filedir
                url = get_scenario_url(self.model, self.pathway)
                file_path = download_csv(file_name + ".csv", url, download_folder)

        self.iam_source_file = file_path
        external_fingerprint = stable_fingerprint(
            getattr(self, "external_scenarios", None)
        )
        system_args_fingerprint = stable_fingerprint(
            getattr(self, "system_model_args", None)
        )
        split_fingerprint = stable_fingerprint(split_fossil_liquid_fuels)
        cache_key = None
        if (
            external_fingerprint is not None
            and system_args_fingerprint is not None
            and split_fingerprint is not None
        ):
            cache_key = (
                self.model,
                self.pathway,
                file_signature(file_path),
                external_fingerprint,
                getattr(self, "gains_scenario", "CLE"),
                getattr(self, "system_model", "cutoff"),
                system_args_fingerprint,
                getattr(self, "use_absolute_efficiency", False),
                split_fingerprint,
                secret_fingerprint(key),
            )
            cached = get_cached_iam_resource(cache_key)
            if cached is not None:
                self.min_year = max(2005, int(cached.year.values.min()))
                self.max_year = min(2100, int(cached.year.values.max()))
                return cached

        # Decrypt the file if a key is provided
        if key is not None:
            fernet_obj = Fernet(key)
            with open(file_path, "rb") as file:
                encrypted_data = file.read()

            # Decrypt data
            decrypted_data = fernet_obj.decrypt(encrypted_data)
            data = StringIO(str(decrypted_data, "latin-1"))
        else:
            # Read the file as it is if no key is provided
            with open(file_path, "rb") as file:
                encrypted_data = file.read()
                data = StringIO(str(encrypted_data, "latin-1"))

        def _year_from_col(col):
            col_str = str(col).strip()
            if col_str.isdigit():
                return int(col_str)
            try:
                return int(float(col_str))
            except (ValueError, TypeError):
                return None

        # Now that we have the file (decrypted or not), check extension and process it accordingly
        if file_path.suffix in [".csv", ".mif"]:
            print(f"Reading {file_path.stem} as CSV file")
            sample = data.readline()
            delimiter = get_delimiter(data=sample)
            data.seek(0)
            header_df = pd.read_csv(
                data,
                sep=delimiter,
                encoding="latin-1",
                nrows=0,
            )
            data.seek(0)
            header_cols = header_df.columns
            col_map = {str(c).lower(): c for c in header_cols}
            region_col = col_map.get("region") or col_map.get("regions") or "Region"
            variable_col = (
                col_map.get("variable") or col_map.get("variables") or "Variable"
            )
            unit_col = col_map.get("unit", "Unit")
            identity_cols = [
                col_map[name] for name in ("model", "scenario") if name in col_map
            ]
            year_cols = [
                c
                for c in header_cols
                if (y := _year_from_col(c)) is not None and 2005 <= y <= 2100
            ]
            usecols = [region_col, variable_col, unit_col] + identity_cols + year_cols
            dataframe = pd.read_csv(
                data,
                sep=delimiter,
                encoding="latin-1",
                usecols=usecols,
                dtype={column: str for column in identity_cols},
            )
        elif file_path.suffix in [".xls", ".xlsx"]:
            print(f"Reading {file_path.stem} as Excel file")
            header_df = pd.read_excel(file_path, nrows=0)
            header_cols = header_df.columns
            col_map = {str(c).lower(): c for c in header_cols}
            region_col = col_map.get("region") or col_map.get("regions") or "Region"
            variable_col = (
                col_map.get("variable") or col_map.get("variables") or "Variable"
            )
            unit_col = col_map.get("unit", "Unit")
            identity_cols = [
                col_map[name] for name in ("model", "scenario") if name in col_map
            ]
            year_cols = [
                c
                for c in header_cols
                if (y := _year_from_col(c)) is not None and 2005 <= y <= 2100
            ]
            # Excel IAM files can mix string metadata headers with integer year
            # headers (TIAM-UCL does this). Pandas rejects a mixed-type usecols
            # list, while a callable preserves the original column labels.
            metadata_cols = {region_col, variable_col, unit_col, *identity_cols}
            year_cols_set = set(year_cols)
            dataframe = pd.read_excel(
                file_path,
                usecols=lambda column: column in metadata_cols
                or column in year_cols_set,
                dtype={column: str for column in identity_cols},
            )
        else:
            raise ValueError(f"Unsupported file extension: {file_path.suffix}")

        # IAM files may omit these columns, but must not combine distinct runs.
        conflicts = []
        for column in identity_cols:
            labels = dataframe[column].dropna().unique()
            if len(labels) > 1:
                conflicts.append(
                    f"{column}: {', '.join(repr(label) for label in sorted(labels))}"
                )
        if conflicts:
            raise ValueError(
                f"IAM file {file_path.name!r} contains multiple models or scenarios "
                f"({'; '.join(conflicts)}). Use one model and one scenario per file."
            )

        # Validate native IAM region names before reshaping or aggregating rows.
        known_regions = list(Geomap.fetch_topology(self.model))
        regions = dataframe[region_col]
        unknown_regions = regions.loc[~regions.isin(known_regions)].unique()
        if len(unknown_regions):
            labels = sorted(
                "<missing>" if pd.isna(region) else repr(region)
                for region in unknown_regions
            )
            raise ValueError(
                f"IAM file {file_path.name!r} contains unknown regions for model "
                f"{self.model!r}: {', '.join(labels)}. "
                f"Expected region names defined in {self.model.lower()}-topology.json."
            )

        # if a column name can be an integer
        # we convert it to an integer
        new_cols = {
            c: _year_from_col(c) if _year_from_col(c) is not None else c
            for c in dataframe.columns
        }
        dataframe = dataframe.rename(columns=new_cols)

        # remove any column that is a string
        # and that is not any of "Region", "Variable", "Unit"
        for col in dataframe.columns:
            if isinstance(col, str):
                if col.lower() not in ["region", "variable", "unit"]:
                    dataframe = dataframe.drop(col, axis=1)

        # identify the lowest and highest column name that is numeric
        # and consider it the minimum year
        self.min_year = min(x for x in dataframe.columns if isinstance(x, int))
        # limit to 2005
        if self.min_year < 2005:
            self.min_year = 2005
        self.max_year = max(x for x in dataframe.columns if isinstance(x, int))
        # limit to 2100
        if self.max_year > 2100:
            self.max_year = 2100

        # remove any column that is not in the range of years
        dataframe = dataframe.loc[
            :,
            [
                c
                for c in dataframe.columns
                if isinstance(c, str)
                or (isinstance(c, int) and self.min_year <= c <= self.max_year)
            ],
        ]

        dataframe = dataframe.reset_index()

        # remove "index" column
        if "index" in dataframe.columns:
            dataframe = dataframe.drop("index", axis=1)

        # convert all column names that are string to lower case
        dataframe.columns = [
            x.lower() if isinstance(x, str) else x for x in dataframe.columns
        ]
        if "variables" in dataframe.columns and "variable" not in dataframe.columns:
            dataframe = dataframe.rename(columns={"variables": "variable"})

        # if split_fossil_liquid_fuels is not None
        # we add the split of gasoline, diesel, LPG and kerosene

        if split_fossil_liquid_fuels is not None:
            # get the split of gasoline, diesel, LPG and kerosene
            df = get_oil_product_volumes(self.model)
            variable_liquid_fuel = split_fossil_liquid_fuels["liquid fossil fuels"]

            for fuel_var, iam_var in split_fossil_liquid_fuels.items():
                if iam_var not in dataframe["variable"].unique():
                    new_fuel_df = copy.deepcopy(
                        dataframe.loc[dataframe["variable"] == variable_liquid_fuel]
                    )
                    fuel_share = df[fuel_var].reindex(new_fuel_df["region"])
                    new_fuel_df.loc[:, "variable"] = iam_var
                    cols = [c for c in new_fuel_df.columns if isinstance(c, int)]
                    new_fuel_df.loc[:, cols] = (
                        new_fuel_df.loc[:, cols].astype(float)
                        * fuel_share.values[:, np.newaxis]
                    )
                    dataframe = pd.concat([dataframe, new_fuel_df])

        # filter out unused variables
        # dataframe = dataframe.loc[dataframe["variable"].isin(variables)]

        dataframe = dataframe.rename(columns={"variable": "variables"})

        # if we find variables with the unit "PJ/yr", we convert the values
        # to EJ/yr, to be consistent with the rest of the data
        if "PJ/yr" in dataframe["unit"].unique():
            dataframe.loc[dataframe["unit"] == "PJ/yr", dataframe.columns[3:]] /= 1e3
            dataframe.loc[dataframe["unit"] == "PJ/yr", "unit"] = "EJ/yr"

        # make a list of headers that are integer
        headers = [x for x in dataframe.columns if isinstance(x, int)]

        # convert the values in these columns to numeric
        dataframe[headers] = dataframe[headers].apply(pd.to_numeric, errors="coerce")

        array = (
            dataframe.melt(
                id_vars=["region", "variables", "unit"],
                var_name="year",
                value_name="value",
            )[["region", "variables", "year", "unit", "value"]]
            .groupby(["region", "variables", "year"])["value"]
            .mean()
            .to_xarray()
        )

        # add the unit as an attribute, as a dictionary with variables as keys
        array.attrs["unit"] = dict(
            dataframe.groupby("variables")["unit"].first().to_dict().items()
        )

        if cache_key is not None:
            cache_iam_resource(cache_key, array)

        return array

    def __fetch_market_data(
        self,
        data: xr.DataArray,
        input_vars: dict,
        system_model: str = "cutoff",
        normalize: bool = True,
        sector: str = None,
        reported_missing_variables=(),
    ) -> [xr.DataArray, None]:
        """
        This method retrieves the market share for each technology,
        for a specified year, for each region provided by the IAM.

        :return: a multidimensional array with technologies market share
        for a given year, for all regions.
        """

        # Check if the year specified is within the range of years given by the IAM
        assert (
            data.year.values.min() <= self.year <= data.year.values.max()
        ), f"{self.year} is outside of the boundaries of the IAM file: {data.year.values.min()}-{data.year.values.max()}"

        has_grouped_aliases = any(isinstance(x, list) for x in input_vars.values())
        if has_grouped_aliases:
            vars = [
                item
                for sublist in input_vars.values()
                for item in (sublist if isinstance(sublist, list) else [sublist])
            ]

        else:
            vars = list(input_vars.values())

        missing_vars = set(vars) - set(data.variables.values)

        unreported = missing_vars - set(reported_missing_variables)
        if unreported:
            print_missing_variables(unreported, str(self.filepath_iam_files))

        available_vars = list(set(vars) - missing_vars)

        if available_vars:
            market_data = data.sel(variables=available_vars)
        else:
            return None

        if has_grouped_aliases:
            rev_input_vars = {
                v: k
                for k, val in input_vars.items()
                for v in (val if isinstance(val, list) else [val])
            }

        else:
            rev_input_vars = {v: k for k, v in input_vars.items()}

        market_data.coords["variables"] = [
            rev_input_vars[v] for v in market_data.variables.values
        ]

        # Ensure region labels are preserved and expand globals if needed.
        if "region" not in market_data.dims and "region" in data.dims:
            market_data = market_data.expand_dims(region=data.coords["region"])
        elif "region" in market_data.dims and "region" not in market_data.coords:
            market_data = market_data.assign_coords(region=data.coords["region"])

        # add units by transferring those from `data`
        unit_by_k = {}
        for k in market_data.coords["variables"].values:
            key = str(k)
            v = input_vars[key]
            if isinstance(v, list):
                v = v[0]
            unit = data.attrs.get("unit", {}).get(v)
            if unit is not None:
                unit_by_k[key] = unit

        # attach units as the last step and keep a handle to the returned object
        market_data = market_data.assign_attrs(unit=unit_by_k)

        # assign as a brand-new dict so we don't alias or pollute
        market_data.attrs["unit"] = dict(unit_by_k)

        # check World region
        # if empty, fill it with the sum of all regions
        if "World" in market_data.region.values:
            if market_data.sel(region="World").sum() == 0:
                market_data.loc[dict(region="World")] = market_data.sum(dim="region")

        # if duplicates in market_data.coords["variables"]
        # we sum them
        if len(market_data.coords["variables"].values.tolist()) != len(
            set(market_data.coords["variables"].values.tolist())
        ):
            market_data = market_data.groupby("variables").sum(dim="variables")

        if sector is not None:
            self._validation_market_inputs[sector] = market_data.copy(deep=True)

        if system_model == "consequential":
            market_data = consequential_method(
                market_data, self.year, self.system_model_args, sector
            )
        else:
            if normalize is True:
                market_data /= market_data.groupby("region").sum(dim="variables")

        # back-fill nans
        market_data = market_data.bfill(dim="year")
        # fill NaNs with zeros
        market_data = market_data.fillna(0)

        # Restore region labels if later ops dropped them (e.g., groupby/normalize).
        if "region" in market_data.dims:
            data_regions = data.coords.get("region")
            if data_regions is not None:
                if market_data.sizes.get("region") == data_regions.size:
                    market_data = market_data.assign_coords(region=data_regions.values)

        return market_data

    def get_iam_efficiencies_by_carrier(
        self,
        data: xr.DataArray,
        production_labels: dict,
        energy_labels_by_carrier: Dict[str, Dict[str, List[str]]],
        efficiency_labels_by_carrier: Dict[str, Dict[str, str]] = None,
        reported_missing_variables=(),
    ) -> [xr.DataArray, None]:
        """
        Retrieve CDR efficiency changes separately by carrier group.

        ``energy_labels_by_carrier`` entries are converted to relative
        final-energy-per-CDR changes. ``efficiency_labels_by_carrier`` entries
        are IAM efficiency indices and are used directly as relative
        efficiencies.
        """

        carrier_efficiencies = []
        efficiency_labels_by_carrier = efficiency_labels_by_carrier or {}

        for carrier in sorted(
            set(energy_labels_by_carrier) | set(efficiency_labels_by_carrier)
        ):
            energy_labels = energy_labels_by_carrier.get(carrier, {})
            efficiency_labels = efficiency_labels_by_carrier.get(carrier, {})
            if not energy_labels and not efficiency_labels:
                continue

            efficiencies = None
            if energy_labels:
                efficiencies = self.get_iam_efficiencies(
                    data=data,
                    production_labels=production_labels,
                    energy_labels=energy_labels,
                    reported_missing_variables=reported_missing_variables,
                )

            if efficiency_labels:
                index_efficiencies = self.get_iam_efficiencies(
                    data=data,
                    efficiency_labels=efficiency_labels,
                    reported_missing_variables=reported_missing_variables,
                )
                if index_efficiencies is not None:
                    if efficiencies is None:
                        efficiencies = index_efficiencies
                    else:
                        common_variables = [
                            variable
                            for variable in index_efficiencies.variables.values
                            if variable in efficiencies.variables.values
                        ]
                        if common_variables:
                            efficiencies.loc[dict(variables=common_variables)] = (
                                index_efficiencies.sel(variables=common_variables)
                            )

            if efficiencies is None:
                continue

            efficiencies = efficiencies.expand_dims(dim={"carrier": [carrier]})
            carrier_efficiencies.append(efficiencies)

        if not carrier_efficiencies:
            return None

        return xr.concat(carrier_efficiencies, dim="carrier")

    def get_vehicle_stock_labels(self, data: xr.DataArray, labels: dict) -> dict:
        """Identify vehicle-count inputs without treating them as travel service.

        :param data: IAM inputs with units keyed by variable.
        :param labels: Vehicle fleet aliases keyed by technology.
        :return: Present fleet aliases when all inputs are vehicle counts.
        """
        available = set(data.variables.values)
        units = data.attrs.get("unit", {})
        names = {
            name
            for aliases in labels.values()
            for name in self.__as_list(aliases)
            if name in available
        }
        if not any(units.get(name) == "vehicle" for name in names):
            return {}
        if any(units.get(name) != "vehicle" for name in names):
            raise ValueError(
                "Vehicle stocks and travel service cannot use the same fleet mix."
            )

        prefixes = {name.rsplit("|", 1)[0] + "|" for name in names if "|" in name}
        unknown = sorted(
            name
            for name in available - names
            if units.get(name) == "vehicle" and name.startswith(tuple(prefixes))
        )
        if unknown:
            positive = (data.sel(variables=unknown) > 0).any(dim=("region", "year"))
            if positive.any().item():
                raise ValueError(
                    "Unmapped positive passenger car stocks: "
                    + ", ".join(positive.variables.values[positive.values])
                )
        return {
            role: aliases
            for role, aliases in labels.items()
            if names.intersection(self.__as_list(aliases))
        }

    def get_transport_efficiencies(
        self, data: xr.DataArray, production_labels: dict, energy_labels: dict
    ) -> Union[xr.DataArray, None]:
        """Require paired observations for explicitly annual physical travel.

        Keep the conventional efficiency interpretation for legacy service
        inputs without an explicit annual distance unit. The distinction is
        based on the units of the reported service, not its source.
        """
        units = data.attrs.get("unit", {})
        annual_units = {"person kilometer/yr", "ton kilometer/yr", "kilometer/yr"}
        observed = {
            role: aliases
            for role, aliases in production_labels.items()
            if set(units.get(name) for name in self.__as_list(aliases)) <= annual_units
        }
        legacy = {
            role: aliases
            for role, aliases in production_labels.items()
            if role not in observed
        }
        results = [
            arr
            for arr in (
                self.get_observed_transport_efficiencies(
                    data=data, production_labels=observed, energy_labels=energy_labels
                ),
                self.get_iam_efficiencies(
                    data=data, production_labels=legacy, energy_labels=energy_labels
                ),
            )
            if arr is not None
        ]
        return (
            xr.concat(results, dim="variables")
            if len(results) == 2
            else next(iter(results), None)
        )

    def get_observed_transport_efficiencies(
        self, data: xr.DataArray, production_labels: dict, energy_labels: dict
    ) -> Union[xr.DataArray, None]:
        """Return 2020-relative service efficiency for observed energy/activity pairs.

        :param data: IAM data indexed by region, variable and year.
        :param production_labels: Service variables for each transport technology.
        :param energy_labels: Corresponding energy variables, additive within a technology.
        :return: Efficiency factors with neutral values on unsupported pairs or years.
        """
        available = set(data.variables.values)
        results = []
        for technology, labels in production_labels.items():
            service_labels = self.__as_list(labels)
            fuel_labels = self.__as_list(energy_labels.get(technology))
            if not service_labels or not set(service_labels) <= available:
                continue

            values = data.sel(variables=service_labels).sum("variables", skipna=False)
            relative = xr.ones_like(values)
            if fuel_labels and set(fuel_labels) <= available and 2020 in data.year:
                energy = data.sel(variables=fuel_labels).sum("variables", skipna=False)
                usable = (
                    np.isfinite(energy)
                    & np.isfinite(values)
                    & (energy > 0)
                    & (values > 0)
                )
                intensity = energy.where(usable) / values.where(usable)
                efficiency = intensity.sel(year=2020) / intensity
                observed = np.isfinite(efficiency) & (efficiency > 0)
                if observed.any().item():
                    # Use the existing bounds and monotonic convention, but
                    # condition only the observed years of this technology.
                    adjusted = fix_efficiencies(
                        efficiency.where(observed)
                        .bfill("year")
                        .ffill("year")
                        .expand_dims(variables=[technology])
                        .copy(deep=True),
                        self.min_year,
                    ).squeeze("variables", drop=True)
                    relative = adjusted.where(observed, 1.0)
            results.append(relative.expand_dims(variables=[technology]))

        return xr.concat(results, dim="variables") if results else None

    def get_vehicle_efficiencies(
        self,
        data: xr.DataArray,
        production_labels: dict,
        energy_labels: dict,
        intensity_labels: dict = None,
        intensity_fallback_labels: dict = None,
    ) -> Union[xr.DataArray, None]:
        """Prefer optional vehicle energy intensities, normalized to 2020.

        The returned efficiency index is intensity(2020) / intensity(year).
        Direct series require a positive, finite 2020 value and MJ/vehicle-km
        units. They can describe technologies with no fleet activity. Missing
        years can use the same series' nearest available values. A different
        technology is used only through an explicit intensity fallback mapping,
        in the same region and only when both native calculation paths fail.

        Without direct-intensity mappings, preserve the existing IAM-specific
        energy/service calculation. With mappings, use an available local
        energy/service pair before a mapped proxy, otherwise return one and
        record that the signal is unavailable. Proxies supply relative energy
        trends only; production volumes are untouched. Caps apply at the caller.
        """
        if not intensity_labels and not intensity_fallback_labels:
            return self.get_iam_efficiencies(
                data=data,
                production_labels=production_labels,
                energy_labels=energy_labels,
            )

        if not data.year.min() <= self.year <= data.year.max():
            raise KeyError(f"{self.year} is outside the IAM year range")

        template = xr.ones_like(data.isel(variables=0, drop=True))
        intensity_labels = intensity_labels or {}
        intensity_fallback_labels = intensity_fallback_labels or {}
        results, sources = [], {}
        for technology in dict.fromkeys(
            [*production_labels, *intensity_labels, *intensity_fallback_labels]
        ):
            service = self.__as_list(production_labels.get(technology, []))
            energy = self.__as_list(energy_labels.get(technology, []))
            available = xr.zeros_like(template.isel(year=0, drop=True), dtype=bool)
            result = template.copy(deep=True)
            if (
                service
                and energy
                and all(name in data.variables.values for name in service + energy)
            ):
                service_data = data.sel(variables=service)
                energy_data = data.sel(variables=energy)
                valid_pair = (
                    np.isfinite(service_data).all("variables")
                    & np.isfinite(energy_data).all("variables")
                    & (abs(service_data.sum("variables")) > 0)
                    & (abs(energy_data.sum("variables")) > 0)
                )
                available = valid_pair.any("year")
                # One technology at a time prevents fix_efficiencies from
                # filling an absent regional signal with a neighbour's values.
                legacy = self.get_iam_efficiencies(
                    data=data,
                    production_labels={technology: production_labels[technology]},
                    energy_labels={technology: energy_labels[technology]},
                ).sel(variables=technology, drop=True)
                result = xr.where(available, legacy, result)

            regional_sources = {
                str(region): (
                    "energy/service"
                    if available.sel(region=region).item()
                    else "unavailable"
                )
                for region in data.region.values
            }
            variable = intensity_labels.get(technology)
            fallback = intensity_fallback_labels.get(technology)
            for candidate, is_proxy in ((variable, False), (fallback, True)):
                if candidate is not None and not isinstance(candidate, str):
                    raise ValueError(
                        f"Vehicle intensity for {technology!r} must name one series; "
                        "intensities cannot be summed."
                    )
                if candidate not in data.variables.values:
                    continue
                unit = data.attrs.get("unit", {}).get(candidate)
                if unit not in {"MJ/vehkm", "MJ/vkm"}:
                    raise ValueError(
                        f"Vehicle intensity {candidate!r} has unsupported unit {unit!r}; "
                        "expected MJ/vehicle-km."
                    )
                intensity = data.sel(variables=candidate, drop=True)
                if 2020 in data.year.values:
                    reference = intensity.sel(year=2020, drop=True)
                    valid_reference = np.isfinite(reference) & (reference > 0)
                    if is_proxy:
                        valid_reference &= ~available
                    positive = intensity.where(np.isfinite(intensity) & (intensity > 0))
                    filled = positive.bfill("year").ffill("year")
                    direct = reference.where(valid_reference) / filled
                    direct = fix_efficiencies(
                        direct.expand_dims(variables=[technology]).copy(deep=True),
                        self.min_year,
                    ).sel(variables=technology, drop=True)
                    result = xr.where(valid_reference, direct, result)
                    available = available | valid_reference
                    for region in data.region.values:
                        if valid_reference.sel(region=region).item():
                            regional_sources[str(region)] = (
                                "proxy intensity" if is_proxy else "direct intensity"
                            )

            sources[technology] = {
                "intensity variable": variable,
                "intensity unit": data.attrs.get("unit", {}).get(variable),
                "reference year": 2020,
                "by region": regional_sources,
            }
            if fallback is not None:
                sources[technology].update(
                    {
                        "fallback intensity variable": fallback,
                        "fallback intensity unit": data.attrs.get("unit", {}).get(
                            fallback
                        ),
                    }
                )
            results.append(result.expand_dims(variables=[technology]))

        if not results:
            return None
        result = xr.concat(results, dim="variables").transpose(
            "region", "variables", "year"
        )
        result.attrs = {"vehicle efficiency sources": sources}
        return result

    def get_iam_efficiencies(
        self,
        data: xr.DataArray,
        efficiency_labels: dict = None,
        production_labels: dict = None,
        energy_labels: dict = None,
        use_absolute_efficiency: bool = False,
        reported_missing_variables=(),
    ) -> [xr.DataArray, None]:
        """
        This method retrieves efficiency values for the specified sector,
        for a specified year, for each region provided by the IAM.

        :param data: The data to process.
        :param efficiency_labels: The efficiency labels to use.
        :param production_labels: The production labels to use.
        :param energy_labels: The energy labels to use.
        :param use_absolute_efficiency: If True, the efficiency is considered as absolute.

        :return: a multidimensional array with sector's technologies market
        share for a given year, for all regions.

        """

        efficiency_labels = efficiency_labels or {}
        production_labels = production_labels or {}
        energy_labels = energy_labels or {}

        # Check if the year specified is within the range of years given by the IAM
        # If the year specified is not contained within the range of years given by the IAM
        if self.year < data.year.values.min() or self.year > data.year.values.max():
            raise KeyError(
                f"{self.year} is outside of the boundaries "
                f"of the IAM file: {data.year.values.min()}-{data.year.values.max()}"
            )

        # Finally, if the specified year falls in between two periods provided by the IAM
        # Interpolation between two periods
        if efficiency_labels:
            normalized_efficiency_labels = {
                key: self.__as_list(value) for key, value in efficiency_labels.items()
            }
            efficiency_label_values = [
                label
                for labels in normalized_efficiency_labels.values()
                for label in labels
            ]
            missing_vars = set(efficiency_label_values) - set(data.variables.values)
            unreported = missing_vars - set(reported_missing_variables)
            if unreported:
                print_missing_variables(unreported, str(self.filepath_iam_files))

            efficiency_data = []
            for premise_variable, iam_variables in normalized_efficiency_labels.items():
                available_vars = [
                    variable
                    for variable in iam_variables
                    if variable not in missing_vars
                ]
                if not available_vars:
                    continue

                d = data.loc[dict(variables=available_vars)]
                if len(available_vars) > 1:
                    d = d.sum(dim="variables").expand_dims(
                        dim={"variables": [premise_variable]}
                    )
                else:
                    d.coords["variables"] = [premise_variable]

                efficiency_data.append(d)

            if efficiency_data:
                eff_data = xr.concat(efficiency_data, dim="variables")
                # convert zero values to nan
                # and back-fill and forward-fill missing values with nearest available
                eff_data = eff_data.where(eff_data != 0)
                eff_data = eff_data.bfill(dim="year")
                eff_data = eff_data.ffill(dim="year")

            else:
                return None

        elif production_labels and energy_labels:
            eff_data = xr.DataArray(dims=["variables"], coords={"variables": []})
            for k, v in production_labels.items():
                # Check that each energy and production variable is available.
                _ = lambda x: x if isinstance(x, list) else [x]
                energy_vars = _(energy_labels.get(k, []))
                production_vars = _(v)

                if (
                    energy_vars
                    and all(var in data.variables.values for var in energy_vars)
                    and all(x in data.variables.values for x in production_vars)
                ):
                    if isinstance(v, list):
                        d = abs(data.loc[:, energy_vars, :].sum(dim="variables")) / abs(
                            data.loc[:, production_vars, :].sum(dim="variables")
                        )
                        # add dimension "variables" to d
                        d = d.expand_dims(dim="variables")
                        # add a coordinate "variables" to d
                        d.coords["variables"] = [
                            k,
                        ]
                    else:
                        d = abs(data.loc[:, energy_vars, :].sum(dim="variables")) / abs(
                            data.loc[:, v, :]
                        )
                    # convert inf to Nan
                    d = d.where(d != np.inf)
                    # back-fill nans
                    d = d.bfill(dim="year")
                    # forward-fill nans
                    d = d.ffill(dim="year")

                else:
                    # fill d with ones
                    d = xr.ones_like(data.loc[:, data.variables[0], :])

                eff_data = xr.concat([eff_data, d], dim="variables")

            eff_data.coords["variables"] = list(production_labels.keys())
        else:
            return None

        if use_absolute_efficiency is False:
            # efficiency expressed
            eff_data /= eff_data.sel(year=2020, method="nearest")

            if len(efficiency_labels) == 0 or any(
                "specific" in x.lower()
                for x in [
                    label
                    for labels in (
                        self.__as_list(value) for value in efficiency_labels.values()
                    )
                    for label in labels
                ]
            ):
                # we are dealing with specific energy consumption, not efficiencies
                # we need to convert them to efficiencies
                eff_data = 1 / eff_data

            # fix efficiencies
            eff_data = fix_efficiencies(eff_data, self.min_year)

        else:
            # if absolute efficiencies are used, we need to make sure that
            # the efficiency is not greater than 1
            # otherwise it means they are given as percentages

            # check if any efficiency is greater than 1
            if (eff_data > 1).any():
                # if yes, divide by 100
                eff_data /= 100

            # now check that all efficiencies are between 0 and 1
            eff_data = xr.where(eff_data > 1, 1, eff_data)
            eff_data = xr.where(eff_data < 0, 0, eff_data)

        return eff_data

    def __get_iam_production_volumes(
        self, input_vars, data, fill: bool = False, reported_missing_variables=()
    ) -> [xr.DataArray, None]:
        """
        Returns n xarray with production volumes for different sectors:
        electricity, steel, cement, fuels.
        This is used to build markets: we use
        the production volumes of each region for example,
        to build the World market.
        :param input_vars: a dictionary that contains
        common labels as keys, and IAM labels as values.
        :param data: IAM data
        :return: a xarray with production volumes for
        different commodities (electricity, cement, etc.)
        """

        def flatten_list_to_strings(input_list):
            result = []
            for element in input_list:
                if isinstance(element, str):
                    result.append(element)
                elif isinstance(element, list):
                    result.extend(flatten_list_to_strings(element))
            return result

        # If the year specified is not contained within the range of years given by the IAM
        if self.year < data.year.values.min() or self.year > data.year.values.max():
            raise KeyError(
                f"{self.year} is outside of the boundaries "
                f"of the IAM file: {data.year.values.min()}-{data.year.values.max()}"
            )

        # Flatten and check presence
        vars_flat = flatten_list_to_strings(input_vars.values())
        missing_vars = set(vars_flat) - set(data.variables.values)

        unreported = missing_vars - set(reported_missing_variables)
        if unreported:
            print_missing_variables(unreported, str(self.filepath_iam_files))

        # Build the output per requested label to preserve duplicates
        pieces = []
        new_var_names = []
        units = {}

        for label, spec in input_vars.items():
            if isinstance(spec, list):
                present = [s for s in spec if s in data.variables.values]
                if not present:
                    continue
                da = data.sel(variables=present).sum(dim="variables")
                for s in present:
                    if s in data.attrs.get("unit", {}):
                        units[label] = data.attrs["unit"][s]
                        break
            else:
                if spec not in data.variables.values:
                    continue
                da = data.sel(variables=spec)
                if spec in data.attrs.get("unit", {}):
                    units[label] = data.attrs["unit"][spec]

            # Ensure a 'variables' dimension exists (len=1), then set its coord to the requested label
            if "variables" not in da.dims:
                da = da.expand_dims("variables")
            da = da.assign_coords(variables=[label])

            pieces.append(da)
            new_var_names.append(label)

        if not pieces:
            return None

        data_to_return = xr.concat(pieces, dim="variables")
        data_to_return.attrs["unit"] = units

        # If duplicate *labels* exist (rare), aggregate them
        if len(new_var_names) != len(set(new_var_names)):
            data_to_return = data_to_return.groupby("variables").sum(dim="variables")

        # === World fill ===
        if "World" in data_to_return.region.values:
            for var in data_to_return.coords["variables"].values:
                if data_to_return.sel(region="World", variables=var).sum() == 0:
                    data_to_return.loc[dict(region="World", variables=var)] = (
                        data_to_return.sum(dim="region").sel(variables=var)
                    )

        if fill:
            # if fill, we fill zero values
            # with the nearest year's value
            # first, convert zero values to NaNs
            data_to_return = data_to_return.where(data_to_return != 0)
            # then, backfill
            data_to_return = data_to_return.bfill(dim="year")
            # then, forward fill
            data_to_return = data_to_return.ffill(dim="year")

        return data_to_return

    def get_external_data(
        self, external_scenarios: List[Dict[str, Any]]
    ) -> Dict[int, Dict[str, Any]]:
        """
        Fetch data from external sources.

        Parameters
        ----------
        external_scenarios : list of dict
            Each dict has keys:
              - "scenario": str (scenario name to filter the table)
              - "data": a data package-like object exposing get_resource(name)->resource,
                        where resource has .raw_read() (bytes) and optionally .headers

        Returns
        -------
        dict
            {i: {
                'production volume': xarray.DataArray (optional),
                'efficiency': xarray.DataArray (optional),
                'regions': list of regions present in the subset (if PV was found),
                'config': parsed YAML config
            }}
        """
        data: Dict[int, Dict[str, Any]] = {}

        for i, external in enumerate(external_scenarios):
            scenario_name = external["scenario"]
            dp = external["data"]
            data[i] = {}

            # ---- Load tabular scenario data ----
            scen_res = dp.get_resource("scenario_data")
            df = _apply_headers(_read_tabular_from_resource(scen_res), scen_res)

            # ---- Load config ----
            cfg_res = dp.get_resource("config")
            config = yaml.safe_load(cfg_res.raw_read()) or {}
            data[i]["config"] = config  # always store for transparency

            # ---------- Production volume ----------
            pv_map = _pv_variable_map(config)  # internal -> external label
            if pv_map:
                ext_labels = set(pv_map.values())
                pv_subset = df.loc[
                    (df["scenario"] == scenario_name)
                    & (df["variables"].isin(ext_labels)),
                    "region":,
                ].copy()

                # rename external labels to internal names
                inverse_map = {v: k for k, v in pv_map.items()}
                pv_subset["variables"] = pv_subset["variables"].map(inverse_map)

                pv_arr = _to_xarray(pv_subset)
                data[i]["production volume"] = pv_arr
                data[i]["regions"] = pv_subset["region"].unique().tolist()

            # ---------- Efficiency ----------
            eff_groups = _efficiency_variables(config)  # group -> [ext labels]
            eff_labels = sorted({lab for labs in eff_groups.values() for lab in labs})
            if eff_labels:
                eff_subset = df.loc[
                    (df["scenario"] == scenario_name)
                    & (df["variables"].isin(eff_labels)),
                    "region":,
                ].copy()

                eff_arr = _to_xarray(eff_subset)

                # reference-year logic & normalization
                ref_years = _efficiency_ref_years(config)

                # fill missing ref years with earliest year present in the array
                if "year" in eff_arr.coords and eff_arr.coords["year"].size:
                    earliest_year = int(eff_arr.coords["year"].values.min())
                else:
                    earliest_year = None

                for var, meta in ref_years.items():
                    if meta.get("reference year") is None and earliest_year is not None:
                        meta["reference year"] = earliest_year

                # apply absolute vs normalized behavior
                for var, meta in ref_years.items():
                    if var not in eff_arr.coords.get("variables", []):
                        continue  # variable not present after filtering

                    absolute = bool(meta.get("absolute", False))
                    if absolute:
                        # treat efficiency time series as given; back/forward fill across years
                        eff_arr.loc[{"variables": var}] = (
                            eff_arr.loc[{"variables": var}]
                            .bfill(dim="year")
                            .ffill(dim="year")
                        )
                    else:
                        ref_y = meta.get("reference year")
                        if ref_y is not None:
                            # normalize by value at reference year
                            # use method='nearest' so that if the exact year is absent
                            # (e.g. GCAM starts at 2021 instead of 2020) we fall back
                            # to the closest available year
                            denom = eff_arr.loc[{"variables": var}].sel(
                                year=int(ref_y), method="nearest"
                            )
                            eff_arr.loc[{"variables": var}] = (
                                eff_arr.loc[{"variables": var}] / denom
                            )
                            # turn NaNs from division by 0 / missing into ones (neutral factor)
                            # Normalize only this relative series. Filling the
                            # whole array would turn missing absolute targets
                            # into synthetic 100% efficiencies.
                            eff_arr.loc[{"variables": var}] = eff_arr.loc[
                                {"variables": var}
                            ].fillna(1)

                data[i]["efficiency"] = eff_arr

        return data

    def fetch_external_data_coal_power_plants(self):
        """
        Fetch data on coal power plants from external sources.
        Source:
        Oberschelp, C., Pfister, S., Raptis, C.E. et al.
        Global emission hotspots of coal power generation.
        Nat Sustain 2, 113–121 (2019).
        https://doi.org/10.1038/s41893-019-0221-6

        """

        df = pd.read_csv(COAL_POWER_PLANTS_DATA, sep=",", index_col=False)
        # rename columns
        new_cols = {
            "ISO2": "country",
            "NET_ELECTRICITY_GENERATION_MWH": "generation",
            "FUEL_INPUT_LHV_MJ": "fuel input",
            "NET_ELECTRICAL_EFFICIENCY": "efficiency",
            "CHP_PLANT": "CHP",
            "PLANT_FUEL": "fuel",
            "PLANT_EMISSION_CO2_KG": "CO2",
            "PLANT_EMISSION_CH4_KG": "CH4",
            "PLANT_EMISSION_SO2_KG": "SO2",
            "PLANT_EMISSION_NOX_KG": "NOx",
            "PLANT_EMISSION_PM_2.5_KG": "PM <2.5",
            "PLANT_EMISSION_PM_10_TO_2.5_KG": "PM 10 - 2.5",
            "PLANT_EMISSION_PM_GR_10_KG": "PM > 10",
            "PLANT_EMISSION_HG_0_KG": "HG0",
            "PLANT_EMISSION_HG_2P_KG": "HG2",
            "PLANT_EMISSION_HG_P_KG": "HGp",
        }
        df = df.rename(columns=new_cols)

        # drop columns
        df = df.drop(columns=[c for c in df.columns if c not in new_cols.values()])

        # rename Bituminous fuel type as Anthracite
        df.loc[:, "fuel"] = df.loc[:, "fuel"].replace(
            "Bituminous coal", "Anthracite coal"
        )

        # rename Subbituminous  and Coal blend fuel type as Lignite
        df["fuel"] = df["fuel"].replace("Subbituminous coal", "Lignite coal")
        df["fuel"] = df["fuel"].replace("Coal blend", "Lignite coal")

        # convert to xarray
        # with dimensions: country and CHP
        # with variables as avergage: generation, efficiency, CO2, CH4, SO2,
        # NOx, PM <2.5, PM 10 - 2.5, PM > 10, HG0, HG2, HGp
        # and ignore the following variables: fuel input

        df = df.drop(columns=["fuel input"])
        array = (
            df.melt(
                id_vars=[
                    "country",
                    "CHP",
                    "fuel",
                ],
                var_name="variable",
                value_name="value",
            )
            .groupby(["country", "CHP", "fuel", "variable"])["value"]
            .mean()
            .to_xarray()
        )

        return array
