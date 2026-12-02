"""
electricity.py contains the class `Electricity`, which inherits from `BaseTransformation`.
This class transforms the electricity markets and power plants of the wurst database,
based on projections from the IAM scenario.
It eventually re-links all the electricity-consuming activities of the wurst database to
the newly created electricity markets.

"""

import copy
import re
from collections import defaultdict
from functools import lru_cache

import yaml

from ..export.export import biosphere_flows_dictionary
from ..core.filesystem_constants import VARIABLES_DIR
from ..core.logger import create_logger
from ..iam.electricity_mix import (
    compute_time_weighted_mix,
    electricity_market_name,
    electricity_market_periods,
    is_residential_solar,
)
from ..iam.data_collection import select_iam_scalar
from ..reporting.provenance import record_change_event
from ..inventory.inventory_store import (
    get_scenario_inventory,
    replace_scenario_inventory,
)
from ..inventory.activity_maps import act_fltr
from ..inventory.infrastructure import utilization_config
from ..core.transformation import (
    BaseTransformation,
    Dict,
    IAMDataCollection,
    InventorySet,
    List,
    Tuple,
    find_fuel_efficiency,
    get_suppliers_of_a_region,
    np,
    prepare_fuel_filters,
    uuid,
    ws,
)
from ..core.utils import (
    get_efficiency_solar_photovoltaics,
    get_water_consumption_factors,
    rescale_exchange,
    rescale_exchanges,
)
from ..validation.validation import ElectricityValidation
from .photovoltaic import (
    PV_COUNTRY_ADAPTER_NAMES,
    country_adapter_shares,
    identity as pv_identity,
    module_area,
    module_exchange,
)
from ..validation.validation_framework import record_validation_phase

POWERPLANT_TECHS = VARIABLES_DIR / "electricity.yaml"
PLANT_CAPACITY_PATTERN = re.compile(
    r"(?P<value>\d+(?:,\d{3})*(?:\.\d+)?)\s*(?P<unit>MWel|MWe|MWp|kWel|kWe|kWp|MW|kW)\b",
    re.IGNORECASE,
)
WIND_TURBINE_1_3_MW_PATTERN = re.compile(r"\b1\s*[-–—]\s*3\s*MW\b", re.I)
PLANT_MIX_CAPACITY_PATTERN = re.compile(
    r"(?P<count>\d[\d,]*)\s+(?:(?:run.of.river|reservoir|hydro|hydropower|power)\s+){0,3}plants?"
    r".{0,250}?(?:combine(?:d)?\s+for|that\s+total|with\s+a\s+total\s+capacity\s+of|"
    r"with\s+an?\s+installed\s+capacity\s+of|and\s+an?\s+installed\s+capacity\s+of)\s*"
    r"(?P<total>\d[\d,]*(?:\.\d+)?)\s*(?P<unit>MWel|MWe|MWp|MW)\b",
    re.I,
)
PLANT_MIX_SHARE_PATTERN = re.compile(
    r"\bshare\s+of\s+(?P<first>\d+(?:\.\d+)?)\s*%\s*"
    r"(?:and|,)\s*(?P<second>\d+(?:\.\d+)?)\s*%",
    re.I,
)
PLANT_INFRASTRUCTURE_TERMS = (
    "plant",
    "factory",
    "installation",
    "construction",
    "turbine",
    "generator",
    "reactor",
    "dam",
    "power station",
    "wind farm",
    "photovoltaic",
    "hydropower",
    "furnace",
    "boiler",
    "dust collector",
    "co-generation",
    "cogeneration",
)

logger = create_logger("electricity")


class _CoalPowerPlantData:
    """Cache scalar selections and emission factors from coal-plant IAM data."""

    def __init__(self, data):
        self.data = data
        self.countries = frozenset(data.country.values)
        self._values = {}
        self._emission_factors = {}

    def contains_country(self, country: str) -> bool:
        return country in self.countries

    def _select(self, country: str, fuel: str, chp: bool, variable: str):
        key = country, fuel, chp, variable
        if key not in self._values:
            values = self.data.sel(
                country=country,
                fuel=fuel,
                CHP=chp,
                variable=variable,
            ).values
            self._values[key] = values.reshape(-1)[0]
        return self._values[key]

    def value(self, country: str, fuel: str, chp: bool, variable: str):
        return self._select(country, fuel, chp, variable).item()

    def emission_factor(self, country: str, fuel: str, chp: bool, species: str):
        key = country, fuel, chp, species
        if key not in self._emission_factors:
            emissions = self._select(country, fuel, chp, species)
            generation = self._select(country, fuel, chp, "generation")
            self._emission_factors[key] = (emissions / (generation * 1e3)).item()
        return self._emission_factors[key]


def load_electricity_variables() -> dict:
    """
    Load the electricity variables from a YAML file.
    :return: a dictionary with the electricity variables
    :rtype: dict
    """

    with open(POWERPLANT_TECHS, "r", encoding="utf-8") as stream:
        techs = yaml.full_load(stream)

    return techs


def power_plant_reference_capacity_kw(
    name: str, comment: str | None = None
) -> float | None:
    """Read capacity represented by an ecoinvent infrastructure unit.

    Some hydro construction activities contain an aggregate fleet inventory,
    not one average plant. For those datasets, the reference capacity must be
    the fleet total reported by the inventory source.
    """

    if WIND_TURBINE_1_3_MW_PATTERN.search(name or "") and "turbine" in (name or "").lower():
        # User-approved representative capacity for ecoinvent's 1-3 MW class.
        return 2_000

    matches = list(PLANT_CAPACITY_PATTERN.finditer(name or ""))
    capacity = _single_capacity_value(name or "", matches)
    if capacity is not None:
        return capacity

    comment = comment or ""
    lower_name = (name or "").lower()

    # This provider's construction exchanges represent the complete sample of
    # 52 Swiss reservoir plants. Preserve the documented fleet capacity;
    # dividing by 52 would pair a fleet inventory with one average plant.
    if "reservoir" in lower_name and re.search(
        r"\b52\s+reservoir power plants\b", comment, re.I
    ):
        aggregate = re.search(
            r"\binstalled capacity of\s*(?P<capacity>[\d,]+(?:\.\d+)?)\s*MW\b",
            comment,
            re.I,
        )
        if aggregate:
            return float(aggregate.group("capacity").replace(",", "")) * 1_000
    if (
        "reservoir" in lower_name
        and re.search(r"Swiss dams only", comment, re.I)
        and re.search(r"directly applied to .*alpine region", comment, re.I | re.S)
    ):
        # Alpine RoW uses the same Swiss aggregate as the RER construction
        # inventory, although its comment omits the numeric total.
        return 9_130_000

    if "run-of-river" in lower_name:
        if re.search(
            r"entire power plant park of Switzerland with an annual net electricity output of\s*15,?484\s*GWh",
            comment,
            re.I,
        ):
            # The Swiss and European inventories are normalized to the full
            # Swiss run-of-river fleet. SFOE's 2000 statistics report 3,570 MW
            # installed capacity; 237 MW is only Greifenstein, one sampled plant.
            return 3_570_000
        if (
            re.search(
                r"representative sample of 5 run-of-river power plants in Switzerland and Austria",
                comment,
                re.I,
            )
            and re.search(r"directly applied to .*plant-mixes in other countries", comment, re.I | re.S)
        ):
            return 3_570_000

    # Keep the single-plant Greifenstein fallback for comments that mention
    # this plant without describing the full Swiss fleet inventory.
    if (
        "run-of-river" in lower_name
        and re.search(r"Donaukraftwerk\s+Greifenstein", comment, re.I)
        and re.search(r"max\.?\s*(?:Leistung|capacity)\s*237\s*MW", comment, re.I)
    ):
        return 237_000

    plant_mix = PLANT_MIX_CAPACITY_PATTERN.search(comment)
    if plant_mix:
        # These comments state the combined capacity of the inventory sample.
        # The construction unit contains that sample's aggregated inputs, so
        # return its total capacity instead of an arithmetic per-plant mean.
        total_kw = float(plant_mix.group("total").replace(",", "")) * 1000
        return total_kw

    weighted_mix_capacity = _weighted_capacity_from_mix_comment(comment)
    if weighted_mix_capacity is not None:
        return weighted_mix_capacity

    # A comment can support a direct capacity only when it states one distinct
    # rating. Multiple ratings require supplier-share information or review.
    return _single_capacity_value(
        comment, list(PLANT_CAPACITY_PATTERN.finditer(comment))
    )


def _single_capacity_value(text: str, matches: list[re.Match]) -> float | None:
    capacities = set()
    for match in matches:
        prefix = text[: match.start()]
        if re.search(r"(?:\d[\d,]*(?:\.\d+)?)\s*(?:-|–|—|to)\s*$", prefix, re.I):
            return None
        if re.search(
            r"\bbetween\s+\d[\d,]*(?:\.\d+)?\s+and\s*$", prefix, re.I
        ):
            return None
        if re.search(r"(?:<|>|≤|≥)\s*$", prefix):
            return None
        unit = match.group("unit").lower()
        value = float(match.group("value").replace(",", ""))
        capacities.add(value * (1000 if unit.startswith("mw") else 1))
    return capacities.pop() if len(capacities) == 1 else None


def _weighted_capacity_from_mix_comment(comment: str) -> float | None:
    """Calculate a mix capacity only from explicitly paired shares and ratings."""

    shares = PLANT_MIX_SHARE_PATTERN.search(comment)
    if shares is None or not re.search(r"\brespectively\b", comment[shares.end() :], re.I):
        return None

    capacities = []
    for match in PLANT_CAPACITY_PATTERN.finditer(comment):
        prefix = comment[: match.start()]
        if re.search(r"(?:\d[\d,]*(?:\.\d+)?)\s*(?:-|–|—|to)\s*$", prefix, re.I):
            return None
        value = float(match.group("value").replace(",", ""))
        unit = match.group("unit").lower()
        capacities.append(value * (1000 if unit.startswith("mw") else 1))
    capacities = list(dict.fromkeys(capacities))
    if len(capacities) != 2:
        return None

    weights = [float(shares.group("first")), float(shares.group("second"))]
    if not np.isclose(sum(weights), 100, atol=1e-6):
        return None
    return sum(capacity * weight for capacity, weight in zip(capacities, weights)) / 100


def _reference_capacity_from_infrastructure_exchange(
    exchange: dict, database: list, seen: set | None = None
) -> tuple[float | None, str | None]:
    """Resolve a provider's capacity from its name, comment, or market suppliers."""

    seen = seen or set()
    key = (
        exchange.get("name"),
        exchange.get("product"),
        exchange.get("location"),
        exchange.get("unit"),
    )
    if key in seen:
        return None, None
    seen.add(key)

    provider_name = str(exchange.get("name", ""))
    provider_product = str(exchange.get("product", ""))
    direct_capacity = power_plant_reference_capacity_kw(
        f"{provider_name} {provider_product}"
    )
    if direct_capacity is not None:
        basis = (
            "2 MW representative capacity for 1-3 MW wind turbine class"
            if WIND_TURBINE_1_3_MW_PATTERN.search(f"{provider_name} {provider_product}")
            else "capacity stated in provider name or product"
        )
        return direct_capacity, basis

    providers = list(
        ws.get_many(
            database,
            ws.equals("name", provider_name),
            ws.equals("reference product", provider_product),
            ws.equals("location", exchange.get("location")),
            ws.equals("unit", exchange.get("unit")),
        )
    )
    if len(providers) != 1:
        return None, None
    provider = providers[0]

    is_market = str(provider.get("name", "")).lower().startswith("market for ")
    if not is_market:
        provider_name = str(provider.get("name", ""))
        provider_comment = str(provider.get("comment", ""))
        comment_capacity = power_plant_reference_capacity_kw(
            provider_name, provider_comment
        )
        if comment_capacity is not None:
            if (
                "run-of-river" in provider_name.lower()
                and re.search(
                    r"entire power plant park of Switzerland with an annual net electricity output of\s*15,?484\s*GWh",
                    provider_comment,
                    re.I,
                )
            ) or (
                "run-of-river" in provider_name.lower()
                and re.search(
                    r"representative sample of 5 run-of-river power plants in Switzerland and Austria",
                    provider_comment,
                    re.I,
                )
            ):
                return comment_capacity, "SFOE 2000 Swiss run-of-river fleet capacity (3,570 MW)"
            if "reservoir" in provider_name.lower() and re.search(
                r"\b52\s+reservoir power plants\b", provider_comment, re.I
            ):
                return comment_capacity, "documented aggregate capacity for 52 reservoir plants (9,130 MW)"
            if "reservoir" in provider_name.lower() and re.search(
                r"Swiss dams only", provider_comment, re.I
            ) and re.search(r"directly applied to .*alpine region", provider_comment, re.I | re.S):
                return comment_capacity, "copied 52-plant Swiss aggregate capacity (9,130 MW)"
            if PLANT_MIX_CAPACITY_PATTERN.search(provider_comment):
                return comment_capacity, "documented aggregate capacity across inventory sample"
            return comment_capacity, "capacity stated or derived from provider comment"
        return None, None

    output_amount = sum(
        float(exc.get("amount", 0))
        for exc in ws.production(provider)
        if exc.get("unit") == provider.get("unit")
        and exc.get("product", provider.get("reference product"))
        == provider.get("reference product")
    )
    suppliers = [
        exc
        for exc in ws.technosphere(provider)
        if exc.get("unit") == provider.get("unit")
        and exc.get("product") == provider.get("reference product")
    ]
    if output_amount <= 0 or not suppliers:
        return None, None

    weighted_capacity = 0.0
    supplied_amount = 0.0
    all_suppliers_resolved = True
    for supplier in suppliers:
        supplier_capacity, _ = _reference_capacity_from_infrastructure_exchange(
            supplier, database, seen
        )
        amount = float(supplier.get("amount", 0))
        if supplier_capacity is None or amount < 0:
            all_suppliers_resolved = False
            break
        weighted_capacity += amount * supplier_capacity
        supplied_amount += amount

    if all_suppliers_resolved and np.isclose(
        supplied_amount, output_amount, rtol=1e-3, atol=1e-9
    ):
        return weighted_capacity / output_amount, "supplier-share-weighted market capacity"

    comment_capacity = power_plant_reference_capacity_kw(
        provider.get("name", ""), provider.get("comment", "")
    )
    if comment_capacity is not None:
        return comment_capacity, "capacity stated or derived from provider comment"
    return None, None


def _iam_capacity_kw(value: float, unit: str) -> float | None:
    normalized = unit.strip().lower().replace(" ", "")
    factors = {"kw": 1.0, "kwel": 1.0, "kwp": 1.0, "mw": 1e3, "mwel": 1e3, "mwp": 1e3, "gw": 1e6}
    factor = factors.get(normalized)
    return value * factor if factor is not None else None


def _iam_generation_kwh(value: float, unit: str) -> float | None:
    normalized = unit.strip().lower().replace(" ", "")
    factors = {
        "ej/yr": 1e18 / 3.6e6,
        "ej/year": 1e18 / 3.6e6,
        "pj/yr": 1e15 / 3.6e6,
        "pj/year": 1e15 / 3.6e6,
        "twh/yr": 1e9,
        "twh/year": 1e9,
        "gwh/yr": 1e6,
        "gwh/year": 1e6,
        "mwh/yr": 1e3,
        "mwh/year": 1e3,
        "kwh/yr": 1.0,
        "kwh/year": 1.0,
    }
    factor = factors.get(normalized)
    return value * factor if factor is not None else None


def _iam_lifetime_years(value: float, unit: str) -> float | None:
    normalized = unit.strip().lower()
    if normalized not in {"year", "years", "yr", "yrs"}:
        return None
    return value


def _select_iam_technology_value(data, technology, region, year):
    """Return an interpolated scalar and its source unit, or None if unmapped."""

    if data is None or "variables" not in data.dims:
        return None
    if "region" not in data.dims:
        return None
    return select_iam_scalar(data, technology, region, year)


def get_losses_per_country(database: list) -> Dict[str, Dict[str, float]]:
    losses = defaultdict(dict)
    for ds in database:
        if ds["name"] in [
            "market for electricity, high voltage",
            "market for electricity, medium voltage",
            "market for electricity, low voltage",
        ]:
            country = ds["location"]
            if "high voltage" in ds["name"]:
                market_type = "high"
            elif "medium voltage" in ds["name"]:
                market_type = "medium"
            else:
                market_type = "low"

            for e in ds["exchanges"]:
                if (
                    e["name"].startswith("market for electricity")
                    and e["type"] == "technosphere"
                ):
                    losses[country].update(
                        {f"Transformation loss {market_type} voltage": e["amount"]}
                    )

            for e in ds["exchanges"]:
                if e["type"] == "production":
                    if "production volume" in e:
                        if "Production volume" not in losses[country]:
                            losses[country].update(
                                {"Production volume": e["production volume"]}
                            )
                        else:
                            if (
                                e["production volume"]
                                > losses[country]["Production volume"]
                            ):
                                losses[country].update(
                                    {"Production volume": e["production volume"]}
                                )

        if (
            ds["name"]
            == "electricity voltage transformation from medium to low voltage"
        ):
            country = ds["location"]
            for e in ds["exchanges"]:
                if (
                    e["name"].startswith("market for electricity")
                    and e["type"] == "technosphere"
                ):
                    losses[country].update(
                        {f"Transmission loss to low voltage": e["amount"] - 1}
                    )

        if (
            ds["name"]
            == "electricity voltage transformation from high to medium voltage"
        ):
            country = ds["location"]
            for e in ds["exchanges"]:
                if (
                    e["name"].startswith("market for electricity")
                    and e["type"] == "technosphere"
                ):
                    losses[country].update(
                        {f"Transmission loss to medium voltage": e["amount"] - 1}
                    )

    return losses


def get_production_weighted_losses(
    losses: Dict[str, Dict[str, float]], locs: List[str]
) -> Dict[str, Dict[str, float]]:
    """
    Return the transformation, transmission and distribution losses at a given voltage level for a given location.
    A weighted average is made of the locations contained in the IAM region.

    """

    # Fetch locations contained in IAM region
    cumul_prod, transf_loss = 0.0, 0.0
    for loc in locs:
        loss = losses.get(loc, {})
        prod = loss.get("Production volume", 0.0)
        transf = loss.get("Transformation loss high voltage", 0.0)

        transf_loss += transf * prod
        cumul_prod += prod

    if cumul_prod == 0:
        return {
            "high": {"transf_loss": 0.0, "distr_loss": 0.0},
            "medium": {"transf_loss": 0.0, "distr_loss": 0.0},
            "low": {"transf_loss": 0.0, "distr_loss": 0.0},
        }

    transf_loss /= cumul_prod

    high = {"transf_loss": transf_loss, "distr_loss": 0.0}

    cumul_prod, transf_loss, distr_loss = 0.0, 0.0, 0.0

    for loc in locs:
        dict_loss = losses.get(
            loc,
            {
                "Transformation loss medium voltage": 0,
                "Transmission loss to medium voltage": 0,
                "Production volume": 0,
            },
        )

        transf_loss += (
            dict_loss.get("Transformation loss medium voltage", 0)
            * dict_loss["Production volume"]
        )
        distr_loss += (
            dict_loss.get("Transmission loss to medium voltage", 0)
            * dict_loss["Production volume"]
        )
        cumul_prod += dict_loss["Production volume"]
    transf_loss /= cumul_prod
    distr_loss /= cumul_prod

    medium = {"transf_loss": transf_loss, "distr_loss": distr_loss}

    cumul_prod, transf_loss, distr_loss = 0.0, 0.0, 0.0

    for loc in locs:
        dict_loss = losses.get(
            loc,
            {
                "Transformation loss low voltage": 0.0,
                "Transmission loss to low voltage": 0.0,
                "Production volume": 0.0,
            },
        )
        transf_loss += (
            dict_loss.get("Transformation loss low voltage", 0)
            * dict_loss["Production volume"]
        )
        distr_loss += (
            dict_loss.get("Transmission loss to low voltage", 0)
            * dict_loss["Production volume"]
        )
        cumul_prod += dict_loss["Production volume"]
    transf_loss /= cumul_prod
    distr_loss /= cumul_prod

    low = {"transf_loss": transf_loss, "distr_loss": distr_loss}

    return {"high": high, "medium": medium, "low": low}


def filter_technology(dataset_names, database, unit="kilowatt hour"):
    return list(
        ws.get_many(
            database,
            ws.either(*[ws.equals("name", name) for name in dataset_names]),
            ws.equals("unit", unit),
        )
    )


def _update_electricity(
    scenario,
    version,
    system_model,
    use_absolute_efficiency,
):

    if scenario["iam data"].electricity_mix is None:
        print("No electricity scenario data available -- skipping")
        return scenario

    source_database = get_scenario_inventory(scenario)
    source_validation = ElectricityValidation(
        model=scenario["model"],
        scenario=scenario["pathway"],
        year=scenario["year"],
        regions=scenario["iam data"].regions,
        database=source_database,
        iam_data=scenario["iam data"],
        system_model=system_model,
    )
    source_checks = source_validation.check_efficiency(capture_only=True)

    electricity = Electricity(
        database=source_database,
        iam_data=scenario["iam data"],
        model=scenario["model"],
        pathway=scenario["pathway"],
        year=scenario["year"],
        version=version,
        system_model=system_model,
        use_absolute_efficiency=use_absolute_efficiency,
        cache=scenario.get("cache"),
        index=scenario.get("index"),
    )

    electricity.create_missing_power_plant_datasets()
    electricity.adjust_coal_power_plant_emissions()
    electricity.correct_texas_oil_chp_combustion_co2()
    electricity.correct_peru_oil_power_combustion_co2()
    electricity.update_efficiency_of_solar_pv()
    electricity.correct_hydropower_water_emissions()
    electricity.create_region_specific_power_plants()

    if scenario["year"] >= 2020:
        electricity.adjust_aluminium_electricity_markets()

    if scenario["iam data"].electricity_mix is not None:
        electricity.update_electricity_markets()

        # Validate the IAM-to-provider composition while the transient
        # technology provenance is still available. Generic relinking may
        # legitimately merge rows when multiple IAM technologies share one
        # ecoinvent supplier.
        vector_validation = ElectricityValidation(
            model=scenario["model"],
            scenario=scenario["pathway"],
            year=scenario["year"],
            regions=scenario["iam data"].regions,
            database=electricity.database,
            iam_data=scenario["iam data"],
            technology_map=electricity.powerplant_map,
            system_model=system_model,
        )
        record_validation_phase(
            scenario, vector_validation.run_supplier_vector_checks()
        )
        electricity.clear_validation_provenance()
    else:
        print("No electricity information found in IAM data. Skipping.")

    if scenario["iam data"].electricity_technology_efficiencies is not None:
        electricity.update_electricity_efficiency()
    else:
        print("No electricity efficiencies found in IAM data. Skipping.")

    electricity.relink_datasets()

    # Scale plant construction after relinking. Indexed inventories cache
    # exchange amounts for relinking, so adjusting them before this pass can
    # cause the cached pre-adjustment amount to be written back.
    electricity.update_power_plant_infrastructure()

    replace_scenario_inventory(scenario, electricity.database)
    scenario["index"] = electricity.index
    scenario["cache"] = electricity.cache

    if "mapping" not in scenario:
        scenario["mapping"] = {}
    scenario["mapping"]["electricity"] = electricity.powerplant_map

    validate = ElectricityValidation(
        model=scenario["model"],
        scenario=scenario["pathway"],
        year=scenario["year"],
        regions=scenario["iam data"].regions,
        database=electricity.database,
        iam_data=scenario["iam data"],
        technology_map=electricity.powerplant_map,
        system_model=system_model,
    )

    validate.source_electricity_checks = source_checks
    record_validation_phase(
        scenario, validate.run_electricity_checks(check_supplier_vectors=False)
    )

    return scenario


def create_fuel_map(database, version, model) -> tuple[InventorySet, dict, dict]:
    """
    Create a mapping between ecoinvent fuel names and IAM fuel names.
    :param database: ecoinvent database
    :type database: list
    :return: mapping between ecoinvent fuel names and IAM fuel names
    :rtype: dict
    """

    mapping = InventorySet(database=database, version=version, model=model)
    fuel_map = mapping.generate_fuel_map()
    # reverse the fuel map to get a mapping from ecoinvent to premise
    fuel_map_reverse: Dict = {}

    for key, value in fuel_map.items():
        for v in list(value):
            fuel_map_reverse[v["reference product"]] = key

    return mapping, fuel_map, fuel_map_reverse


def select_or_interpolate(data, year, **kwargs):
    """
    Sum selected production technologies at `year`, interpolating if needed.

    Market production covers every selected technology. Selecting the first
    array element instead makes production depend on IAM variable ordering.
    """
    if year in data.coords["year"].values:
        selected = data.sel(year=year, **kwargs)
    else:
        selected = data.sel(**kwargs).interp(year=year)
    if "variables" in selected.dims:
        selected = selected.sortby("variables").sum(dim="variables")
    return selected.values.item()


def make_generic_market_dataset(
    name, reference_product, region, comment, unit="kilowatt hour"
):
    return {
        "name": name,
        "reference product": reference_product,
        "location": region,
        "unit": unit,
        "code": str(uuid.uuid4().hex),
        "database": "",
        "comment": comment,
        "regionalized": True,
        "exchanges": [],
    }


class Electricity(BaseTransformation):
    """
    Class that modifies electricity markets in the database based on IAM output data.
    Inherits from `transformation.BaseTransformation`.

    :ivar database: wurst database, which is a list of dictionaries
    :vartype database: list
    :ivar iam_data: IAM data
    :vartype iam_data: premise.data_collection.IAMDataCollection
    :ivar model: name of the IAM model (e.g., "remind", "image")
    :vartype model: str
    :vartype pathway: str
    :ivar year: year of the pathway (e.g., 2030)
    :vartype year: int

    """

    def __init__(
        self,
        database: List[dict],
        iam_data: IAMDataCollection,
        model: str,
        pathway: str,
        year: int,
        version: str,
        system_model: str,
        use_absolute_efficiency: bool = False,
        cache: dict = None,
        index: dict = None,
    ) -> None:
        super().__init__(
            database,
            iam_data,
            model,
            pathway,
            year,
            version,
            system_model,
            cache,
            index,
        )
        self.mapping, self.fuel_map, self.fuel_map_reverse = create_fuel_map(
            self.database, self.version, self.model
        )
        self.powerplant_map = self.mapping.generate_powerplant_map()
        self.complete_consequential_powerplant_map()
        # reverse dictionary of self.powerplant_map
        self.powerplant_map_rev = {}
        for k, v in self.powerplant_map.items():
            for pp in list(v):
                self.powerplant_map_rev[pp["name"]] = k

        self.powerplant_fuels_map = self.mapping.generate_powerplant_fuels_map()
        self.powerplant_fuels_map = {
            k: [x["name"] for x in v] for k, v in self.powerplant_fuels_map.items()
        }

        self.production_per_tech = self.get_production_per_tech_dict()
        losses = get_losses_per_country(self.database)
        self.network_loss = {
            loc: get_production_weighted_losses(
                losses, self.geo.iam_to_ecoinvent_location(loc)
            )
            for loc in self.regions
        }
        self.system_model = system_model
        self.biosphere_dict = biosphere_flows_dictionary(self.version)
        self.use_absolute_efficiency = use_absolute_efficiency

        self.powerplant_min_efficiency, self.powerplant_max_efficiency = (
            self.mapping.generate_powerplant_efficiency_bounds()
        )

    def complete_consequential_powerplant_map(self) -> None:
        """Add valid MSW electricity providers when allocation removes them.

        Consequential ecoinvent models municipal-waste electricity with
        dedicated conversion activities. The cut-off mapping instead targets
        allocated waste-treatment activities, whose reference product is no
        longer electricity in the consequential system model.
        """

        if self.system_model != "consequential":
            return
        candidates = [
            dataset
            for dataset in self.database
            if dataset.get("name")
            == (
                "electricity, from municipal waste incineration to generic "
                "market for electricity, medium voltage"
            )
            and "electricity" in dataset.get("reference product", "").lower()
            and dataset.get("unit") == "kilowatt hour"
        ]
        existing = self.powerplant_map.get("Biomass MSW", [])
        seen = {
            (
                dataset.get("name"),
                dataset.get("reference product"),
                dataset.get("location"),
            )
            for dataset in existing
        }
        self.powerplant_map["Biomass MSW"] = existing + [
            dataset
            for dataset in candidates
            if (
                dataset.get("name"),
                dataset.get("reference product"),
                dataset.get("location"),
            )
            not in seen
        ]

    @lru_cache
    def get_production_per_tech_dict(self) -> Dict[Tuple[str, str], float]:
        """
        Create a dictionary with tuples (technology, country) as keys
        and production volumes as values.
        :return: technology to production volume dictionary
        :rtype: dict
        """

        production_vols = {}

        for technology, datasets in self.powerplant_map.items():
            for dataset in datasets:
                for exc in ws.production(dataset):
                    # even if non-existent, we set a minimum value of 1e-9
                    # because if not, we risk dividing by zero!!!
                    production_vols[(dataset["name"], dataset["location"])] = max(
                        float(exc.get("production volume", 1e-9)), 1e-9
                    )

        return production_vols

    def check_for_production_volume(self, suppliers: List[dict]) -> List[dict]:
        # Remove suppliers that do not have a production volume
        return [
            supplier
            for supplier in suppliers
            if self.get_production_weighted_share(supplier, suppliers) != 0
        ]

    def get_production_weighted_share(
        self, supplier: dict, suppliers: List[dict]
    ) -> float:
        """
        Return the share of production of an electricity-producing dataset in a specific location,
        relative to the summed production of similar technologies in locations contained in
        the same IAM region.
        :param supplier: electricity-producing dataset
        :type supplier: wurst dataset
        :param suppliers: list of electricity-producing datasets
        :type suppliers: list of wurst datasets
        :return: share of production relative to the total population
        :rtype: float
        """

        supplier_key = (supplier["name"], supplier["location"])
        loc_production = float(self.production_per_tech.get(supplier_key, 0.0))

        total_production = sum(
            float(self.production_per_tech.get((s["name"], s["location"]), 0.0))
            for s in suppliers
        )

        # If a corresponding production volume is found.
        if total_production != 0:
            return loc_production / total_production
        # If not, we allocate an equal share of supply
        return 1 / len(suppliers)

    @staticmethod
    def prune_and_normalize_suppliers(
        suppliers: list[tuple[dict, float]], cutoff: float = 0.001
    ) -> list[tuple[dict, float]]:
        """Prune tiny provider shares without dropping an IAM technology."""

        if not suppliers:
            return []
        retained = [supplier for supplier in suppliers if supplier[1] > cutoff]
        if not retained:
            retained = [max(suppliers, key=lambda supplier: supplier[1])]
        total = sum(share for _, share in retained)
        if total <= 0:
            equal_share = 1 / len(retained)
            return [(supplier, equal_share) for supplier, _ in retained]
        return [(supplier, share / total) for supplier, share in retained]

    def clear_validation_provenance(self) -> None:
        """Remove transient IAM labels after incremental vector validation."""

        self.clear_validation_provenance_field("premise electricity technology")

    def create_new_markets_low_voltage(self) -> None:
        """
        Create low voltage market groups for electricity, by receiving medium voltage market groups as input
        and adding transformation and distribution losses. Transformation and distribution losses are taken from ei37.
        Contribution from solar power is added here as well, as most is delivered at low voltage,
        although CSP delivers at high voltage.
        Does not return anything. Modifies the database in place.
        """

        # Loop through the technologies
        technologies = [
            tech
            for tech in self.iam_data.electricity_mix.variables.values
            if is_residential_solar(tech)
        ]

        # Create an empty dataset
        generic_dataset = make_generic_market_dataset(
            name="market group for electricity, low voltage",
            reference_product="electricity, low voltage",
            region="",
            comment=f"Dataset created by `premise` from the IAM model {self.model} "
            f"using the pathway {self.scenario} for the year {self.year}.",
        )

        tech_suppliers_by_region = defaultdict(dict)

        def generate_regional_markets(region: str, period: int) -> dict:
            new_dataset = copy.deepcopy(generic_dataset)
            new_dataset["location"] = region
            new_dataset["code"] = str(uuid.uuid4().hex)

            transf_loss = self.network_loss[region]["low"]["transf_loss"]
            distr_loss = self.network_loss[region]["low"]["distr_loss"]

            # Create a time-weighted average mix
            if self.system_model == "consequential":
                electricity_mix = dict(
                    zip(
                        self.iam_data.electricity_mix.variables.values,
                        self.iam_data.electricity_mix.sel(
                            region=region, year=self.year
                        ).values,
                    )
                )

            else:
                # Create a time-weighted average mix
                electricity_mix = compute_time_weighted_mix(
                    self.iam_data.electricity_mix, region, self.year, period
                )

            production_volume = select_or_interpolate(
                self.iam_data.production_volumes,
                self.year,
                region=region,
                variables=self.iam_data.electricity_mix.variables.values,
            )

            # First, add the reference product exchange
            new_exchanges = [
                {
                    "uncertainty type": 0,
                    "loc": 1,
                    "amount": 1,
                    "type": "production",
                    "production volume": production_volume,
                    "product": "electricity, low voltage",
                    "name": "market group for electricity, low voltage",
                    "unit": "kilowatt hour",
                    "location": region,
                    "regionalized": True,
                }
            ]

            if period != 0:
                # this dataset is for a period of time
                new_dataset["name"] = electricity_market_name("low", period)
                new_dataset["comment"] += (
                    f" Average electricity mix over a {period}"
                    f"-year period {self.year}-{self.year + period}."
                )
                new_exchanges[0]["name"] = new_dataset["name"]

            # Second, add an input of sulfur hexafluoride (SF6) emission to compensate the transformer's leakage
            # And an emission of a corresponding amount
            # Third, transmission line and SF6 supply and emission

            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": 5.4e-8,
                    "amount": 5.4e-8,
                    "type": "technosphere",
                    "product": "sulfur hexafluoride, liquid",
                    "name": "market for sulfur hexafluoride, liquid",
                    "unit": "kilogram",
                    "location": (
                        "RER"
                        if "RER" in self.geo.iam_to_ecoinvent_location(region)
                        else "RoW"
                    ),
                }
            )

            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": 2.99e-9,
                    "amount": 2.99e-9,
                    "type": "biosphere",
                    "input": (
                        "biosphere3",
                        self.biosphere_dict[
                            (
                                "Sulfur hexafluoride",
                                "air",
                                "non-urban air or from high stacks",
                                "kilogram",
                            )
                        ],
                    ),
                    "name": "Sulfur hexafluoride",
                    "unit": "kilogram",
                    "categories": ("air", "non-urban air or from high stacks"),
                },
            )

            location = None
            for loc in ["CH", "CA-QC"]:
                if loc in self.geo.iam_to_ecoinvent_location(region):
                    location = loc
            if location is None:
                location = "RoW"

            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": 8.74e-8,
                    "amount": 8.74e-8,
                    "type": "technosphere",
                    "product": "distribution network, electricity, low voltage",
                    "name": "distribution network construction, electricity, low voltage",
                    "unit": "kilometer",
                    "location": location,
                }
            )

            # Fourth, add the contribution of solar power
            solar_amount = 0
            tech_suppliers = tech_suppliers_by_region[region]
            possible_locations = (
                [region],
                self.geo.iam_to_ecoinvent_location(region),
                ["RER"],
                ["RoW"],
                ["CH"],
            )

            for technology in technologies:
                amount = electricity_mix[technology]
                if not amount > 0:
                    continue
                if technology not in tech_suppliers:
                    datasets = self.powerplant_map.get(technology, ())
                    for locations in possible_locations:
                        suppliers = [
                            ds for ds in datasets if ds["location"] in locations
                        ]
                        if suppliers:
                            break
                    if not suppliers and self.system_model != "consequential":
                        raise IndexError(
                            f"Couldn't find suppliers for {technology} in {region}."
                        )
                    tech_suppliers[technology] = self.prune_and_normalize_suppliers(
                        [
                            (
                                supplier,
                                self.get_production_weighted_share(supplier, suppliers),
                            )
                            for supplier in suppliers
                        ]
                    )

                solar_amount += amount
                for supplier, share in tech_suppliers[technology]:
                    new_exchanges.append(
                        {
                            "uncertainty type": 0,
                            "loc": float(amount * share),
                            "amount": float(amount * share),
                            "type": "technosphere",
                            "product": supplier["reference product"],
                            "name": supplier["name"],
                            "unit": supplier["unit"],
                            "location": supplier["location"],
                            "premise electricity technology": technology,
                        }
                    )

            # Fifth, add:
            # * an input from the medium voltage market minus solar contribution, including distribution loss
            # * a self-consuming input for transformation loss

            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": (1 - solar_amount) * (1 + distr_loss),
                    "amount": (1 - solar_amount) * (1 + distr_loss),
                    "type": "technosphere",
                    "product": "electricity, medium voltage",
                    "name": electricity_market_name("medium", period),
                    "unit": "kilowatt hour",
                    "location": region,
                }
            )

            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": transf_loss,
                    "amount": transf_loss,
                    "type": "technosphere",
                    "product": "electricity, low voltage",
                    "name": new_dataset["name"],
                    "unit": "kilowatt hour",
                    "location": region,
                }
            )

            new_dataset["exchanges"] = new_exchanges

            new_dataset.setdefault("log parameters", {}).update(
                {
                    "distribution loss": distr_loss,
                    "transformation loss": transf_loss,
                    "renewable share": solar_amount / (1 + distr_loss),
                }
            )
            return self.add_geo_definition_metadata(new_dataset)

        new_datasets = [
            generate_regional_markets(region, period)
            for region in self.regions
            for period in electricity_market_periods(self.system_model)
            if region != "World"
        ]

        for dataset in new_datasets:
            self.track_validation_provenance(dataset, "premise electricity technology")

        self.database.extend(new_datasets)

        for ds in new_datasets:
            self.write_log(ds)
            self.add_to_index(ds)

        new_world_dataset = self.generate_world_market(
            dataset=copy.deepcopy(generic_dataset),
            regions=self.regions,
        )
        self.database.append(new_world_dataset)
        self.add_to_index(new_world_dataset)
        self.write_log(new_world_dataset)

    def create_new_markets_medium_voltage(self) -> None:
        """
        Create medium voltage market groups for electricity, by receiving high voltage market groups as inputs
        and adding transformation and distribution losses.
        Contribution from solar power is added in low voltage market groups.
        Does not return anything. Modifies the database in place.
        """

        # Create an empty dataset
        generic_dataset = make_generic_market_dataset(
            name="market group for electricity, medium voltage",
            reference_product="electricity, medium voltage",
            region="",
            comment=f"Dataset created by `premise` from the IAM model {self.model} "
            f"using the pathway {self.scenario} for the year {self.year}.",
        )

        def generate_regional_markets(region: str, period: int) -> dict:

            new_dataset = copy.deepcopy(generic_dataset)
            new_dataset["location"] = region
            new_dataset["code"] = str(uuid.uuid4().hex)

            transf_loss = self.network_loss[region]["medium"]["transf_loss"]
            distr_loss = self.network_loss[region]["medium"]["distr_loss"]

            # fetch production volume
            production_volume = select_or_interpolate(
                self.iam_data.production_volumes,
                self.year,
                region=region,
                variables=self.iam_data.electricity_mix.variables.values,
            )

            # First, add the reference product exchange
            new_exchanges = [
                {
                    "uncertainty type": 0,
                    "loc": 1,
                    "amount": 1,
                    "type": "production",
                    "production volume": production_volume,
                    "product": "electricity, medium voltage",
                    "name": "market group for electricity, medium voltage",
                    "unit": "kilowatt hour",
                    "location": region,
                }
            ]

            # Second, add:
            # * an input from the high voltage market, including transmission loss
            # * a self-consuming input for transformation loss

            if period != 0:
                # this dataset is for a period of time
                new_dataset["name"] = electricity_market_name("medium", period)
                new_dataset["comment"] += (
                    f" Average electricity mix over a {period}"
                    f"-year period {self.year}-{self.year + period}."
                )
                new_exchanges[0]["name"] = new_dataset["name"]

            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": 1 + distr_loss,
                    "amount": 1 + distr_loss,
                    "type": "technosphere",
                    "product": "electricity, high voltage",
                    "name": electricity_market_name("high", period),
                    "unit": "kilowatt hour",
                    "location": region,
                }
            )

            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": transf_loss,
                    "amount": transf_loss,
                    "type": "technosphere",
                    "product": "electricity, medium voltage",
                    "name": new_dataset["name"],
                    "unit": "kilowatt hour",
                    "location": region,
                }
            )

            # Third, add an input to of sulfur hexafluoride emission to compensate the transformer's leakage
            # And an emission of a corresponding amount

            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": 5.4e-8,
                    "amount": 5.4e-8,
                    "type": "technosphere",
                    "product": "sulfur hexafluoride, liquid",
                    "name": "market for sulfur hexafluoride, liquid",
                    "unit": "kilogram",
                    "location": (
                        "RER"
                        if "RER" in self.geo.iam_to_ecoinvent_location(region)
                        else "RoW"
                    ),
                }
            )
            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": 5.4e-8,
                    "amount": 5.4e-8,
                    "type": "biosphere",
                    "input": (
                        "biosphere3",
                        self.biosphere_dict[
                            (
                                "Sulfur hexafluoride",
                                "air",
                                "non-urban air or from high stacks",
                                "kilogram",
                            )
                        ],
                    ),
                    "name": "Sulfur hexafluoride",
                    "unit": "kilogram",
                    "categories": ("air", "non-urban air or from high stacks"),
                },
            )

            # Fourth, transmission line
            location = None
            for loc in ["CH", "CA-QC"]:
                if loc in self.geo.iam_to_ecoinvent_location(region):
                    location = loc
            if location is None:
                location = "RoW"

            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": 1.8628e-8,
                    "amount": 1.8628e-8,
                    "type": "technosphere",
                    "product": "transmission network, electricity, medium voltage",
                    "name": "transmission network construction, electricity, medium voltage",
                    "unit": "kilometer",
                    "location": location,
                }
            )

            new_dataset["exchanges"] = new_exchanges

            new_dataset.setdefault("log parameters", {}).update(
                {
                    "distribution loss": distr_loss,
                    "transformation loss": transf_loss,
                    "renewable share": 0.0,
                }
            )

            return self.add_geo_definition_metadata(new_dataset)

        new_datasets = [
            generate_regional_markets(region, period)
            for region in self.regions
            for period in electricity_market_periods(self.system_model)
            if region != "World"
        ]

        self.database.extend(new_datasets)

        for ds in new_datasets:
            self.write_log(ds)
            self.add_to_index(ds)

        new_world_dataset = self.generate_world_market(
            dataset=copy.deepcopy(generic_dataset),
            regions=self.regions,
        )
        self.database.append(new_world_dataset)
        self.add_to_index(new_world_dataset)
        self.write_log(new_world_dataset)

    def create_new_markets_high_voltage(self) -> None:
        """
        Create high voltage market groups for electricity, based on electricity mixes given by the IAM scenario.
        Contribution from solar power is added in low voltage market groups.
        Does not return anything. Modifies the database in place.
        """

        # Loop through the technologies
        technologies = [
            tech
            for tech in self.iam_data.electricity_mix.variables.values
            if not is_residential_solar(tech)
        ]

        # Get the possible names of ecoinvent datasets
        ecoinvent_technologies = {
            technology: self.powerplant_map[technology] for technology in technologies
        }

        generic_dataset = make_generic_market_dataset(
            name="market group for electricity, high voltage",
            reference_product="electricity, high voltage",
            region="",
            comment=f"Dataset created by `premise` from the IAM model {self.model} "
            f"using the pathway {self.scenario} for the year {self.year}.",
        )

        tech_suppliers_by_region = {}

        def generate_regional_markets(region: str, period: int) -> dict:

            new_dataset = copy.deepcopy(generic_dataset)
            new_dataset["location"] = region
            new_dataset["code"] = str(uuid.uuid4().hex)

            # Second, add transformation loss
            transf_loss = self.network_loss[region]["high"]["transf_loss"]

            tech_suppliers = tech_suppliers_by_region.get(region)
            if tech_suppliers is None:
                # Fetch electricity-producing technologies contained in the IAM region.
                # If they cannot be found for the ecoinvent locations concerned,
                # widen the scope to EU-based datasets, RoW, and finally Switzerland.
                ecoinvent_regions = self.geo.iam_to_ecoinvent_location(region)
                possible_locations = [
                    [region],
                    ecoinvent_regions,
                    ["RER"],
                    ["RoW"],
                    ["CH"],
                    list(self.ecoinvent_to_iam_loc.keys()),
                ]
                tech_suppliers = defaultdict(list)

                for technology, datasets in ecoinvent_technologies.items():
                    suppliers = []

                    for counter in range(len(possible_locations)):
                        suppliers = [
                            ds
                            for ds in datasets
                            if any(
                                ds["location"] == x for x in possible_locations[counter]
                            )
                        ]

                        if len(suppliers) > 0:
                            break

                    for supplier in suppliers:
                        share = self.get_production_weighted_share(supplier, suppliers)
                        tech_suppliers[technology].append((supplier, share))

                    tech_suppliers[technology] = self.prune_and_normalize_suppliers(
                        tech_suppliers[technology]
                    )

                tech_suppliers_by_region[region] = tech_suppliers

            if self.system_model == "consequential":
                electricity_mix = dict(
                    zip(
                        self.iam_data.electricity_mix.variables.values,
                        self.iam_data.electricity_mix.sel(
                            region=region, year=self.year
                        ).values,
                    )
                )

            else:
                electricity_mix = compute_time_weighted_mix(
                    self.iam_data.electricity_mix, region, self.year, period
                )

            # Residential PV supplies the low-voltage market directly.
            total = sum(electricity_mix[technology] for technology in technologies)
            electricity_mix = {
                tech: electricity_mix[tech] / total for tech in technologies
            }

            # fetch production volume
            production_volume = select_or_interpolate(
                self.iam_data.production_volumes,
                self.year,
                region=region,
                variables=self.iam_data.electricity_mix.variables.values,
            )

            # First, add the reference product exchange
            new_exchanges = [
                {
                    "uncertainty type": 0,
                    "loc": 1,
                    "amount": 1,
                    "type": "production",
                    "production volume": float(production_volume),
                    "product": "electricity, high voltage",
                    "name": "market group for electricity, high voltage",
                    "unit": "kilowatt hour",
                    "location": region,
                }
            ]

            new_exchanges.append(
                {
                    "uncertainty type": 0,
                    "loc": transf_loss,
                    "amount": transf_loss,
                    "type": "technosphere",
                    "product": "electricity, high voltage",
                    "name": "market group for electricity, high voltage",
                    "unit": "kilowatt hour",
                    "location": region,
                }
            )

            if period != 0:
                # this dataset is for a period of time
                new_dataset["name"] = electricity_market_name("high", period)
                new_dataset["comment"] += (
                    f" Average electricity mix over a {period}"
                    f"-year period {self.year}-{self.year + period}."
                )
                new_exchanges[0]["name"] = new_dataset["name"]
                new_exchanges[-1]["name"] = new_dataset["name"]

            # calculate the share of renewable energy in the mix
            renewable_share = 0
            renewable_techs = [
                "solar",
                "wind",
                "geothermal",
                "hydro",
                "biomass",
                "biogas",
                "wave",
            ]
            for tech in electricity_mix:
                if any(x in tech.lower() for x in renewable_techs):
                    renewable_share += electricity_mix[tech]

            for technology in technologies:
                # If the given technology contributes to the mix
                if electricity_mix[technology] > 0:
                    # Contribution in supply
                    amount = electricity_mix[technology]

                    for supplier, share in tech_suppliers[technology]:
                        new_exchanges.append(
                            {
                                "uncertainty type": 0,
                                "loc": float(amount * share),
                                "amount": float(amount * share),
                                "type": "technosphere",
                                "product": supplier["reference product"],
                                "name": supplier["name"],
                                "unit": supplier["unit"],
                                "location": supplier["location"],
                                "premise electricity technology": technology,
                            }
                        )

            new_dataset["exchanges"] = new_exchanges

            new_dataset.setdefault("log parameters", {}).update(
                {
                    "distribution loss": 0.0,
                    "transformation loss": transf_loss,
                    "renewable share": renewable_share / sum(electricity_mix.values()),
                }
            )

            return self.add_geo_definition_metadata(new_dataset)

        new_datasets = [
            generate_regional_markets(region, period)
            for period in electricity_market_periods(self.system_model)
            for region in self.regions
            if region != "World"
        ]

        for dataset in new_datasets:
            self.track_validation_provenance(dataset, "premise electricity technology")

        self.database.extend(new_datasets)

        for ds in new_datasets:
            self.write_log(ds)
            self.add_to_index(ds)

        new_world_dataset = self.generate_world_market(
            dataset=copy.deepcopy(generic_dataset),
            regions=self.regions,
        )
        self.database.append(new_world_dataset)
        self.add_to_index(new_world_dataset)
        self.write_log(new_world_dataset)

    def generate_world_market(
        self,
        dataset: dict,
        regions: List[str],
    ) -> dict:
        """
        Generate the world market for a given dataset and product variables.

        :param dataset: The dataset for which to generate the world market.
        :param regions: A dictionary of activity datasets, keyed by region.

        This function generates the world market exchanges for a given dataset and set of product variables.
        It first filters out non-production exchanges from the dataset, and then calculates the total production
        volume for the world using the given product variables. For each region, it calculates the share of the
        production volume and adds a technosphere exchange to the dataset with the appropriate share.

        """

        # rename location
        dataset["location"] = "World"
        dataset["code"] = str(uuid.uuid4().hex)

        # remove existing production exchange if any
        dataset["exchanges"] = [
            exc for exc in dataset["exchanges"] if exc["type"] != "production"
        ]

        if self.year in self.iam_data.production_volumes.coords["year"].values:
            production_volume = (
                self.iam_data.production_volumes.sel(
                    region=regions,
                    variables=self.iam_data.electricity_mix.variables.values,
                    year=self.year,
                )
                .sum(dim=["region", "variables"])
                .values.item(0)
            )
        else:
            production_volume = (
                self.iam_data.production_volumes.sel(
                    region=regions,
                    variables=self.iam_data.electricity_mix.variables.values,
                )
                .interp(year=self.year)
                .sum(dim=["region", "variables"])
                .values.item(0)
            )

        # add production exchange
        dataset["exchanges"].append(
            {
                "uncertainty type": 0,
                "loc": 1,
                "amount": 1,
                "type": "production",
                "production volume": production_volume,
                "product": dataset["reference product"],
                "name": dataset["name"],
                "unit": dataset["unit"],
                "location": "World",
            }
        )

        # Filter out non-production exchanges
        dataset["exchanges"] = [
            e for e in dataset["exchanges"] if e["type"] == "production"
        ]

        # Calculate share of production volume for each region
        for r in regions:
            if r == "World":
                continue

            if self.year in self.iam_data.production_volumes.coords["year"].values:
                share = (
                    self.iam_data.production_volumes.sel(
                        region=r,
                        variables=self.iam_data.electricity_mix.variables.values,
                        year=self.year,
                    ).sum(dim="variables")
                    / self.iam_data.production_volumes.sel(
                        region=[
                            x
                            for x in self.iam_data.production_volumes.region.values
                            if x != "World"
                        ],
                        variables=self.iam_data.electricity_mix.variables.values,
                        year=self.year,
                    ).sum(dim=["variables", "region"])
                ).values
            else:
                share = (
                    (
                        self.iam_data.production_volumes.sel(
                            region=r,
                            variables=self.iam_data.electricity_mix.variables.values,
                        ).sum(dim="variables")
                        / self.iam_data.production_volumes.sel(
                            region=[
                                x
                                for x in self.iam_data.production_volumes.region.values
                                if x != "World"
                            ],
                            variables=self.iam_data.electricity_mix.variables.values,
                        ).sum(dim=["variables", "region"])
                    )
                    .interp(
                        year=self.year,
                        kwargs={"fill_value": "extrapolate"},
                    )
                    .values
                )

            if np.isnan(share):
                print("Incorrect market share for", dataset["name"], "in", r)
                share = 0.0

            if share > 0:
                # Add exchange for the region
                exchange = {
                    "uncertainty type": 0,
                    "amount": share,
                    "type": "technosphere",
                    "product": dataset["reference product"],
                    "name": dataset["name"],
                    "unit": dataset["unit"],
                    "location": r,
                }
                dataset["exchanges"].append(exchange)

        return dataset

    def correct_hydropower_water_emissions(self) -> None:
        """Correct Swiss reservoir and pumped-storage evaporation, conserving water.

        Flury and Frischknecht (2012), sections 4.1.3 and 4.2.1, use the same
        evaporation for both technologies. Keep each dataset's turbine-water
        withdrawal and calculate its discharge as withdrawal minus evaporation.
        https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Energy/flury-2012-hydroelectric-power-generation.pdf
        """
        factors = get_water_consumption_factors()
        for dataset in ws.get_many(
            self.database,
            ws.equals("location", "CH"),
            ws.equals("unit", "kilowatt hour"),
        ):
            settings = next(
                (
                    value
                    for name, value in factors.items()
                    if dataset["name"] == name
                    or dataset["name"].startswith(name + ",")
                    or dataset["name"].startswith(name + "_")
                ),
                None,
            )
            if settings is None:
                continue
            withdrawal = list(
                ws.biosphere(
                    dataset,
                    ws.equals("name", "Water, turbine use, unspecified natural origin"),
                    ws.equals("unit", "cubic meter"),
                    ws.equals("categories", ("natural resource", "in water")),
                )
            )
            water = {}
            for compartment in ("air", "water"):
                water[compartment] = [
                    exc
                    for exc in ws.biosphere(dataset)
                    if exc["name"] == "Water"
                    and exc["unit"] == "cubic meter"
                    and tuple(exc.get("categories", ()))
                    in ((compartment,), (compartment, "unspecified"))
                ]
            if not withdrawal or any(len(flows) != 1 for flows in water.values()):
                raise ValueError(
                    f"Cannot balance hydropower water flows for {dataset['name']} "
                    f"in CH: expected turbine withdrawal and one discharge and evaporation flow"
                )
            amount_in = sum(exc["amount"] for exc in withdrawal)
            evaporation = settings["evaporation"]
            if not np.isfinite(amount_in) or not 0 <= evaporation <= amount_in:
                raise ValueError(
                    f"Invalid hydropower water balance for {dataset['name']} in CH: "
                    f"withdrawal={amount_in}, evaporation={evaporation}"
                )
            for compartment, amount in (
                ("air", evaporation),
                ("water", amount_in - evaporation),
            ):
                exc = water[compartment][0]
                if exc["amount"] == amount:
                    continue
                if exc["amount"] == 0 or amount == 0:
                    # Relative uncertainty cannot be rescaled from/to zero.
                    exc["amount"] = amount
                    exc["uncertainty type"] = 0
                    exc["loc"] = amount
                    for field in ("scale", "shape", "minimum", "maximum", "negative"):
                        exc.pop(field, None)
                else:
                    rescale_exchange(
                        exc, amount / exc["amount"], remove_uncertainty=False
                    )
                    exc["amount"] = amount

    def correct_texas_oil_chp_combustion_co2(self) -> None:
        """Reconcile ecoinvent 3.12 Texas oil CHP combustion CO2 with its fuel."""
        if self.version != "3.12" or self.system_model != "cutoff":
            return

        electricity_only = "electricity production, oil"
        cogeneration = "heat and power co-generation, oil"
        activities = list(
            ws.get_many(
                self.database,
                ws.equals("location", "US-TRE"),
                ws.either(ws.equals("name", electricity_only), ws.equals("name", cogeneration)),
            )
        )
        references = [
            ds for ds in activities
            if ds["name"] == electricity_only
            and ds["reference product"] == "electricity, high voltage"
        ]
        if len(references) != 1:
            return

        def fuel_and_combustion(ds):
            fuel = sum(
                ex["amount"]
                for ex in ws.technosphere(ds)
                if ex["unit"] == "kilogram"
                and ex.get("product", ex["name"]) == "heavy fuel oil"
                and ex["amount"] > 0
            )
            carbon = [
                ex for ex in ws.biosphere(ds)
                if ex["name"] == "Carbon dioxide, fossil"
                and ex["unit"] == "kilogram"
                and ex["amount"] > 0
            ]
            if fuel <= 0 or len(carbon) != 2:
                return None
            # These entries contain a small limestone treatment emission and
            # a larger combustion emission, both recorded as fossil CO2.
            return fuel, max(carbon, key=lambda ex: ex["amount"])

        reference = fuel_and_combustion(references[0])
        if reference is None:
            return
        reference_fuel, reference_co2 = reference
        factor = reference_co2["amount"] / reference_fuel
        carbon_limit = 44 / 12  # kg CO2 from one kg of pure carbon
        if not 0 < factor <= carbon_limit:
            return
        for dataset in activities:
            if dataset["name"] != cogeneration:
                continue
            target = fuel_and_combustion(dataset)
            if target is None:
                continue
            fuel, exchange = target
            old = exchange["amount"]
            if old / fuel <= carbon_limit:
                continue
            # Both source inventories cite eGRID 2010 for combustion CO2.
            # Use the Texas electricity-only oil factor on the allocated CHP fuel.
            new = float(fuel * factor)
            rescale_exchange(exchange, new / old, remove_uncertainty=False)
            exchange["amount"] = new
            reference_id = references[0].get("code") or " | ".join(
                str(references[0].get(field, ""))
                for field in ("name", "reference product", "location")
            )
            dataset.setdefault("log parameters", {}).update({
                "Texas oil CHP original fossil combustion CO2": float(old),
                "Texas oil CHP corrected fossil combustion CO2": new,
                "Texas oil combustion CO2 per kg heavy fuel oil": float(factor),
                "Texas oil combustion CO2 reference": reference_id,
            })
            self.write_log(dataset=dataset, status="updated")

    def correct_peru_oil_power_combustion_co2(self) -> None:
        """Use the AP-42 distillate factor for the ecoinvent 3.12 Peru diesel fleet."""
        if self.version != "3.12" or self.system_model != "cutoff":
            return
        for dataset in ws.get_many(
            self.database,
            ws.equals("name", "electricity production, oil"),
            ws.equals("location", "PE"),
            ws.equals("reference product", "electricity, high voltage"),
        ):
            fuels = [
                ex for ex in ws.technosphere(dataset)
                if ex.get("product", ex["name"]) == "diesel"
                and ex["unit"] == "kilogram"
                and ex["amount"] > 0
            ]
            carbon = [
                ex for ex in ws.biosphere(dataset)
                if ex["name"] == "Carbon dioxide, fossil" and ex["unit"] == "kilogram"
            ]
            # This specific inventory uses EPA AP-42 table 1.3-12. The source
            # paired diesel consumption with the No. 6 residual oil factor.
            # Check the original exchange before correcting it, so reruns or a
            # corrected source inventory do not repeat the change.
            if len(fuels) != 1 or len(carbon) != 1 or not np.isclose(
                carbon[0]["amount"], 0.871561877768164, rtol=1e-7, atol=0
            ):
                continue
            exchange = carbon[0]
            old = float(exchange["amount"])
            rescale_exchange(exchange, 22_300 / 25_000, remove_uncertainty=False)
            dataset.setdefault("log parameters", {}).update({
                "Peru oil power original fossil combustion CO2": old,
                "Peru oil power corrected fossil combustion CO2": float(exchange["amount"]),
                "Peru oil power combustion CO2 reference": "EPA AP-42 table 1.3-12, No. 2 distillate oil",
            })
            self.write_log(dataset=dataset, status="updated")

    def update_efficiency_of_solar_pv(self) -> None:
        """
        Update the efficiency of solar PV modules.
        We look at how many square meters are needed per kilowatt of installed capacity
        to obtain the current efficiency.
        Then we update the surface needed according to the projected efficiency.
        :return:
        """

        possible_techs = [
            "micro-Si",
            "single-Si",
            "multi-Si",
            "CIGS",
            "CIS",
            "CdTe",
            "perovskite",
            "GaAs",
        ]

        # TODO: check if IAM data provides efficiencies for PV panels and use them instead

        # efficiency of modules in the future
        module_eff = get_efficiency_solar_photovoltaics()
        original_pv_areas = {
            pv_identity(d): module_area(d)
            for d in self.database
            if "pv capacity kwp" in d
        }

        datasets = ws.get_many(
            self.database,
            *[
                ws.contains("name", "photovoltaic"),
                ws.either(
                    ws.contains("name", "installation"),
                    ws.contains("name", "construction"),
                ),
                # Electrical installation is wiring/BOS, not a PV plant with
                # an installed capacity and module area to adjust.
                ws.doesnt_contain_any(
                    "name", ["market", "factory", "module", "electric installation"]
                ),
                ws.equals("unit", "unit"),
            ],
        )

        for dataset in datasets:
            if "pv capacity kwp" in dataset:
                self._update_pv_2026_efficiency(dataset, module_eff)
                continue
            numbers = re.findall(r"[-+]?\d*\.\d+|\d+", dataset["name"])
            if not numbers:
                print(f"No numerical value found in dataset name: {dataset['name']}")
                continue

            power = float(numbers[0])

            if "mwp" in dataset["name"].lower():
                power *= 1000

            pv_tech = [
                i for i in possible_techs if i.lower() in dataset["name"].lower()
            ]

            if len(pv_tech) > 0:
                pv_tech = pv_tech[0]

            if pv_tech:
                scaling_factor = None
                for exc in ws.technosphere(
                    dataset,
                    ws.either(
                        ws.contains("name", "photovoltaic"),
                        ws.contains("name", "open ground"),
                    ),
                    ws.equals("unit", "square meter"),
                ):
                    surface = float(exc["amount"])
                    max_power = surface  # in kW, since we assume a constant 1,000W/m^2
                    current_eff = power / max_power

                    if self.year in module_eff.coords["year"].values:
                        new_mean_eff = module_eff.sel(
                            technology=pv_tech, year=self.year, efficiency_type="mean"
                        ).values
                        new_min_eff = module_eff.sel(
                            technology=pv_tech, year=self.year, efficiency_type="min"
                        ).values
                        new_max_eff = module_eff.sel(
                            technology=pv_tech, year=self.year, efficiency_type="max"
                        ).values
                    else:
                        new_mean_eff = (
                            module_eff.sel(technology=pv_tech, efficiency_type="mean")
                            .interp(
                                year=self.year, kwargs={"fill_value": "extrapolate"}
                            )
                            .values
                        )
                        new_min_eff = (
                            module_eff.sel(technology=pv_tech, efficiency_type="min")
                            .interp(
                                year=self.year, kwargs={"fill_value": "extrapolate"}
                            )
                            .values
                        )
                        new_max_eff = (
                            module_eff.sel(technology=pv_tech, efficiency_type="max")
                            .interp(
                                year=self.year, kwargs={"fill_value": "extrapolate"}
                            )
                            .values
                        )

                    # in case self.year <10 or >2050
                    new_mean_eff = np.clip(new_mean_eff, 0.1, 0.30)
                    new_min_eff = np.clip(new_min_eff, 0.1, 0.30)
                    new_max_eff = np.clip(new_max_eff, 0.1, 0.30)

                    # We only update the efficiency if it is higher than the current one.
                    if new_mean_eff.sum() >= current_eff:
                        scaling_factor = float(current_eff / new_mean_eff)
                        exc["amount"] *= scaling_factor
                        exc["uncertainty type"] = 5
                        exc["loc"] = float(exc["amount"])
                        exc["minimum"] = float(
                            exc["amount"] * (new_min_eff / new_mean_eff)
                        )
                        exc["maximum"] = float(
                            exc["amount"] * (new_max_eff / new_mean_eff)
                        )

                        if "comment" not in dataset:
                            dataset["comment"] = ""

                        dataset["comment"] += (
                            f" `premise` has changed the efficiency "
                            f"of this photovoltaic installation "
                            f"from {int(current_eff * 100)} pct. to {int(new_mean_eff * 100)} pt."
                        )

                        dataset.setdefault("log parameters", {}).update(
                            {"old efficiency": current_eff}
                        )
                        dataset.setdefault("log parameters", {}).update(
                            {"new efficiency": new_mean_eff}
                        )

                        # add to log
                        self.write_log(dataset=dataset, status="updated")

                # we also want to scale down the EoL dataset
                if scaling_factor:
                    for exc in ws.technosphere(
                        dataset,
                        ws.contains("name", "treatment"),
                        ws.equals("unit", "kilogram"),
                    ):
                        exc["amount"] *= scaling_factor

        self._update_pv_cleaning_water(original_pv_areas)

    def _update_pv_cleaning_water(self, original_areas):
        """Keep lifetime module cleaning consistent with the updated module area."""
        plants = {
            pv_identity(d): module_area(d)
            for d in self.database
            if "pv capacity kwp" in d
        }
        if not plants:
            return
        for dataset in self.database:
            if dataset["unit"] != "kilowatt hour":
                continue
            area = sum(
                e["amount"] * plants[pv_identity(e)]
                for e in dataset["exchanges"]
                if e["type"] == "technosphere" and pv_identity(e) in plants
            )
            if area <= 0:
                continue
            original_area = sum(
                e["amount"] * original_areas[pv_identity(e)]
                for e in dataset["exchanges"]
                if e["type"] == "technosphere" and pv_identity(e) in original_areas
            )
            if original_area <= 0 or area == original_area:
                continue
            self._scale_pv_cleaning_water(dataset, area / original_area)

    @staticmethod
    def _scale_pv_cleaning_water(dataset, area_ratio):
        for exchange in dataset["exchanges"]:
            name = exchange["name"].lower()
            if (
                name == "market for tap water"
                or "treatment of wastewater" in name
                or (name == "water" and exchange["type"] == "biosphere")
            ):
                rescale_exchange(exchange, area_ratio, remove_uncertainty=False)

    def _update_pv_2026_efficiency(self, dataset, module_eff):
        """Scale module-dependent inputs from total module area and rated power.

        A system can contain several module technologies and a different mounting
        area. Neither an individual module input nor mounting area represents its
        total generating surface. Fixed wiring, inverters and buildings retain
        their capacity-based quantities.
        """
        current = float(dataset["pv capacity kwp"]) / module_area(dataset)
        projection = module_eff.sel(technology=dataset["pv technology"])
        if self.year in projection.coords["year"].values:
            projection = projection.sel(year=self.year)
        else:
            projection = projection.interp(
                year=self.year, kwargs={"fill_value": "extrapolate"}
            )
        mean = float(np.clip(projection.sel(efficiency_type="mean"), 0.1, 0.30))
        if mean <= current:
            return
        low = max(
            current,
            min(mean, float(np.clip(projection.sel(efficiency_type="min"), 0.1, 0.30))),
        )
        high = max(
            mean, float(np.clip(projection.sel(efficiency_type="max"), 0.1, 0.30))
        )
        factor = current / mean
        for exchange in dataset["exchanges"]:
            if module_exchange(exchange):
                original = exchange["amount"]
                rescale_exchange(exchange, factor)
                exchange.update(
                    {
                        "uncertainty type": 5,
                        "minimum": original * current / high,
                        "maximum": original * current / low,
                    }
                )
            elif exchange["type"] == "technosphere" and (
                (
                    exchange["unit"] == "square meter"
                    and "photovoltaic mounting" in exchange["name"]
                )
                or (
                    exchange["unit"] == "kilogram"
                    and "treatment" in exchange["name"]
                    and "photovoltaic module" in exchange["name"]
                )
            ):
                rescale_exchange(exchange, factor, remove_uncertainty=False)
        dataset["comment"] = dataset.get("comment", "") + (
            f" premise increased module efficiency from {current:.2%} to {mean:.2%}; "
            "module area, associated mounting and module end-of-life inputs were scaled together."
        )
        dataset.setdefault("log parameters", {}).update(
            {
                "old efficiency": current,
                "new efficiency": mean,
            }
        )
        self.write_log(dataset=dataset, status="updated")

    def create_region_specific_power_plants(self):
        """
        Some power plant inventories are not native to ecoinvent
        but imported. However, they are defined for a specific location
        (mostly European), but are used in many electricity markets
        (non-European). Hence, we create region-specific versions of these datasets,
        to align inputs providers with the geographical scope of the region.

        """

        all_plants = []

        techs = [
            "Biomass CHP CCS",
            "Biomass ST",
            "Biomass ST CCS",
            "Biomass IGCC CCS",
            "Biomass IGCC",
            "Coal IGCC",
            "Coal PC CCS",
            "Coal CHP CCS",
            "Coal IGCC CCS",
            "Coal SC",
            "Gas CHP CCS",
            "Gas CC CCS",
            "Oil CC CCS",
            # "Oil ST",
            # "Oil CC",
            # "Coal PC",
            "Coal CF 80-20",
            "Coal CF 50-50",
            "Storage, Battery",
            "Storage, Hydrogen",
        ]

        datasets_to_duplicate = [
            dataset
            for technology, datasets in self.powerplant_map.items()
            for dataset in datasets
            if technology in techs
        ]

        datasets_to_duplicate = [
            ds
            for ds in self.database
            if "hydrogen storage, for grid-balancing" in ds["name"]
        ] + datasets_to_duplicate

        datasets_to_duplicate.extend(
            [
                ds
                for ds in self.database
                if any(
                    x in ds["name"]
                    for x in [
                        "carbon dioxide storage from",
                        "carbon dioxide storage at",
                        "carbon dioxide, captured from hard coal",
                        "carbon dioxide, captured from lignite",
                        "carbon dioxide, captured from natural gas",
                        "carbon dioxide, captured at wood burning",
                        "carbon dioxide, captured at hydrogen burning",
                    ]
                )
            ]
        )

        for dataset in datasets_to_duplicate:
            new_plants = self.fetch_proxies(
                datasets=[
                    dataset,
                ],
            )

            for new_plant in new_plants.values():
                self.add_to_index(new_plant)

            # we need to adjust the need for CO2 capture and storage
            # based on the electricity provider in the dataset
            # hence, we want to know how much CO2 is released
            # by each provider, and capture 90% of the amount

            if "CHP CCS" in self.powerplant_map_rev.get(dataset["name"], ""):
                for plant in new_plants.values():
                    co2_amount = 0

                    providers = [
                        e
                        for e in plant["exchanges"]
                        if e["type"] == "technosphere" and e["unit"] == "kilowatt hour"
                    ]

                    for provider in providers:
                        provider_ds = ws.get_one(
                            self.database,
                            ws.equals("name", provider["name"]),
                            ws.equals("location", provider["location"]),
                            ws.equals("reference product", provider["product"]),
                            ws.equals("unit", provider["unit"]),
                        )
                        co2_amount += sum(
                            f["amount"] * provider["amount"]
                            for f in ws.biosphere(
                                provider_ds,
                                ws.contains("name", "Carbon dioxide, "),
                            )
                        )

                    for exc in plant["exchanges"]:
                        if (
                            exc["type"] == "technosphere"
                            and exc["unit"] == "kilogram"
                            and exc["name"].startswith("carbon dioxide, captured")
                        ):
                            exc["amount"] = co2_amount * 0.9

                        if (
                            exc["type"] == "biosphere"
                            and exc["unit"] == "kilogram"
                            and exc["name"].startswith("Carbon dioxide, fossil")
                        ):
                            exc["amount"] = co2_amount * 0.9 * -1

            all_plants.extend(new_plants.values())

        self.database.extend(all_plants)

        for dataset in all_plants:
            self.write_log(dataset=dataset)

        # update self.powerplant_map
        self.powerplant_map = self.mapping.generate_powerplant_map()
        self.complete_consequential_powerplant_map()

    def update_power_plant_infrastructure(self) -> None:
        """Allocate plant construction over REMIND lifetime electricity output.

        A plant infrastructure exchange is changed only when the IAM mapping
        supplies generation, installed capacity and lifetime and the ecoinvent
        plant product name states its reference capacity. The plant lifetime is
        assumed to equal the REMIND lifetime. The load factor is bounded by
        zero and one, and scaling requires a positive load factor.
        """

        generation_data = getattr(self.iam_data, "electricity_generation", None)
        capacity_data = getattr(self.iam_data, "electricity_capacity", None)
        lifetime_data = getattr(
            self.iam_data, "electricity_technology_lifetimes", None
        )
        mappings = load_electricity_variables()
        heat_settings = utilization_config(self.model, "solid_heat")
        coproduct = heat_settings.get("references", {}).get(
            heat_settings.get("electricity_coproduct_reference")
        )
        infrastructure_map = self.powerplant_map
        pv_module_areas = {}
        if self.model == "remind":
            infrastructure_map = self.powerplant_map.copy()
            # REMIND has one PV series. Apply it to all country adapters for
            # infrastructure only, without adding suppliers to the market mix.
            pv_technology = "Solar PV Centralized"
            pv_datasets = {
                pv_identity(d): d for d in infrastructure_map.get(pv_technology, ())
            }
            for dataset in self.database:
                if dataset["name"] in PV_COUNTRY_ADAPTER_NAMES:
                    pv_datasets.setdefault(pv_identity(dataset), dataset)
                elif "pv capacity kwp" in dataset:
                    pv_module_areas[pv_identity(dataset)] = module_area(dataset)
            if pv_datasets:
                infrastructure_map[pv_technology] = list(pv_datasets.values())

        for technology, datasets in infrastructure_map.items():
            mapping = mappings.get(technology, {})
            capacity_variable = mapping.get("capacity_aliases", {}).get(self.model)
            lifetime_variable = mapping.get("lifetime_aliases", {}).get(self.model)

            def select_mapped_value(data, alias_key, mapped_technology=None):
                mapped_technology = mapped_technology or technology
                alias = mappings.get(mapped_technology, {}).get(alias_key, {}).get(self.model)
                candidates = [mapped_technology]
                if alias:
                    candidates.extend(
                        candidate
                        for candidate, candidate_mapping in mappings.items()
                        if candidate != mapped_technology
                        and candidate_mapping.get(alias_key, {}).get(self.model) == alias
                    )
                for candidate in candidates:
                    value = _select_iam_technology_value(
                        data, candidate, iam_region, self.year
                    )
                    if value is not None:
                        return value
                return None

            for dataset in datasets:
                if (
                    dataset.get("unit") != "kilowatt hour"
                    or "electricity" not in str(dataset.get("reference product", "")).lower()
                ):
                    continue

                infrastructure_exchanges = [
                    exchange
                    for exchange in dataset.get("exchanges", [])
                    if exchange.get("type") == "technosphere"
                    and exchange.get("unit") == "unit"
                    and any(
                        term in str(exchange.get("name", "")).lower()
                        or term in str(exchange.get("product", "")).lower()
                        for term in PLANT_INFRASTRUCTURE_TERMS
                    )
                ]
                if not infrastructure_exchanges:
                    dataset.setdefault("log parameters", {}).update(
                        {
                            "electricity infrastructure exchange audit": "no matching unit-based infrastructure exchange",
                            "electricity infrastructure exchanges": [],
                        }
                    )
                    logger.warning(
                        "No unit-based infrastructure exchange found in mapped "
                        "electricity production dataset %s (%s), technology %s.",
                        dataset.get("name"),
                        dataset.get("location"),
                        technology,
                    )
                    continue

                is_pv_adapter = dataset["name"] in PV_COUNTRY_ADAPTER_NAMES

                infrastructure_records = []
                unresolved = []
                for exchange in infrastructure_exchanges:
                    provider_name = " ".join(
                        str(exchange.get(key, "")) for key in ("name", "product")
                    ).strip()
                    reference_capacity_kw, capacity_basis = (
                        _reference_capacity_from_infrastructure_exchange(
                            exchange, self.database
                        )
                    )
                    infrastructure_records.append(
                        {
                            "provider": provider_name,
                            "provider_activity": exchange.get("input"),
                            "provider_location": exchange.get("location"),
                            "provider_unit": exchange.get("unit"),
                            "provider_capacity_kW": reference_capacity_kw,
                            "reference_capacity_kW": reference_capacity_kw,
                            "capacity_basis": capacity_basis,
                            "old_amount": float(exchange.get("amount", 0)),
                        }
                    )
                    if reference_capacity_kw is None:
                        unresolved.append(provider_name)

                if is_pv_adapter and unresolved:
                    dataset.setdefault("log parameters", {}).update(
                        {
                            "electricity infrastructure exchange audit": (
                                "skipped: one or more national PV installation "
                                "capacities could not be resolved"
                            ),
                            "electricity infrastructure exchanges": infrastructure_records,
                        }
                    )
                    continue

                if not capacity_variable or not lifetime_variable:
                    dataset.setdefault("log parameters", {}).update(
                        {
                            "electricity infrastructure exchange audit": "infrastructure found; REMIND capacity or lifetime mapping unavailable",
                            "electricity infrastructure exchanges": infrastructure_records,
                        }
                    )
                    logger.warning(
                        "Infrastructure exchange found but no REMIND capacity or "
                        "lifetime mapping exists for %s (%s), technology %s.",
                        dataset.get("name"),
                        dataset.get("location"),
                        technology,
                    )
                    continue

                dataset.setdefault("log parameters", {}).update(
                    {
                        "electricity infrastructure exchange audit": "infrastructure found; awaiting IAM scaling",
                        "electricity infrastructure exchanges": infrastructure_records,
                    }
                )
                dataset_location = dataset["location"]
                iam_region = (
                    dataset_location
                    if dataset_location in getattr(self.iam_data, "regions", ())
                    else getattr(self, "ecoinvent_to_iam_loc", {}).get(
                        dataset_location
                    )
                )
                if iam_region is None:
                    iam_region = self.geo.ecoinvent_to_iam_location(dataset_location)
                generation = select_mapped_value(generation_data, "iam_aliases")
                capacity = select_mapped_value(capacity_data, "capacity_aliases")
                capacity_subtract_technologies = mapping.get(
                    "capacity_subtract_technologies", {}
                ).get(self.model, [])
                if capacity is not None and capacity_subtract_technologies:
                    capacity_value, capacity_unit = capacity
                    for subtract_technology in capacity_subtract_technologies:
                        subtract_capacity = select_mapped_value(
                            capacity_data,
                            "capacity_aliases",
                            mapped_technology=subtract_technology,
                        )
                        if (
                            subtract_capacity is None
                            or subtract_capacity[1] != capacity_unit
                        ):
                            capacity = None
                            break
                        capacity_value -= subtract_capacity[0]
                    else:
                        capacity = (capacity_value, capacity_unit)
                        if not np.isfinite(capacity_value) or capacity_value <= 0:
                            capacity = None
                lifetime = select_mapped_value(lifetime_data, "lifetime_aliases")
                if generation is None or capacity is None or lifetime is None:
                    logger.warning(
                        "Skipping power-plant infrastructure update for %s (%s): "
                        "REMIND generation, capacity or lifetime is unavailable.",
                        dataset.get("name"),
                        dataset.get("location"),
                    )
                    continue

                generation_value, generation_unit = generation
                capacity_value, capacity_unit = capacity
                lifetime_value, lifetime_unit = lifetime
                generation_kwh = _iam_generation_kwh(
                    generation_value, generation_unit
                )
                capacity_kw = _iam_capacity_kw(capacity_value, capacity_unit)
                lifetime_years = _iam_lifetime_years(
                    lifetime_value, lifetime_unit
                )
                if (
                    generation_kwh is None
                    or capacity_kw is None
                    or lifetime_years is None
                    or not all(
                        np.isfinite(value)
                        for value in (
                            generation_kwh,
                            capacity_kw,
                            lifetime_years,
                        )
                    )
                    or generation_kwh <= 0
                    or capacity_kw <= 0
                    or lifetime_years <= 0
                ):
                    logger.warning(
                        "Skipping power-plant infrastructure update for %s (%s): "
                        "invalid generation, capacity or lifetime values.",
                        dataset.get("name"),
                        dataset.get("location"),
                    )
                    continue

                raw_load_factor = generation_kwh / (capacity_kw * 8760)
                load_factor = float(np.clip(raw_load_factor, 0.0, 1.0))
                if not np.isfinite(raw_load_factor) or load_factor <= 0:
                    logger.warning(
                        "Skipping power-plant infrastructure update for %s (%s): "
                        "calculated load factor %.6g is nonpositive or nonfinite.",
                        dataset.get("name"),
                        dataset.get("location"),
                        raw_load_factor,
                    )
                    continue
                if raw_load_factor > 1.0:
                    logger.warning(
                        "Capping calculated load factor %.6g at 100%% for %s (%s).",
                        raw_load_factor,
                        dataset.get("name"),
                        dataset.get("location"),
                    )

                reference_outputs = [
                    exchange
                    for exchange in ws.production(dataset)
                    if exchange.get("product", dataset.get("reference product"))
                    == dataset.get("reference product")
                    and exchange.get("unit") == dataset.get("unit")
                ]
                output_amount = sum(
                    float(exchange.get("amount", 0))
                    for exchange in reference_outputs
                )
                if output_amount <= 0:
                    logger.warning(
                        "Skipping power-plant infrastructure update for %s (%s): "
                        "reference electricity output is unavailable.",
                        dataset.get("name"),
                        dataset.get("location"),
                    )
                    continue

                pv_shares = None
                if is_pv_adapter:
                    pv_shares = country_adapter_shares(
                        dataset, infrastructure_exchanges, output_amount
                    )
                    if pv_shares is None:
                        dataset["log parameters"]["electricity infrastructure exchange audit"] = (
                            "skipped: PV installation shares could not be recovered "
                            "from the country inventory"
                        )
                        continue

                chp_primary = None
                if technology == "Biomass CHP":
                    chp_primary_candidates = [
                        record
                        for record in infrastructure_records
                        if any(
                            term in record["provider"].lower()
                            for term in ("co-generation unit", "cogeneration unit")
                        )
                        and any(
                            marker in record["provider"].lower()
                            for marker in ("electrical", "mwe", "kwel", "kwe")
                        )
                        and record["provider_capacity_kW"] is not None
                    ]
                    if len(chp_primary_candidates) != 1:
                        unresolved.extend(
                            record["provider"] for record in infrastructure_records
                        )
                        dataset.setdefault("log parameters", {}).update(
                            {
                                "electricity infrastructure exchange audit": "Biomass CHP found, but no unique electrical co-generation unit defines plant capacity",
                                "electricity infrastructure exchanges": infrastructure_records,
                            }
                        )
                        logger.warning(
                            "Cannot identify one electrical co-generation reference "
                            "capacity for Biomass CHP dataset %s (%s).",
                            dataset.get("name"),
                            dataset.get("location"),
                        )
                        continue

                    chp_primary = chp_primary_candidates[0]
                    chp_reference_capacity_kw = chp_primary["provider_capacity_kW"]
                    chp_reference_amount = chp_primary["old_amount"]
                    if chp_reference_amount <= 0:
                        logger.warning(
                            "Cannot scale Biomass CHP infrastructure for %s (%s): "
                            "the electrical co-generation exchange amount is not positive.",
                            dataset.get("name"),
                            dataset.get("location"),
                        )
                        continue
                    for record in infrastructure_records:
                        record["reference_capacity_kW"] = chp_reference_capacity_kw
                        record["capacity_basis"] = (
                            "shared electrical plant capacity from ORC co-generation unit"
                        )
                    unresolved.clear()

                coproduct_hours = None
                if (
                    chp_primary is not None
                    and coproduct
                    and self.version == heat_settings["version"]
                    and act_fltr([dataset], **coproduct["electricity_activity"])
                ):
                    coproduct_hours = coproduct["reference_hours"]

                updated = []
                for exchange_index, (exchange, infrastructure_record) in enumerate(
                    zip(infrastructure_exchanges, infrastructure_records)
                ):
                    reference_capacity_kw = infrastructure_record[
                        "reference_capacity_kW"
                    ]
                    if reference_capacity_kw is None:
                        continue

                    old_amount = float(exchange.get("amount", 0))
                    new_amount = output_amount / (
                        reference_capacity_kw * load_factor * 8760 * lifetime_years
                    )
                    if pv_shares is not None:
                        # Allocate each installation its share of the mix's kWh.
                        pv_share = pv_shares[exchange_index]
                        new_amount *= pv_share
                        infrastructure_record["PV electricity share"] = pv_share
                    elif coproduct_hours is not None:
                        # The original amount carries the electricity share of
                        # the shared plant. Keep it when changing service hours.
                        new_amount = old_amount * coproduct_hours / (
                            8760 * load_factor * lifetime_years
                        )
                        infrastructure_record["reference lifetime operating hours"] = (
                            coproduct_hours
                        )
                    elif chp_primary is not None:
                        # Preserve each CHP component's ratio to the ORC unit.
                        new_amount *= old_amount / chp_primary["old_amount"]
                    if pv_shares is not None and old_amount > 0:
                        rescale_exchange(
                            exchange, new_amount / old_amount, remove_uncertainty=False
                        )
                    else:
                        exchange["amount"] = new_amount
                    infrastructure_record["old_amount"] = old_amount
                    infrastructure_record["new_amount"] = new_amount
                    updated.append(infrastructure_record)

                if pv_shares is not None and all(
                    pv_identity(e) in pv_module_areas for e in infrastructure_exchanges
                ):
                    old_area = sum(
                        record["old_amount"] * pv_module_areas[pv_identity(exchange)]
                        for exchange, record in zip(infrastructure_exchanges, updated)
                    )
                    new_area = sum(
                        exchange["amount"] * pv_module_areas[pv_identity(exchange)]
                        for exchange in infrastructure_exchanges
                    )
                    if old_area > 0 and new_area > 0:
                        self._scale_pv_cleaning_water(dataset, new_area / old_area)

                if unresolved:
                    logger.warning(
                        "Leaving infrastructure exchanges without one identifiable "
                        "plant capacity unchanged for %s (%s): %s",
                        dataset.get("name"),
                        dataset.get("location"),
                        "; ".join(sorted(set(unresolved))),
                    )
                dataset.setdefault("log parameters", {}).update(
                    {
                        "calculated electricity load factor": float(load_factor),
                        "calculated electricity load factor unit": "fraction",
                        "REMIND electricity plant lifetime": float(lifetime_years),
                        "REMIND electricity plant lifetime unit": "years",
                        "REMIND electricity capacity variable": capacity_variable,
                        "REMIND electricity capacity subtracted technologies": capacity_subtract_technologies,
                        "REMIND electricity generation variable": mapping[
                            "iam_aliases"
                        ][self.model],
                        "REMIND electricity lifetime variable": lifetime_variable,
                        "electricity infrastructure exchanges": infrastructure_records,
                        "electricity infrastructure exchange audit": (
                            "updated national PV installation exchanges while preserving supplier shares"
                            if pv_shares is not None
                            else "updated CHP components using shared ORC electrical capacity"
                            if technology == "Biomass CHP"
                            else "updated all capacity-identified exchanges"
                            if not unresolved
                            else "some exchanges need capacity review"
                        ),
                    }
                )
                if updated:
                    self.write_log(dataset=dataset, status="updated")

    def update_electricity_efficiency(self) -> None:
        """
        This method modifies each ecoinvent coal, gas,
        oil and biomass dataset using data from the IAM scenario.
        Return a wurst database with modified datasets.

        :return: a wurst database, with rescaled electricity-producing datasets.
        :rtype: list
        """

        eff_labels = self.iam_data.electricity_technology_efficiencies.variables.values
        all_techs = self.iam_data.electricity_mix.variables.values

        technologies_map = self.get_iam_mapping(
            activity_map=self.powerplant_map,
            fuels_map=self.powerplant_fuels_map,
            technologies=list(set(eff_labels).intersection(all_techs)),
        )
        efficiency_change_cache = {}

        def get_efficiency_change(technology, iam_location):
            key = technology, iam_location
            if key not in efficiency_change_cache:
                efficiency_change_cache[key] = self.find_iam_efficiency_change(
                    data=self.iam_data.electricity_technology_efficiencies,
                    variable=technology,
                    location=iam_location,
                )
            return efficiency_change_cache[key]

        for technology in technologies_map:
            dict_technology = technologies_map[technology]
            fuel_filter_index = prepare_fuel_filters(dict_technology["fuel filters"])

            for dataset in self.powerplant_map[technology]:
                if not self.is_in_index(dataset):
                    continue

                # Find current efficiency
                ei_eff = find_fuel_efficiency(
                    dataset=dataset,
                    fuel_filters=fuel_filter_index,
                    energy_out=3.6,
                    fuel_specs=self.fuels_specs,
                    fuel_map_reverse=self.fuel_map_reverse,
                )
                new_efficiency = 0
                iam_location = self.geo.ecoinvent_to_iam_location(dataset["location"])

                if not self.use_absolute_efficiency:
                    if (
                        iam_location
                        in self.iam_data.electricity_technology_efficiencies.coords[
                            "region"
                        ].values
                    ):
                        # Find relative efficiency change indicated by the IAM
                        scaling_factor = 1 / get_efficiency_change(
                            technology, iam_location
                        )

                        new_efficiency = float(
                            np.clip(
                                ei_eff * 1 / scaling_factor,
                                self.powerplant_min_efficiency.get(technology, 0),
                                self.powerplant_max_efficiency.get(technology, 1.5),
                            )
                        )

                        scaling_factor = ei_eff / new_efficiency
                    else:
                        scaling_factor = 1
                else:
                    new_efficiency = get_efficiency_change(technology, iam_location)

                    # if ei_eff is different from 1 and if the new efficiency
                    # is not NaN or zero, we can rescale the exchanges
                    if (
                        ei_eff != 1
                        and new_efficiency != 0
                        and not np.isnan(new_efficiency)
                    ):
                        scaling_factor = ei_eff / new_efficiency
                    else:
                        scaling_factor = 1

                # ensure that the dataset has not already been adjusted
                if (
                    "new efficiency" not in dataset.get("log parameters", {})
                    and scaling_factor != 1
                ):

                    dataset.setdefault("log parameters", {}).update(
                        {
                            "old efficiency": ei_eff,
                            "new efficiency": new_efficiency,
                        }
                    )

                    self.update_ecoinvent_efficiency_parameter(
                        dataset, ei_eff, new_efficiency
                    )

                    # Rescale all the technosphere exchanges
                    rescale_exchanges(dataset, scaling_factor)

                    self.write_log(dataset=dataset, status="updated")

    def adjust_coal_power_plant_emissions(self) -> None:
        """
        Based on:
        Fetch data on coal power plants from external sources.
        Source:
        Oberschelp, C., Pfister, S., Raptis, C.E. et al.
        Global emission hotspots of coal power generation.
        Nat Sustain 2, 113–121 (2019).
        https://doi.org/10.1038/s41893-019-0221-6

        We adjust efficiency and emissions of coal power plants,
        including coal-fired CHPs.
        """

        coal_techs = ["Coal PC", "Coal CHP", "Coal SC", "Coal USC"]

        substances = [
            # ("CO2", "Carbon dioxide, fossil"),
            ("SO2", "Sulfur dioxide"),
            ("CH4", "Methane, fossil"),
            ("NOx", "Nitrogen oxides"),
            ("PM <2.5", "Particulate Matter, < 2.5 um"),
            ("PM 10 - 2.5", "Particulate Matter, > 2.5 um and < 10um"),
            ("PM > 10", "Particulate Matter, > 10 um"),
        ]
        coal_power_plant_data = _CoalPowerPlantData(self.iam_data.coal_power_plants)

        for tech in coal_techs:
            if tech in self.powerplant_map:
                datasets = self.powerplant_map[tech]
                fuel_filter_index = prepare_fuel_filters(
                    self.powerplant_fuels_map[tech]
                )
                for dataset in datasets:
                    loc = dataset["location"][:2]
                    if coal_power_plant_data.contains_country(loc):
                        fuel = (
                            "Anthracite coal"
                            if "hard coal" in dataset["name"]
                            else "Lignite coal"
                        )
                        is_chp = "co-generation" in dataset["name"]

                        # Find current efficiency
                        ei_eff = find_fuel_efficiency(
                            dataset=dataset,
                            fuel_filters=fuel_filter_index,
                            energy_out=3.6,
                            fuel_specs=self.fuels_specs,
                            fuel_map_reverse=self.fuel_map_reverse,
                        )

                        new_eff = coal_power_plant_data.value(
                            country=loc,
                            fuel=fuel,
                            chp=is_chp,
                            variable="efficiency",
                        )

                        if not np.isnan(new_eff):
                            # Rescale all the exchanges except for a few biosphere exchanges
                            scaling_factor = ei_eff / new_eff

                            # limit scaling factor to 1.5
                            scaling_factor = min(scaling_factor, 1.5)
                            # set a floor value of 0.5
                            scaling_factor = max(scaling_factor, 0.5)

                            rescale_exchanges(
                                dataset,
                                scaling_factor,
                                # biosphere_filters=[
                                #    ws.doesnt_contain_any(
                                #        "name", [x[1] for x in substances]
                                #    )
                                # ],
                            )

                            dataset.setdefault("log parameters", {}).update(
                                {
                                    "ecoinvent original efficiency": ei_eff,
                                    "Oberschelp et al. efficiency": new_eff,
                                    "efficiency change": ei_eff / new_eff,
                                }
                            )

                            if "comment" in dataset:
                                dataset["comment"] += (
                                    f" Efficiency updated from {ei_eff:.2f} to "
                                    f"{new_eff:.2f} "
                                    f"based on Oberschelp et al. (2019)."
                                )
                            else:
                                dataset["comment"] = (
                                    f"Efficiency updated from {ei_eff:.2f} to "
                                    f"{new_eff:.2f} "
                                    f"based on Oberschelp et al. (2019)."
                                )

                            self.update_ecoinvent_efficiency_parameter(
                                dataset, ei_eff, new_eff
                            )

                        for substance in substances:
                            species, flow = substance

                            emission_factor = coal_power_plant_data.emission_factor(
                                country=loc,
                                fuel=fuel,
                                chp=is_chp,
                                species=species,
                            )

                            if not np.isnan(emission_factor):
                                for exc in ws.biosphere(dataset):
                                    if (
                                        exc["name"] == flow
                                        and exc.get(
                                            "categories",
                                            [
                                                None,
                                            ],
                                        )[0]
                                        == "air"
                                    ):
                                        scaling_factor = emission_factor / exc["amount"]
                                        # limit scaling factor to 5
                                        scaling_factor = min(scaling_factor, 5)
                                        exc["amount"] *= scaling_factor

                                        dataset.setdefault("log parameters", {}).update(
                                            {
                                                f"{species} scaling factor": scaling_factor,
                                            }
                                        )

                                        if "comment" in dataset:
                                            dataset["comment"] += (
                                                f" {species} emissions updated from "
                                                f"{exc['amount']:.2e} to "
                                                f"{exc['amount'] * scaling_factor:.2e} "
                                                f"based on Oberschelp et al. (2019)."
                                            )
                                        else:
                                            dataset["comment"] = (
                                                f" {species} emissions updated from "
                                                f"{exc['amount']:.2e} to "
                                                f"{exc['amount'] * scaling_factor:.2e} "
                                                f"based on Oberschelp et al. (2019)."
                                            )

                        self.write_log(dataset=dataset, status="updated")

    def create_missing_power_plant_datasets(self) -> None:
        """
        Create missing power plant datasets represented in the IAM scenario.

        Keep technologies available across the full time series, including those
        with zero production in the current year but production in future years.
        """

        technologies = set(self.iam_data.electricity_mix.coords["variables"].values)
        for tech, variable in load_electricity_variables().items():
            if tech not in technologies:
                continue
            if not variable.get("exists in database", True):
                try:
                    original = list(
                        ws.get_many(
                            self.database,
                            ws.equals("name", variable["proxy"]["name"]),
                            ws.equals(
                                "reference product",
                                variable["proxy"]["reference product"],
                            ),
                        )
                    )[0]
                except IndexError:
                    continue

                # make a copy
                new_dataset = copy.deepcopy(original)
                new_dataset["name"] = variable["proxy"]["new name"]
                new_dataset["code"] = str(uuid.uuid4().hex)
                for e in ws.production(new_dataset):
                    e["name"] = variable["proxy"]["new name"]
                    if "input" in e:
                        del e["input"]

                # if `parameters` in dataset, delete them
                if "parameters" in new_dataset:
                    del new_dataset["parameters"]

                new_dataset["comment"] = (
                    "This dataset is a proxy dataset for a power plant. "
                    "It is used to create missing power plant datasets."
                )

                # update efficiency
                if "new efficiency" in variable["proxy"]:
                    new_eff = variable["proxy"]["new efficiency"]
                    ei_eff = find_fuel_efficiency(
                        dataset=new_dataset,
                        fuel_filters=self.powerplant_fuels_map[tech],
                        energy_out=3.6,
                        fuel_specs=self.fuels_specs,
                        fuel_map_reverse=self.fuel_map_reverse,
                    )
                    rescale_exchanges(new_dataset, ei_eff / new_eff)

                self.database.append(new_dataset)

                new_datasets = self.fetch_proxies(
                    datasets=[new_dataset],
                )

                for ds in new_datasets.values():
                    ds["name"] = variable["proxy"]["new name"]
                    ds["code"] = str(uuid.uuid4().hex)
                    for e in ws.production(ds):
                        e["name"] = variable["proxy"]["new name"]
                        if "input" in e:
                            del e["input"]

                    ds["comment"] = (
                        "This dataset is a proxy dataset for a power plant. "
                        "It is used to create missing power plant datasets."
                    )

                    self.add_to_index(ds)
                self.database.extend(new_datasets.values())

        mapping = InventorySet(self.database, model=self.model)
        self.powerplant_map = mapping.generate_powerplant_map()
        self.complete_consequential_powerplant_map()

        # reverse dictionary of self.powerplant_map
        self.powerplant_map_rev = {}
        for k, v in self.powerplant_map.items():
            for pp in list(v):
                self.powerplant_map_rev[pp["name"]] = k

    def adjust_aluminium_electricity_markets(self) -> None:
        """
        Aluminium production is a major electricity consumer.
        In Ecoinvent, aluminium producers have their own electricity markets.
        In the IAM, aluminium production is part of the electricity market.
        We need to adjust the electricity markets of aluminium producers by linking
        them to the regional electricity markets. However, some aluminium electricity
        markets are already deeply decarbonized because some smelters are powered by
        hydroelectricity.
        Hence, we choose to link aluminium producers to the regional electricity markets
        but only those that are not already decarbonized, meaning from those regions:

        * RoW
        * IAI Area, Africa
        * CN
        * IAI Area, South America
        * UN-OCEANIA
        * IAI Area, Asia, without China and GCC
        * IAI Area, Gulf Cooperation Council

        while we leave untouched the following regions:

        * IAI Area, Russia & RER w/o EU27 & EFTA
        * CA
        * IAI Area, EU27 & EFTA

        """

        LIST_AL_REGIONS = [
            "RoW",
            "IAI Area, Africa",
            "CN",
            "IAI Area, South America",
            "UN-OCEANIA",
            "IAI Area, Asia, without China and GCC",
            "IAI Area, Gulf Cooperation Council",
        ]

        for dataset in ws.get_many(
            self.database,
            *[
                ws.contains(
                    "name", "market for electricity, high voltage, aluminium industry"
                ),
                ws.equals("unit", "kilowatt hour"),
            ],
        ):

            if dataset["location"] in LIST_AL_REGIONS:
                # empty exchanges
                dataset["exchanges"] = [
                    e for e in dataset["exchanges"] if e["type"] == "production"
                ]

                # add the new electricity market
                dataset["exchanges"].append(
                    {
                        "name": f"market group for electricity, high voltage",
                        "product": f"electricity, high voltage",
                        "amount": 1,
                        "uncertainty type": 0,
                        "location": self.geo.ecoinvent_to_iam_location(
                            dataset["location"]
                        ),
                        "type": "technosphere",
                        "unit": "kilowatt hour",
                    }
                )

                self.write_log(dataset=dataset, status="updated")

    def update_electricity_markets(self) -> None:
        """
        Delete electricity markets. Create high, medium and low voltage market groups for electricity.
        Link electricity-consuming datasets to newly created market groups for electricity.
        Return a wurst database with modified datasets.

        :return: a wurst database with new market groups for electricity
        :rtype: list
        """

        list_to_empty = [
            "market group for electricity",
            "market for electricity",
            "electricity, high voltage, import",
            "electricity, high voltage, production mix",
        ]

        # we want to preserve some electricity-related datasets
        list_to_preserve = [
            "cobalt industry",
            "aluminium industry",
            "coal mining",
            "label-certified",
            "renewable energy products",
            "for reuse in municipal waste incineration",
            "Swiss Federal Railways",
            "to generic market for electricity",
        ]

        # We first need to empty 'market for electricity'
        # and 'market group for electricity' datasets

        for dataset in ws.get_many(
            self.database,
            ws.either(*[ws.contains("name", n) for n in list_to_empty]),
            ws.equals("unit", "kilowatt hour"),
            ws.doesnt_contain_any("name", list_to_preserve),
        ):
            # Installed battery kWh are not delivered electricity. Select by
            # product so renamed capacity markets keep their manufacturing BOM.
            if dataset["reference product"].startswith("electricity storage capacity"):
                continue
            # add tag
            dataset["has_downstream_consumer"] = False
            dataset["exchanges"] = [
                e for e in dataset["exchanges"] if e["type"] == "production"
            ]

            if "high voltage" in dataset["name"]:
                voltage = "high voltage"
            elif "medium voltage" in dataset["name"]:
                voltage = "medium voltage"
            else:
                voltage = "low voltage"

            dataset["exchanges"].append(
                {
                    "name": f"market group for electricity, {voltage}",
                    "product": f"electricity, {voltage}",
                    "amount": 1,
                    "uncertainty type": 0,
                    "location": self.ecoinvent_to_iam_loc[dataset["location"]],
                    "type": "technosphere",
                    "unit": "kilowatt hour",
                }
            )

            self.write_log(dataset=dataset, status="updated")

            # list `market group for electricity` as "emptied"
            self.remove_from_index(dataset)

            # add new regional datasets to cache
            self.add_new_entry_to_cache(
                location=dataset["location"],
                exchange=dataset,
                allocated=[
                    {
                        "name": f"market group for electricity, {voltage}",
                        "reference product": f"electricity, {voltage}",
                        "unit": "kilowatt hour",
                        "location": self.ecoinvent_to_iam_loc[dataset["location"]],
                    },
                ],
                shares=[
                    1.0,
                ],
            )

        # We then need to create high voltage IAM electricity markets
        self.create_new_markets_high_voltage()
        self.create_new_markets_medium_voltage()
        self.create_new_markets_low_voltage()

    def write_log(self, dataset, status="created"):
        """Record a structured electricity provenance event."""

        record_change_event(self, dataset, status, sector="electricity")
