"""
electricity.py contains the class `Electricity`, which inherits from `BaseTransformation`.
This class transforms the electricity markets and power plants of the wurst database,
based on projections from the IAM scenario.
It eventually re-links all the electricity-consuming activities of the wurst database to
the newly created electricity markets.

"""

import copy
import re
import warnings
from collections import defaultdict
from functools import lru_cache

import yaml

from ..export.export import biosphere_flows_dictionary
from ..core.filesystem_constants import VARIABLES_DIR
from ..iam.electricity_mix import (
    compute_time_weighted_mix,
    electricity_market_name,
    electricity_market_periods,
    is_residential_solar,
)
from ..core.logger import create_logger
from ..core.runtime_cache import load_yaml_cached
from ..reporting.provenance import record_change_event
from ..inventory.inventory_store import (
    get_scenario_inventory,
    replace_scenario_inventory,
)
from ..core.transformation import (
    BaseTransformation,
    Dict,
    IAMDataCollection,
    InventorySet,
    List,
    Tuple,
    UnverifiableFuelEfficiency,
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
from .photovoltaic import identity as pv_identity, module_area, module_exchange
from ..validation.validation_framework import record_validation_phase

# Broad plausibility limits, independent of the narrower IAM technology bounds.
# The upper limit also accommodates allocated electricity from CHP inventories.
GENERATOR_EFFICIENCY_BOUNDS = (0.01, 1.5)

POWERPLANT_TECHS = VARIABLES_DIR / "electricity.yaml"

logger = create_logger("electricity")


_DOCUMENTED_GENERATION = re.compile(
    r"\bProduction volume:\s*([0-9]+(?:\.[0-9]+)?)\s*(kWh|MWh|GWh|TWh)\s+in\s+(\d{4})\b",
    re.IGNORECASE,
)


def _electricity_portfolio_inputs(dataset, portfolio_names=()):
    """Identify inventories supplying electricity entirely from other grids or plants."""
    inputs = [
        exc
        for exc in dataset.get("exchanges", ())
        if exc.get("type") == "technosphere" and exc.get("amount", 0) != 0
    ]
    return (
        inputs
        if dataset.get("unit") == "kilowatt hour"
        and inputs
        and all(
            exc["amount"] > 0
            and exc.get("unit") == "kilowatt hour"
            and (
                exc.get("name") == dataset["name"] or exc.get("name") in portfolio_names
            )
            for exc in inputs
        )
        else []
    )


def _documented_generation(supplier):
    production = list(ws.production(supplier))
    if len(production) != 1 or production[0].get("unit") != "kilowatt hour":
        return None
    for source in (production[0], supplier):
        volume = source.get("production volume")
        if (
            isinstance(volume, (int, float, np.number))
            and np.isfinite(volume)
            and volume > 0
        ):
            return float(volume), "inventory"
    matches = _DOCUMENTED_GENERATION.findall(supplier.get("comment") or "")
    if len(matches) == 1:
        value, unit, year = matches[0]
        factor = {"kwh": 1, "mwh": 1e3, "gwh": 1e6, "twh": 1e9}[unit.lower()]
        value = float(value) * factor
        if np.isfinite(value) and value > 0:
            return value, year
    return None


def _has_combustion_fuel(dataset, fuel_filters, portfolio_names):
    """Separate fuelled plants from portfolios without hiding missing aliases."""
    inputs = [
        e
        for e in dataset["exchanges"]
        if e.get("type") == "technosphere" and e.get("amount", 0) != 0
    ]
    if any(e["amount"] > 0 and fuel_filters.matches(e["name"]) for e in inputs):
        return True
    if inputs and all(
        e.get("unit") == "kilowatt hour" and e["name"] in portfolio_names
        for e in inputs
    ):
        return False
    raise ValueError(
        f"Missing declared combustion fuel for {dataset['name']!r} "
        f"in {dataset['location']!r}; check the source-family fuel aliases."
    )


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
    use_absolute_efficiency=False,
    family="ecoinvent",
    biosphere_version=None,
):

    if scenario["iam data"].electricity_mix is None:
        print("No electricity scenario data available -- skipping")
        return scenario

    electricity = Electricity(
        database=get_scenario_inventory(scenario),
        iam_data=scenario["iam data"],
        model=scenario["model"],
        pathway=scenario["pathway"],
        year=scenario["year"],
        version=version,
        system_model=system_model,
        use_absolute_efficiency=use_absolute_efficiency,
        cache=scenario.get("cache"),
        index=scenario.get("index"),
        family=family,
        biosphere_version=biosphere_version,
    )

    electricity.create_missing_power_plant_datasets()
    electricity.adjust_coal_power_plant_emissions()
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

    record_validation_phase(
        scenario, validate.run_electricity_checks(check_supplier_vectors=False)
    )

    return scenario


def create_fuel_map(
    database, version, model, family="ecoinvent"
) -> tuple[InventorySet, dict, dict]:
    """
    Create a mapping between ecoinvent fuel names and IAM fuel names.
    :param database: ecoinvent database
    :type database: list
    :return: mapping between ecoinvent fuel names and IAM fuel names
    :rtype: dict
    """

    mapping = InventorySet(
        database=database, version=version, model=model, family=family
    )
    fuel_map = mapping.generate_fuel_map()
    # reverse the fuel map to get a mapping from ecoinvent to premise
    fuel_map_reverse: Dict = {}

    for key, value in fuel_map.items():
        for v in list(value):
            fuel_map_reverse[v["reference product"]] = key
    # Fuel-efficiency calculations match the exchange supplier's activity name.
    for key, activities in fuel_map.items():
        for activity in activities:
            if activity.get("clic provenance", {}).get("role") == "generated helper":
                fuel_map_reverse.setdefault(activity["name"], key)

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
    :vartype iam_data: xarray.DataArray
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
        family: str = "ecoinvent",
        biosphere_version: str = None,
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
            family=family,
            biosphere_version=biosphere_version,
        )
        self.mapping, self.fuel_map, self.fuel_map_reverse = create_fuel_map(
            self.database, self.version, self.model, family=self.family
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
        self.market_mapping = load_yaml_cached(
            VARIABLES_DIR / "electricity_markets.yaml"
        ).get(self.family, {})
        losses = get_losses_per_country(self.database)
        if self.market_mapping.get("grid_losses_file"):
            from ..core.filesystem_constants import DATA_DIR

            definition = load_yaml_cached(
                DATA_DIR / self.market_mapping["grid_losses_file"]
            )
            losses.update(definition["country_losses"])
            self.grid_loss_basis = {
                key: definition[key]
                for key in ("source", "basis", "weight_basis", "limitations")
            }
            warnings.warn(
                " ".join(definition["limitations"]), UserWarning, stacklevel=2
            )
        self.network_loss = {
            loc: get_production_weighted_losses(
                losses, self.geo.iam_to_ecoinvent_location(loc)
            )
            for loc in self.regions
        }
        self.system_model = system_model
        self.biosphere_dict = biosphere_flows_dictionary(self.biosphere_version)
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

    def generation_supplier_shares(self, suppliers, technology_suppliers, region):
        """Allocate one IAM technology across available suppliers."""
        if getattr(self, "family", "ecoinvent") != "uvek":
            return (
                self.prune_and_normalize_suppliers(
                    [
                        (
                            supplier,
                            self.get_production_weighted_share(supplier, suppliers),
                        )
                        for supplier in suppliers
                    ]
                ),
                False,
            )
        if len(suppliers) <= 1:
            return [(supplier, 1.0) for supplier in suppliers], False

        def identity(activity):
            return (
                activity["name"],
                activity.get("reference product", activity.get("product")),
                activity["location"],
                activity["unit"],
            )

        names = {supplier["name"] for supplier in technology_suppliers}
        portfolios = {}
        plants = []
        for supplier in suppliers:
            branches = _electricity_portfolio_inputs(supplier, names)
            if branches:
                portfolios[identity(supplier)] = {
                    identity(branch) for branch in branches
                }
            else:
                plants.append(supplier)

        if portfolios:
            plants_by_key = {identity(plant) for plant in plants}
            # Only select a combined portfolio if it demonstrably covers the
            # same candidate inventory. Never count its members a second time.
            for supplier in suppliers:
                if portfolios.get(identity(supplier)) == plants_by_key:
                    return [(supplier, 1.0)], False
            if plants:
                suppliers = plants
            elif len(portfolios) > 1:
                # Multiple portfolios have no independent generation evidence
                # when they contain overlapping plants.
                overlapping = sum(map(len, portfolios.values())) > len(
                    set().union(*portfolios.values())
                )
                if overlapping:
                    verified_region = set(self.geo.iam_to_ecoinvent_location(region))
                    regional = [
                        supplier
                        for supplier in suppliers
                        if all(
                            key[2] in verified_region
                            for key in portfolios[identity(supplier)]
                        )
                    ]
                    if len(regional) == 1:
                        return [(regional[0], 1.0)], False

                    # Expand the portfolios to distinct physical suppliers
                    # when all their members can be identified within the role.
                    leaves = set().union(*portfolios.values()) - portfolios.keys()
                    members = [
                        supplier
                        for supplier in technology_suppliers
                        if identity(supplier) in leaves
                    ]
                    if (
                        leaves
                        and {identity(supplier) for supplier in members} == leaves
                    ):
                        suppliers = members
                    else:
                        raise ValueError(
                            f"Cannot separate overlapping electricity portfolios in {region}."
                        )

        volumes = [_documented_generation(supplier) for supplier in suppliers]
        if all(volumes) and len({volume[1] for volume in volumes}) == 1:
            total = sum(volume[0] for volume in volumes)
            return [
                (supplier, volume[0] / total)
                for supplier, volume in zip(suppliers, volumes)
            ], False
        return [(supplier, 1.0 / len(suppliers)) for supplier in suppliers], len(
            suppliers
        ) > 1

    def _document_unweighted_generation(self, market, technologies):
        if technologies:
            listed = ", ".join(sorted(map(str, technologies)))
            explanation = (
                "Unweighted supplier allocation within these IAM technologies "
                f"because comparable generation volumes were unavailable: {listed}."
            )
            market["comment"] = f"{market.get('comment', '')} {explanation}".strip()
            record_change_event(
                self,
                market,
                reason_code="electricity.unweighted_supplier_split",
                explanation=explanation,
                computed_target_values={
                    "unweighted technologies": list(map(str, technologies))
                },
            )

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
        unweighted_by_region = defaultdict(set)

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
                *([["GLO"]] if getattr(self, "family", "ecoinvent") == "uvek" else []),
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
                    tech_suppliers[technology], unweighted = (
                        self.generation_supplier_shares(suppliers, datasets, region)
                    )
                    if unweighted:
                        unweighted_by_region[region].add(technology)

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

            self._document_unweighted_generation(
                new_dataset,
                unweighted_by_region[region].intersection(
                    technology
                    for technology in technologies
                    if electricity_mix[technology] > 0
                ),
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
        unweighted_by_region = defaultdict(set)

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
                    *(
                        [["GLO"]]
                        if getattr(self, "family", "ecoinvent") == "uvek"
                        else []
                    ),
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

                    tech_suppliers[technology], unweighted = (
                        self.generation_supplier_shares(suppliers, datasets, region)
                    )
                    if unweighted:
                        unweighted_by_region[region].add(technology)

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

            self._document_unweighted_generation(
                new_dataset,
                unweighted_by_region[region].intersection(
                    technology
                    for technology in technologies
                    if electricity_mix[technology] > 0
                ),
            )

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
                lambda ds: "electric installation" not in ds["name"].casefold(),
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
            for exchange in dataset["exchanges"]:
                name = exchange["name"].lower()
                if (
                    name == "market for tap water"
                    or "treatment of wastewater" in name
                    or (name == "water" and exchange["type"] == "biosphere")
                ):
                    rescale_exchange(
                        exchange, area / original_area, remove_uncertainty=False
                    )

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

        techs.extend(
            technology
            for technology, definition in load_electricity_variables().items()
            if definition.get(f"{self.family}_aliases", {}).get("regionalize", False)
        )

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

    def _skip_generator_scaling(self, dataset, reason):
        explanation = f"Electricity efficiency scaling skipped: {reason}"
        warnings.warn(
            f"{dataset['name']!r} ({dataset['location']}): {explanation}",
            stacklevel=3,
        )
        record_change_event(
            self,
            dataset,
            status="preserved",
            reason_code="electricity.efficiency_scaling_skipped",
            explanation=explanation,
        )

    def _generator_efficiency(self, dataset, fuel_filters):
        try:
            return find_fuel_efficiency(
                dataset=dataset,
                fuel_filters=fuel_filters,
                energy_out=3.6,
                fuel_specs=self.fuels_specs,
                fuel_map_reverse=self.fuel_map_reverse,
                fuel_only=True,
                efficiency_bounds=GENERATOR_EFFICIENCY_BOUNDS,
            )
        except UnverifiableFuelEfficiency as error:
            self._skip_generator_scaling(dataset, str(error))
            return None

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
        definitions = load_electricity_variables()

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
            aliases = definitions.get(technology, {}).get(
                f"{getattr(self, 'family', 'ecoinvent')}_aliases", {}
            )

            for dataset in self.powerplant_map[technology]:
                if not self.is_in_index(dataset):
                    continue
                if getattr(
                    self, "family", "ecoinvent"
                ) == "uvek" and _electricity_portfolio_inputs(dataset):
                    continue
                if aliases.get("retain_native_efficiency") and not (
                    dataset.get("clic provenance")
                    or dataset.get("inventory provenance")
                ):
                    continue
                if aliases.get(
                    "efficiency_requires_fuel_input"
                ) and not _has_combustion_fuel(
                    dataset,
                    fuel_filter_index,
                    {a["name"] for a in self.powerplant_map[technology]},
                ):
                    continue

                ei_eff = self._generator_efficiency(dataset, fuel_filter_index)
                if ei_eff is None:
                    continue
                iam_location = self.geo.ecoinvent_to_iam_location(dataset["location"])
                if (
                    not self.use_absolute_efficiency
                    and iam_location
                    not in self.iam_data.electricity_technology_efficiencies.coords[
                        "region"
                    ].values
                ):
                    continue

                change = get_efficiency_change(technology, iam_location)
                if not np.isfinite(change) or change <= 0:
                    continue
                if self.use_absolute_efficiency:
                    new_efficiency = change
                    if ei_eff == 1:
                        continue
                else:
                    new_efficiency = float(
                        np.clip(
                            ei_eff * change,
                            self.powerplant_min_efficiency.get(technology, 0),
                            self.powerplant_max_efficiency.get(technology, 1.5),
                        )
                    )
                if (
                    not GENERATOR_EFFICIENCY_BOUNDS[0]
                    <= new_efficiency
                    <= GENERATOR_EFFICIENCY_BOUNDS[1]
                ):
                    self._skip_generator_scaling(
                        dataset, f"Implausible target efficiency {new_efficiency:.4g}."
                    )
                    continue
                scaling_factor = ei_eff / new_efficiency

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
        definitions = load_electricity_variables()

        for tech in coal_techs:
            if tech in self.powerplant_map:
                datasets = self.powerplant_map[tech]
                fuel_filter_index = prepare_fuel_filters(
                    self.powerplant_fuels_map[tech]
                )
                for dataset in datasets:
                    if definitions.get(tech, {}).get(
                        f"{getattr(self, 'family', 'ecoinvent')}_aliases", {}
                    ).get(
                        "efficiency_requires_fuel_input", False
                    ) and not _has_combustion_fuel(
                        dataset,
                        fuel_filter_index,
                        {a["name"] for a in datasets},
                    ):
                        continue
                    loc = dataset["location"][:2]
                    if coal_power_plant_data.contains_country(loc):
                        fuel = (
                            "Anthracite coal"
                            if "hard coal" in dataset["name"]
                            else "Lignite coal"
                        )
                        is_chp = "co-generation" in dataset["name"]

                        ei_eff = self._generator_efficiency(dataset, fuel_filter_index)
                        new_eff = coal_power_plant_data.value(
                            country=loc,
                            fuel=fuel,
                            chp=is_chp,
                            variable="efficiency",
                        )

                        if (
                            ei_eff is not None
                            and GENERATOR_EFFICIENCY_BOUNDS[0]
                            <= new_eff
                            <= GENERATOR_EFFICIENCY_BOUNDS[1]
                        ):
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
        Create missing power plant datasets.
        We use proxy datasets, copy them and rename them.
        """

        definitions = load_electricity_variables()
        # Optional mappings isolate shared templates before the normal updates.
        for tech, variable in definitions.items():
            aliases = variable.get(f"{self.family}_aliases", {})
            suffix = aliases.get("technology_copy_suffix")
            if not suffix:
                continue
            if not isinstance(suffix, str) or not suffix.strip():
                raise ValueError(f"Invalid powerplant copy suffix for {tech!r}.")
            copies = []
            for source in self.powerplant_map.get(tech, []):
                if source.get("premise powerplant role copy", {}).get("role") == tech:
                    continue
                copied = copy.deepcopy(source)
                copied["code"] = uuid.uuid4().hex
                copied["name"] = source["name"] + suffix
                copied["premise powerplant role copy"] = {
                    "role": tech,
                    "source": [
                        source[k]
                        for k in ("name", "reference product", "location", "unit")
                    ],
                    "limitations": list(
                        aliases.get(
                            "native_limitations", aliases.get("clic_limitations", [])
                        )
                    ),
                }
                if provenance := copied.get("clic provenance"):
                    # A generated role copy cannot supply the published plant's
                    # other IAM roles or be regionalized again through them.
                    provenance["role_bindings"] = [f"electricity.yaml:{tech}"]
                for exchange in ws.production(copied):
                    exchange["name"] = copied["name"]
                    exchange.pop("input", None)
                key = source["name"], source["location"]
                if key in self.production_per_tech:
                    self.production_per_tech[copied["name"], copied["location"]] = (
                        self.production_per_tech[key]
                    )
                copies.append(copied)
            self.database.extend(copies)
            owned = [
                a
                for a in self.database
                if a.get("premise powerplant role copy", {}).get("role") == tech
            ]
            suppliers = {
                tuple(a["premise powerplant role copy"]["source"]): a
                for a in owned
                if a["location"] == a["premise powerplant role copy"]["source"][2]
            }
            for copied in copies:
                for exchange in ws.technosphere(copied):
                    key = tuple(
                        exchange.get(k) for k in ("name", "product", "location", "unit")
                    )
                    if key in suppliers:
                        exchange["name"] = suppliers[key]["name"]
                        exchange.pop("input", None)
            self.add_to_index(copies)

        for tech, variable in definitions.items():
            if not variable.get("exists in database", True):
                if self.family == "uvek" and self.powerplant_map.get(tech):
                    continue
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
                    ei_eff = self._generator_efficiency(
                        new_dataset, self.powerplant_fuels_map[tech]
                    )
                    if ei_eff is not None:
                        if (
                            not GENERATOR_EFFICIENCY_BOUNDS[0]
                            <= new_eff
                            <= GENERATOR_EFFICIENCY_BOUNDS[1]
                        ):
                            raise ValueError(
                                f"Implausible configured proxy efficiency {new_eff!r} for {new_dataset['name']!r}."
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

        mapping = InventorySet(
            self.database,
            model=self.model,
            family=self.family,
        )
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

        market_mapping = getattr(self, "market_mapping", {})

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
            ws.either(
                *[ws.contains("name", n) for n in list_to_empty],
                *[
                    ws.equals("name", n)
                    for n in market_mapping.get("source_markets", [])
                ],
            ),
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

            voltage = market_mapping.get("source_voltage", {}).get(
                dataset["name"], voltage
            )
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

        if dataset["name"].startswith("market group for electricity") and getattr(
            self, "grid_loss_basis", None
        ):
            dataset["electricity network loss provenance"] = copy.deepcopy(
                self.grid_loss_basis
            )
        record_change_event(self, dataset, status, sector="electricity")
