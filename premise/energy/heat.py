"""
Integrates projections regarding heat production and supply.
"""

import copy
import math
import re
import uuid

import xarray as xr

from ..core.filesystem_constants import VARIABLES_DIR
from ..core.logger import create_logger
from ..core.transformation import (
    BaseTransformation,
    IAMDataCollection,
    List,
    find_fuel_efficiency,
    get_shares_from_production_volume,
    ws,
)
from ..core.utils import rescale_exchange, rescale_exchanges
from ..electricity.electricity import (
    _reference_capacity_from_infrastructure_exchange,
    load_electricity_variables,
)
from ..iam.data_collection import select_iam_inputs, select_iam_scalar
from ..iam.marginal_mixes import consequential_method
from ..inventory.activity_maps import InventorySet
from ..inventory.infrastructure import (
    equipment_exchanges,
    paired_equipment_exchanges,
    utilization_config,
)
from ..inventory.inventory_imports import get_biosphere_code
from ..inventory.inventory_store import (
    get_scenario_inventory,
    replace_scenario_inventory,
)
from ..reporting.provenance import record_change_event
from ..validation.validation import HeatValidation
from ..validation.validation_framework import record_validation_phase
from .heat_data import ABSOLUTE_TOLERANCE, RELATIVE_TOLERANCE, load_heat_mapping

logger = create_logger("heat")

SECONDARY_MARKET = {
    "name": "market for heat, secondary, district or industrial",
    "reference product": "heat, district or industrial",
}
BUILDINGS_MARKET = {
    "name": "market for heat, for buildings",
    "reference product": "heat, central or small-scale",
}
INDUSTRIAL_MARKET = {
    "name": "market for heat, district or industrial",
    "reference product": "heat, district or industrial",
}

BUILDING_LEGACY_INPUTS = [
    {
        "name": name,
        "reference product": product,
    }
    for name, product in [
        (
            "market for heat, central or small-scale, other than natural gas",
            "heat, central or small-scale, other than natural gas",
        ),
        (
            "market group for heat, central or small-scale, other than natural gas",
            "heat, central or small-scale, other than natural gas",
        ),
        (
            "market for heat, central or small-scale, biomethane",
            "heat, central or small-scale, biomethane",
        ),
        (
            "market group for heat, central or small-scale, biomethane",
            "heat, central or small-scale, biomethane",
        ),
        (
            "market for heat, central or small-scale, Jakobsberg",
            "heat, central or small-scale, Jakobsberg",
        ),
        (
            "market for heat, central or small-scale, natural gas",
            "heat, central or small-scale, natural gas",
        ),
        (
            "market group for heat, central or small-scale, natural gas",
            "heat, central or small-scale, natural gas",
        ),
        (
            "market for heat, central or small-scale, natural gas and heat pump, Jakobsberg",
            "heat, central or small-scale, natural gas and heat pump, Jakobsberg",
        ),
        (
            "market for heat, central or small-scale, natural gas, Jakobsberg",
            "heat, central or small-scale, natural gas, Jakobsberg",
        ),
    ]
]

INDUSTRIAL_LEGACY_INPUTS = [
    {
        "name": name,
        "reference product": product,
    }
    for name, product in [
        (
            "market for heat, district or industrial, natural gas",
            "heat, district or industrial, natural gas",
        ),
        (
            "market group for heat, district or industrial, natural gas",
            "heat, district or industrial, natural gas",
        ),
        (
            "market for heat, district or industrial, other than natural gas",
            "heat, district or industrial, other than natural gas",
        ),
        (
            "market group for heat, district or industrial, other than natural gas",
            "heat, district or industrial, other than natural gas",
        ),
        (
            "market for heat, from steam, in chemical industry",
            "heat, from steam, in chemical industry",
        ),
    ]
]

HEAT_PUMP_REFERENCE_CAPACITY_PATTERN = re.compile(
    r"(?P<value>\d+(?:\.\d+)?)\s*(?P<unit>MW|kW)\b", re.IGNORECASE
)
HEAT_INFRASTRUCTURE_TERMS = (
    "furnace",
    "boiler",
    "heat plant",
    "power plant",
    "co-generation",
    "cogeneration",
)
HEAT_REFERENCE_OPERATION_HOURS_PATTERN = re.compile(
    r"life\s*time\s+for\s+operation\s+assumed\s*([\d,' ]+)\s*h\b",
    re.IGNORECASE,
)
HEAT_REFERENCE_LIFETIME_PATTERN = re.compile(
    r"lifetime\s+of\s*([\d.]+)\s*years?", re.IGNORECASE
)
HEAT_OPERATION_HOURS_PER_YEAR_PATTERN = re.compile(
    r"operation\s+time\s+is\s*([\d,' ]+)\s*hours?\s+per\s+year",
    re.IGNORECASE,
)


def normalize_cogeneration_heat_efficiency(database, regions) -> None:
    """Apply the historical cogeneration repair before read-only validation."""

    for dataset in database:
        if not (
            "heat" in dataset["name"]
            and dataset["unit"] == "megajoule"
            and "co-generation" in dataset["name"]
            and dataset["location"] in regions
            and not any(
                token in dataset["name"]
                for token in (
                    "heat pump",
                    "heat recovery",
                    "heat storage",
                    "treatment of",
                    "market for",
                    "market group for",
                    "frozen legacy mix",
                    "nuclear cogeneration",
                )
            )
        ):
            continue

        exchanges = dataset["exchanges"]
        energy_input = sum(
            exchange["amount"]
            for exchange in exchanges
            if exchange["unit"] == "megajoule" and exchange["type"] == "technosphere"
        )
        energy_input += sum(
            exchange["amount"]
            for exchange in exchanges
            if exchange["unit"] == "megajoule"
            and exchange["type"] == "biosphere"
            and exchange["name"].startswith("Energy")
        )
        energy_input += sum(
            exchange["amount"] * 26.4
            for exchange in exchanges
            if "hard coal" in exchange["name"]
            and exchange["type"] == "technosphere"
            and exchange["unit"] == "kilogram"
        )
        energy_input += sum(
            exchange["amount"]
            for exchange in exchanges
            if "briquettes" in exchange["name"]
            and exchange["type"] == "technosphere"
            and exchange["unit"] == "megajoule"
        )
        for token in ("natural gas", "liquefied petroleum gas", "methane"):
            energy_input += sum(
                exchange["amount"] * (36 if exchange["unit"] == "cubic meter" else 47.5)
                for exchange in exchanges
                if token in exchange["name"]
                and exchange["type"] == "technosphere"
                and exchange["unit"] in {"cubic meter", "kilogram"}
            )
        for token, heating_value in (
            ("diesel", 42.6),
            ("light fuel oil", 42.6),
            ("heavy fuel oil", 38.5),
            ("biogas", 22.7),
            ("hydrogen", 120),
            ("methanol", 20),
        ):
            unit = "cubic meter" if token == "biogas" else "kilogram"
            energy_input += sum(
                exchange["amount"] * heating_value
                for exchange in exchanges
                if token in exchange["name"]
                and exchange["type"] == "technosphere"
                and exchange["unit"] == unit
            )
        energy_input += sum(
            exchange["amount"] * 16.2
            for exchange in exchanges
            if any(token in exchange["name"] for token in ("biomass", "wood", "timber"))
            and "ethanol" not in exchange["name"]
            and exchange["type"] == "technosphere"
            and exchange["unit"] == "kilogram"
        )
        energy_input += sum(
            exchange["amount"] * 3.6
            for exchange in exchanges
            if "electricity" in exchange["name"]
            and exchange["type"] == "technosphere"
            and exchange["unit"] == "kilowatt hour"
        )
        if energy_input > 0:
            efficiency = 1 / energy_input
            if efficiency > 3.0:
                rescale_exchanges(dataset, efficiency / 3.0)


def _update_heat(scenario, version, system_model):

    heat_layers = (
        "buildings_heat_end_use",
        "industrial_heat_end_use",
        "secondary_heat_supply",
    )
    if all(getattr(scenario["iam data"], layer, None) is None for layer in heat_layers):
        print("No heat scenario data available -- skipping heat transformation")
        scenario["heat diagnostics"] = copy.deepcopy(
            getattr(scenario["iam data"], "heat_diagnostics", {})
        )
        return scenario

    heat = Heat(
        database=get_scenario_inventory(scenario),
        iam_data=scenario["iam data"],
        model=scenario["model"],
        pathway=scenario["pathway"],
        year=scenario["year"],
        version=version,
        system_model=system_model,
        cache=scenario.get("cache"),
        index=scenario.get("index"),
    )

    heat.fetch_fuel_market_co2_emissions()
    heat.regionalize_activities()
    heat.adjust_carbon_dioxide_emissions()

    heat.create_layered_heat_markets()

    # Frozen proxies must retain their copied supply composition. Generated
    # markets themselves can participate in ordinary link resolution; only the
    # targeted legacy-link rewrite above excludes their dataset codes.
    heat.relink_datasets(excludes_datasets=["heat supply, frozen legacy mix"])
    heat.assert_no_heat_cycles()
    normalize_cogeneration_heat_efficiency(heat.database, scenario["iam data"].regions)
    # Apply infrastructure scaling after relinking and the CHP efficiency
    # repair so later exchange changes cannot invalidate the scaling record.
    heat.update_heat_pump_infrastructure()
    heat.update_natural_gas_infrastructure()
    heat.update_solid_fuel_infrastructure()

    validate = HeatValidation(
        model=scenario["model"],
        scenario=scenario["pathway"],
        year=scenario["year"],
        regions=scenario["iam data"].regions,
        database=heat.database,
        iam_data=scenario["iam data"],
    )

    record_validation_phase(scenario, validate.run_heat_checks())

    replace_scenario_inventory(scenario, heat.database)
    scenario["cache"] = heat.cache
    scenario["index"] = heat.index
    scenario["heat diagnostics"] = heat.diagnostics

    if "mapping" not in scenario:
        scenario["mapping"] = {}
    scenario["mapping"]["heat"] = heat.heat_techs

    return scenario


class Heat(BaseTransformation):
    """
    Class that modifies fuel inventories and markets
    in ecoinvent based on IAM output data.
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
        cache: dict = None,
        index: dict = None,
    ):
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

        self.carbon_intensity_markets = {}
        self.mapping = InventorySet(self.database)
        self.heat_metadata = load_heat_mapping(VARIABLES_DIR / "heat.yaml", self.model)
        self.heat_techs = self.mapping.generate_heat_map(model=self.model)
        self.biosphere_flows = get_biosphere_code(self.version)
        self.created_dataset_codes = set()
        self.frozen_suppliers = {}
        self.diagnostics = copy.deepcopy(getattr(self.iam_data, "heat_diagnostics", {}))

        fuel_mapping = InventorySet(
            self.database, version=self.version, model=self.model
        ).generate_fuel_map()
        self.fuel_map_reverse = self._build_fuel_map_reverse(fuel_mapping)
        self.regionalizable_technologies = {
            technology
            for technology, metadata in self.heat_metadata.items()
            if metadata.get("supplier_type")
            not in {"secondary_market", "frozen_legacy"}
        }

    def _build_fuel_map_reverse(self, fuel_mapping: dict) -> dict:
        """Index fuel suppliers by activity, product, and linked supplier name."""
        reverse = {}
        for fuel, datasets in fuel_mapping.items():
            for dataset in datasets:
                # Heat inventories generally link to the supplying activity name,
                # while a number of other premise transformations link by its
                # reference product. Index both forms.
                reverse[dataset["name"]] = fuel
                reverse[dataset["reference product"]] = fuel

        # Some ecoinvent exchanges use a location- or pathway-specific supplier
        # name which is not itself selected by the broad fuel mapping. Their
        # product is nevertheless mapped unambiguously (for example sewage-sludge
        # biomethane with product ``biomethane, high pressure``). Add these names
        # as aliases so efficiency calculations identify the fuel input.
        for dataset in self.database:
            for exchange in ws.technosphere(dataset):
                product = exchange.get("product")
                if product in reverse and exchange.get("name"):
                    reverse.setdefault(exchange["name"], reverse[product])
                    continue

                # Residential log boilers use ``cleft timber`` as their fuel
                # product. It is the same dry-mass wood carrier represented by
                # the wood-chip LHV in premise's fuel specifications, but is not
                # selected by the generic fuel activity mapping.
                fuel_label = f"{exchange.get('name', '')} {product or ''}".lower()
                if "cleft timber" in fuel_label:
                    reverse.setdefault(exchange["name"], "wood chips")
                elif "methanol" in fuel_label:
                    # All premise methanol pathways use the same 19.9 MJ/kg
                    # LHV; the pathway remains represented by the linked
                    # inventory activity and only its energy content is shared.
                    reverse.setdefault(exchange["name"], "methanol, from wood")

        return reverse

    def fetch_fuel_market_co2_emissions(self):
        """
        Fetch CO2 emissions from fuel markets.
        """
        fuel_markets = [
            "market for diesel, low-sulfur",
            "market for petrol, low-sulfur",
            "market for natural gas, high pressure",
        ]

        for dataset in ws.get_many(
            self.database,
            ws.either(*[ws.equals("name", n) for n in fuel_markets]),
        ):
            if "log parameters" in dataset:
                if "fossil CO2 per kg fuel" in dataset["log parameters"]:
                    self.carbon_intensity_markets[
                        (dataset["name"], dataset["location"])
                    ] = {"fossil": dataset["log parameters"]["fossil CO2 per kg fuel"]}
                if "non-fossil CO2 per kg fuel" in dataset["log parameters"]:
                    self.carbon_intensity_markets[
                        (dataset["name"], dataset["location"])
                    ].update(
                        {
                            "non-fossil": dataset["log parameters"][
                                "non-fossil CO2 per kg fuel"
                            ]
                        }
                    )

        # add "market for diesel" to self.carbon_intensity_markets
        # by duplicating the "market for low-sulfur" entries
        # add "market for natural gas, low pressure" to self.carbon_intensity_markets
        # by duplicating the "market for natural gas, high pressure" entries

        new_keys = {}
        for key, value in self.carbon_intensity_markets.items():
            if key[0] == "market for diesel, low-sulfur":
                new_keys[("market for diesel", key[1])] = value
                new_keys[("market group for diesel", key[1])] = value
                new_keys[("market group for diesel, low-sulfur", key[1])] = value
            if key[0] == "market for petrol, low-sulfur":
                new_keys[("market for petrol", key[1])] = value
                new_keys[("market for petrol, unleaded", key[1])] = value
            if key[0] == "market for natural gas, high pressure":
                new_keys[("market group for natural gas, high pressure", key[1])] = (
                    value
                )
                new_keys[("market for natural gas, low pressure", key[1])] = value

        self.carbon_intensity_markets.update(new_keys)

    def regionalize_activities(self):

        production_volumes_vars = [
            v
            for v in self.regionalizable_technologies
            if v in self.iam_data.production_volumes.coords["variables"].values
        ]

        production_volumes = None
        if production_volumes_vars:
            production_volumes = self.iam_data.production_volumes.sel(
                variables=production_volumes_vars
            )

        self.process_and_add_activities(
            mapping={
                technology: self.heat_techs[technology]
                for technology in self.regionalizable_technologies
            },
            production_volumes=production_volumes,
        )
        self.heat_techs = self.mapping.generate_heat_map(model=self.model)

    def adjust_carbon_dioxide_emissions(self):
        """
        Regionalize heat production.

        """

        for heat_tech, heat_datasets in self.heat_techs.items():
            if heat_tech not in self.regionalizable_technologies:
                continue
            for dataset in heat_datasets:
                fossil_co2, non_fossil_co2 = 0.0, 0.0
                for exc in ws.technosphere(dataset):
                    if (
                        exc["name"],
                        exc["location"],
                    ) in self.carbon_intensity_markets:
                        fossil_co2 += (
                            exc["amount"]
                            * self.carbon_intensity_markets[
                                (exc["name"], exc["location"])
                            ]["fossil"]
                        )

                        non_fossil_co2 += (
                            exc["amount"]
                            * self.carbon_intensity_markets[
                                (exc["name"], exc["location"])
                            ]["non-fossil"]
                        )

                if fossil_co2 + non_fossil_co2 > 0:
                    initial_fossil_co2 = sum(
                        [
                            exc["amount"]
                            for exc in ws.biosphere(dataset)
                            if exc["name"] == "Carbon dioxide, fossil"
                        ]
                    )
                    initial_non_fossil_co2 = sum(
                        [
                            exc["amount"]
                            for exc in ws.biosphere(dataset)
                            if exc["name"] == "Carbon dioxide, non-fossil"
                        ]
                    )

                    dataset["exchanges"] = [
                        e
                        for e in dataset["exchanges"]
                        if e["name"]
                        not in (
                            "Carbon dioxide, fossil",
                            "Carbon dioxide, non-fossil",
                        )
                    ]

                    if fossil_co2 > 0:
                        dataset["exchanges"].append(
                            {
                                "uncertainty type": 0,
                                "loc": float(fossil_co2),
                                "amount": float(fossil_co2),
                                "name": "Carbon dioxide, fossil",
                                "categories": ("air",),
                                "type": "biosphere",
                                "unit": "kilogram",
                                "input": (
                                    "biosphere3",
                                    self.biosphere_flows[
                                        (
                                            "Carbon dioxide, fossil",
                                            "air",
                                            "unspecified",
                                            "kilogram",
                                        )
                                    ],
                                ),
                            }
                        )

                    if non_fossil_co2 > 0:
                        dataset["exchanges"].append(
                            {
                                "uncertainty type": 0,
                                "loc": float(non_fossil_co2),
                                "amount": float(non_fossil_co2),
                                "name": "Carbon dioxide, non-fossil",
                                "categories": ("air",),
                                "type": "biosphere",
                                "unit": "kilogram",
                                "input": (
                                    "biosphere3",
                                    self.biosphere_flows[
                                        (
                                            "Carbon dioxide, non-fossil",
                                            "air",
                                            "unspecified",
                                            "kilogram",
                                        )
                                    ],
                                ),
                            }
                        )

                    dataset.setdefault("log parameters", {})[
                        "initial amount of fossil CO2"
                    ] = initial_fossil_co2
                    dataset["log parameters"]["new amount of fossil CO2"] = float(
                        fossil_co2
                    )
                    dataset["log parameters"]["initial amount of biogenic CO2"] = (
                        initial_non_fossil_co2
                    )
                    dataset["log parameters"]["new amount of biogenic CO2"] = float(
                        non_fossil_co2
                    )

    @staticmethod
    def _has_positive_values(array: xr.DataArray | None) -> bool:
        return array is not None and bool((array.fillna(0) > 0).any())

    @staticmethod
    def _select_year(array: xr.DataArray, year: int) -> xr.DataArray:
        if year in array.coords["year"]:
            return array.sel(year=year)
        return array.interp(year=year)

    @staticmethod
    def _iam_scalar(data, technology: str, region: str, year: int):
        """Select a technology value and its declared IAM unit."""
        if data is None or "variables" not in data.dims or "region" not in data.dims:
            return None
        if technology not in data.coords["variables"].values:
            return None
        if region not in data.coords["region"].values:
            return None
        unit = data.attrs.get("unit", {}).get(technology)
        if unit is None:
            return None
        value = (
            Heat._select_year(data, year)
            .sel(region=region, variables=technology)
            .values.item()
        )
        return float(value), str(unit)

    @staticmethod
    def _capacity_kw(value: float, unit: str) -> float | None:
        normalized = unit.strip().lower()
        factors = {"kw": 1.0, "mw": 1e3, "gw": 1e6}
        factor = factors.get(normalized)
        return value * factor if factor is not None else None

    @staticmethod
    def _heat_output_ej_per_year(value: float, unit: str) -> float | None:
        normalized = unit.strip().lower().replace(" ", "")
        factors = {"ej/yr": 1.0, "ej/year": 1.0, "pj/yr": 1e-3, "pj/year": 1e-3}
        factor = factors.get(normalized)
        return value * factor if factor is not None else None

    @staticmethod
    def _lifetime_years(value: float, unit: str) -> float | None:
        if unit.strip().lower() not in {"year", "years", "yr", "yrs"}:
            return None
        return value

    def update_heat_pump_infrastructure(self) -> None:
        """Annualize the industrial heat-pump infrastructure over IAM service.

        REMIND reports heat output, installed thermal capacity, and lifetime.
        The CLIC reference activity is per MJ and its pump exchange identifies
        the rated thermal capacity in the provider product/name.
        """
        settings = utilization_config(self.model, "heat_pump")
        if not settings:
            return
        technology = settings["technology"]
        metadata = self.heat_metadata.get(technology, {})
        capacity_variable = metadata.get("capacity_aliases", {}).get(self.model)
        lifetime_variable = metadata.get("lifetime_aliases", {}).get(self.model)
        generation_variable = metadata.get("iam_aliases", {}).get(self.model)
        datasets = self.heat_techs.get(technology, [])

        if not datasets or not all(
            (capacity_variable, lifetime_variable, generation_variable)
        ):
            return

        seen = set()
        for dataset in datasets:
            identity = dataset.get("code") or id(dataset)
            if identity in seen:
                continue
            seen.add(identity)
            if dataset.get("unit") != "megajoule":
                continue

            infrastructure = [
                exchange
                for exchange in dataset.get("exchanges", [])
                if exchange.get("type") == "technosphere"
                and exchange.get("unit") == "unit"
                and settings["equipment_term"]
                in " ".join(
                    str(exchange.get(key, "")) for key in ("name", "product")
                ).lower()
            ]
            if not infrastructure:
                dataset.setdefault("log parameters", {}).update(
                    {
                        "heat pump infrastructure exchange audit": (
                            "no unit-based industrial heat-pump infrastructure exchange found"
                        ),
                        "heat pump infrastructure exchanges": [],
                    }
                )
                logger.warning(
                    "No unit-based heat-pump infrastructure exchange found in %s (%s).",
                    dataset.get("name"),
                    dataset.get("location"),
                )
                continue

            records = []
            unresolved = []
            for exchange in infrastructure:
                label = " ".join(
                    str(exchange.get(key, "")) for key in ("name", "product")
                )
                match = HEAT_PUMP_REFERENCE_CAPACITY_PATTERN.search(label)
                capacity_kw = None
                if match:
                    capacity_kw = float(match.group("value")) * (
                        1000 if match.group("unit").lower() == "mw" else 1
                    )
                records.append(
                    {
                        "provider": label.strip(),
                        "provider_capacity_kW": capacity_kw,
                        "old_amount": float(exchange.get("amount", 0)),
                    }
                )
                if capacity_kw is None:
                    unresolved.append(label.strip())

            iam_region = dataset.get("location")
            if iam_region not in getattr(self.iam_data, "regions", []):
                iam_region = self.ecoinvent_to_iam_loc.get(iam_region)

            generation = select_iam_scalar(
                self.iam_data.data, generation_variable, iam_region, self.year
            )
            capacity = (
                self._iam_scalar(
                    getattr(self.iam_data, "heat_capacity", None),
                    technology,
                    iam_region,
                    self.year,
                )
                if iam_region
                else None
            )
            lifetime = (
                self._iam_scalar(
                    getattr(self.iam_data, "heat_technology_lifetimes", None),
                    technology,
                    iam_region,
                    self.year,
                )
                if iam_region
                else None
            )

            generation_ej = (
                self._heat_output_ej_per_year(*generation)
                if generation is not None
                else None
            )
            capacity_kw = self._capacity_kw(*capacity) if capacity is not None else None
            lifetime_years = (
                self._lifetime_years(*lifetime) if lifetime is not None else None
            )
            valid = (
                generation_ej is not None
                and capacity_kw is not None
                and lifetime_years is not None
                and all(
                    math.isfinite(value)
                    for value in (generation_ej, capacity_kw, lifetime_years)
                )
                and generation_ej > 0
                and capacity_kw > 0
                and lifetime_years > 0
            )
            load_factor = (
                generation_ej / (capacity_kw / 1e6 * 0.031536) if valid else None
            )
            if (
                load_factor is None
                or not math.isfinite(load_factor)
                or load_factor <= 0
            ):
                dataset.setdefault("log parameters", {}).update(
                    {
                        "heat pump infrastructure exchange audit": (
                            "skipped: REMIND output, capacity or lifetime unavailable, "
                            "or implied load factor nonpositive"
                        ),
                        "heat pump infrastructure exchanges": records,
                        "unavailable heat pump infrastructure inputs": [
                            variable
                            for variable, value in (
                                (generation_variable, generation),
                                (capacity_variable, capacity),
                                (lifetime_variable, lifetime),
                            )
                            if value is None
                        ],
                    }
                )
                logger.warning(
                    "Skipping industrial heat-pump infrastructure scaling for %s (%s): "
                    "IAM values or implied load factor are unavailable or invalid.",
                    dataset.get("name"),
                    dataset.get("location"),
                )
                continue

            raw_load_factor = load_factor
            if raw_load_factor > 1:
                logger.warning(
                    "Capping heat pump load factor %.6g in %s at 100%%.",
                    raw_load_factor, iam_region,
                )
            load_factor = min(raw_load_factor, 1.0)
            production = [
                exchange
                for exchange in ws.production(dataset)
                if exchange.get("unit") == dataset.get("unit")
                and exchange.get("product", dataset.get("reference product"))
                == dataset.get("reference product")
            ]
            output_amount = sum(
                float(exchange.get("amount", 0)) for exchange in production
            )
            if output_amount <= 0 or not infrastructure:
                dataset.setdefault("log parameters", {}).update(
                    {
                        "heat pump infrastructure exchange audit": (
                            "skipped: no positive MJ reference output or no unit-based pump exchange"
                        ),
                        "heat pump infrastructure exchanges": records,
                    }
                )
                continue

            for exchange, record in zip(infrastructure, records):
                reference_capacity_kw = record["provider_capacity_kW"]
                if reference_capacity_kw is None:
                    continue
                new_amount = output_amount / (
                    reference_capacity_kw * 3.6 * 8760 * load_factor * lifetime_years
                )
                exchange["amount"] = new_amount
                record["reference_capacity_kW"] = reference_capacity_kw
                record["new_amount"] = new_amount

            dataset.setdefault("log parameters", {}).update(
                {
                    "calculated heat pump load factor": float(load_factor),
                    "raw heat pump load factor": float(raw_load_factor),
                    "calculated heat pump load factor unit": "fraction",
                    "REMIND heat pump output": float(generation_ej),
                    "REMIND heat pump output unit": "EJ/year",
                    "REMIND heat pump capacity": float(capacity_kw),
                    "REMIND heat pump capacity unit": "kW",
                    "REMIND heat pump lifetime": float(lifetime_years),
                    "REMIND heat pump lifetime unit": "years",
                    "REMIND heat pump capacity variable": capacity_variable,
                    "REMIND heat pump output variable": generation_variable,
                    "REMIND heat pump lifetime variable": lifetime_variable,
                    "heat pump infrastructure exchanges": records,
                    "heat pump infrastructure exchange audit": (
                        "some exchanges need rated-capacity review"
                        if unresolved
                        else "updated using REMIND heat output, capacity and lifetime"
                    ),
                }
            )
            if any("new_amount" in record for record in records):
                self.write_log(dataset=dataset, status="updated")

    def _infrastructure_capacity_kw(
        self, exchange: dict, providers_by_code: dict, seen: set | None = None
    ) -> tuple[float | None, str | None]:
        """Resolve infrastructure capacity from its label or provider chain."""
        seen = seen or set()
        label = " ".join(
            str(exchange.get(key, "")) for key in ("name", "product")
        ).strip()
        matches = list(HEAT_PUMP_REFERENCE_CAPACITY_PATTERN.finditer(label))
        capacities = {
            float(match.group("value"))
            * (1000 if match.group("unit").lower() == "mw" else 1)
            for match in matches
        }
        if len(capacities) == 1:
            return capacities.pop(), "capacity stated in infrastructure exchange name"
        if len(capacities) > 1:
            return None, None

        input_key = exchange.get("input")
        provider_code = (
            input_key[1]
            if isinstance(input_key, (tuple, list))
            else input_key if isinstance(input_key, str) else None
        )
        provider = providers_by_code.get(provider_code)
        if provider is None:
            return None, None
        provider_identity = provider.get("code") or id(provider)
        if provider_identity in seen:
            return None, None
        seen.add(provider_identity)

        provider_name = str(provider.get("name", ""))
        provider_comment = str(provider.get("comment", ""))
        provider_text = f"{provider_name} {provider_comment}"
        unit_inputs = [
            child
            for child in provider.get("exchanges", [])
            if child.get("type") == "technosphere" and child.get("unit") == "unit"
        ]
        # Market comments can mention a technology threshold (e.g. >100 kW)
        # that is not the rated capacity of the embedded infrastructure. Resolve
        # their unit suppliers first; use a provider comment only at a terminal
        # production activity. Adapter comments with conflicting ratings also
        # resolve through their embedded unit exchange.
        is_market = provider_name.startswith(("market for ", "market group for "))
        matches = list(HEAT_PUMP_REFERENCE_CAPACITY_PATTERN.finditer(provider_text))
        capacities = {
            float(match.group("value"))
            * (1000 if match.group("unit").lower() == "mw" else 1)
            for match in matches
        }
        if not is_market and len(capacities) == 1:
            return (
                capacities.pop(),
                "capacity stated in infrastructure provider name/comment",
            )
        resolved = [
            self._infrastructure_capacity_kw(child, providers_by_code, seen.copy())
            for child in unit_inputs
        ]
        resolved = [(capacity, basis) for capacity, basis in resolved if capacity]
        if len(resolved) == 1:
            return resolved[0][0], f"embedded infrastructure: {resolved[0][1]}"
        if resolved and len({capacity for capacity, _ in resolved}) == 1:
            return resolved[0][
                0
            ], "identical capacities across embedded infrastructure inputs"
        return None, None

    def _infrastructure_reference_operation_hours(
        self, exchange: dict, providers_by_code: dict, seen: set | None = None
    ) -> tuple[float | None, str | None]:
        """Read the ecoinvent lifetime operating hours behind a plant exchange."""
        seen = seen or set()
        input_key = exchange.get("input")
        provider_code = (
            input_key[1]
            if isinstance(input_key, (tuple, list))
            else input_key if isinstance(input_key, str) else None
        )
        provider = providers_by_code.get(provider_code)
        if provider is None or provider_code in seen:
            return None, None
        seen.add(provider_code)

        comment = str(provider.get("comment", ""))
        match = HEAT_REFERENCE_OPERATION_HOURS_PATTERN.search(comment)
        if match:
            hours = float(re.sub(r"[^\d.]", "", match.group(1)))
            return hours, "ecoinvent provider comment states lifetime operating hours"

        lifetime = HEAT_REFERENCE_LIFETIME_PATTERN.search(comment)
        annual_hours = HEAT_OPERATION_HOURS_PER_YEAR_PATTERN.search(comment)
        if lifetime and annual_hours:
            hours = float(lifetime.group(1)) * float(
                re.sub(r"[^\d.]", "", annual_hours.group(1))
            )
            return (
                hours,
                "ecoinvent provider comment states lifetime and annual operation hours",
            )

        unit_inputs = [
            child
            for child in provider.get("exchanges", [])
            if child.get("type") == "technosphere" and child.get("unit") == "unit"
        ]
        resolved = [
            self._infrastructure_reference_operation_hours(
                child, providers_by_code, seen.copy()
            )
            for child in unit_inputs
        ]
        resolved = [(hours, basis) for hours, basis in resolved if hours]
        if len(resolved) == 1:
            return resolved[0][0], f"embedded infrastructure: {resolved[0][1]}"
        if resolved and len({hours for hours, _ in resolved}) == 1:
            return resolved[0][0], "identical operating-hour assumptions across suppliers"
        return None, None

    def update_natural_gas_infrastructure(self) -> None:
        """Scale REMIND gas heat furnace and CHP infrastructure to IAM service."""
        settings = utilization_config(self.model, "gas_heat")
        if not settings:
            return

        direct_technology = settings["direct_technology"]
        chp_technology = settings["chp_technology"]
        electric_technology = settings["electric_technology"]
        furnace = settings["furnace"]
        direct_metadata = self.heat_metadata.get(direct_technology, {})
        capacity_variable = direct_metadata.get("capacity_aliases", {}).get(self.model)
        lifetime_variable = direct_metadata.get("lifetime_aliases", {}).get(self.model)
        if not capacity_variable or not lifetime_variable:
            return
        (total_output_variable,) = (
            term["variable"] for term in direct_metadata["terms"] if term["coefficient"] == 1
        )
        chp_output_variable = self.heat_metadata[chp_technology]["iam_aliases"][self.model]

        providers_by_code = {
            dataset.get("code"): dataset
            for dataset in self.database
            if dataset.get("code") is not None
        }
        gas_furnace_adapter_capacities = set()
        for candidate in self.database:
            if not (
                candidate.get("name") == furnace["adapter_name"]
                and candidate.get("reference product") == furnace["product"]
            ):
                continue
            comment = str(candidate.get("comment", ""))
            oil_reference = comment.lower().find(furnace["proxy_fuel"])
            if oil_reference < 0 or furnace["proxy_comment_term"] not in comment.lower():
                continue
            for match in HEAT_PUMP_REFERENCE_CAPACITY_PATTERN.finditer(comment):
                if match.start() > oil_reference and match.group("unit").lower() == "mw":
                    gas_furnace_adapter_capacities.add(float(match.group("value")) * 1000)
        gas_furnace_reference_capacity_kw = (
            gas_furnace_adapter_capacities.pop()
            if len(gas_furnace_adapter_capacities) == 1
            else None
        )
        direct_reference_hours = set()
        chp_reference_hours = set()
        direct_reference_basis = set()
        chp_reference_basis = set()
        for candidate in self.database:
            candidate_name = str(candidate.get("name", ""))
            if candidate_name == furnace["reference_market"]:
                hours, basis = self._infrastructure_reference_operation_hours(
                    {"input": (None, candidate.get("code"))}, providers_by_code
                )
                if hours:
                    direct_reference_hours.add(hours)
                    direct_reference_basis.add(basis)
            elif candidate_name.startswith(settings["chp_plant_prefix"]):
                hours, basis = self._infrastructure_reference_operation_hours(
                    {"input": (None, candidate.get("code"))}, providers_by_code
                )
                if hours:
                    chp_reference_hours.add(hours)
                    chp_reference_basis.add(basis)
        if len(direct_reference_hours) != 1:
            direct_reference_hours.clear()
            direct_reference_basis.clear()
        if len(chp_reference_hours) != 1:
            chp_reference_hours.clear()
            chp_reference_basis.clear()
        direct_datasets = self.heat_techs.get(direct_technology, [])
        chp_datasets = self.heat_techs.get(chp_technology, [])
        if not direct_datasets and not chp_datasets:
            return

        seen_datasets = set()
        for technology, datasets in (
            (direct_technology, direct_datasets),
            (chp_technology, chp_datasets),
        ):
            for dataset in datasets:
                identity = dataset.get("code") or id(dataset)
                if identity in seen_datasets:
                    continue
                seen_datasets.add(identity)
                if (
                    dataset.get("unit") != "megajoule"
                    or not str(dataset.get("reference product", "")).startswith(settings["reference_product_prefix"])
                ):
                    continue

                iam_region = dataset.get("location")
                if iam_region not in self.iam_data.regions:
                    iam_region = self.ecoinvent_to_iam_loc.get(iam_region)
                if iam_region not in self.iam_data.regions:
                    continue

                total_heat = select_iam_scalar(
                    self.iam_data.data,
                    total_output_variable,
                    iam_region,
                    self.year,
                )
                chp_heat = select_iam_scalar(
                    self.iam_data.data,
                    chp_output_variable,
                    iam_region,
                    self.year,
                )
                heat_capacity = self._iam_scalar(
                    getattr(self.iam_data, "heat_capacity", None),
                    direct_technology,
                    iam_region,
                    self.year,
                )
                heat_lifetime = self._iam_scalar(
                    getattr(self.iam_data, "heat_technology_lifetimes", None),
                    direct_technology,
                    iam_region,
                    self.year,
                )
                chp_electricity = self._iam_scalar(
                    getattr(self.iam_data, "electricity_generation", None),
                    electric_technology,
                    iam_region,
                    self.year,
                )
                chp_electric_capacity = self._iam_scalar(
                    getattr(self.iam_data, "electricity_capacity", None),
                    electric_technology,
                    iam_region,
                    self.year,
                )
                chp_electric_lifetime = self._iam_scalar(
                    getattr(self.iam_data, "electricity_technology_lifetimes", None),
                    electric_technology,
                    iam_region,
                    self.year,
                )
                values = (
                    total_heat,
                    chp_heat,
                    heat_capacity,
                    heat_lifetime,
                    chp_electricity,
                    chp_electric_capacity,
                )
                if any(value is None for value in values):
                    dataset.setdefault("log parameters", {})[
                        "natural gas heat infrastructure audit"
                    ] = "skipped: missing REMIND heat, capacity, lifetime or CHP input"
                    continue

                total_heat_ej = self._heat_output_ej_per_year(*total_heat)
                chp_heat_ej = self._heat_output_ej_per_year(*chp_heat)
                total_capacity_kw = self._capacity_kw(*heat_capacity)
                lifetime_years = self._lifetime_years(*heat_lifetime)
                electric_ej = self._heat_output_ej_per_year(*chp_electricity)
                electric_capacity_kw = self._capacity_kw(*chp_electric_capacity)
                electric_lifetime_years = (
                    self._lifetime_years(*chp_electric_lifetime)
                    if chp_electric_lifetime is not None
                    else None
                )
                converted_values = (
                    total_heat_ej,
                    chp_heat_ej,
                    total_capacity_kw,
                    lifetime_years,
                    electric_ej,
                    electric_capacity_kw,
                )
                if (
                    any(
                        value is None or not math.isfinite(value)
                        for value in converted_values
                    )
                    or not 0 <= chp_heat_ej <= total_heat_ej
                    or total_capacity_kw <= 0
                    or lifetime_years <= 0
                ):
                    continue

                if total_heat_ej <= 0:
                    continue
                direct_heat_ej = total_heat_ej - chp_heat_ej
                if electric_capacity_kw == electric_ej == chp_heat_ej == 0:
                    # All installed gas heat capacity serves direct heat when
                    # REMIND explicitly reports that no gas CHP fleet exists.
                    chp_heat_electricity_ratio = None
                    chp_heat_capacity_kw = 0.0
                elif electric_ej > 0 and electric_capacity_kw > 0 and chp_heat_ej > 0:
                    if (
                        electric_lifetime_years is None
                        or not math.isfinite(electric_lifetime_years)
                        or electric_lifetime_years <= 0
                        or not math.isclose(
                            lifetime_years, electric_lifetime_years, rel_tol=1e-6
                        )
                    ):
                        continue
                    chp_heat_electricity_ratio = chp_heat_ej / electric_ej
                    chp_heat_capacity_kw = (
                        electric_capacity_kw * chp_heat_electricity_ratio
                    )
                else:
                    continue
                direct_capacity_kw = total_capacity_kw - chp_heat_capacity_kw
                if direct_heat_ej <= max(total_heat_ej * 1e-8, 1e-12):
                    direct_heat_ej = 0.0
                    direct_capacity_kw = 0.0
                if direct_heat_ej > 0 and direct_capacity_kw <= 0:
                    continue

                if technology == direct_technology:
                    route_heat_ej = direct_heat_ej
                    route_capacity_kw = direct_capacity_kw
                else:
                    route_heat_ej = chp_heat_ej
                    route_capacity_kw = chp_heat_capacity_kw
                if route_heat_ej <= 0 or route_capacity_kw <= 0:
                    continue
                raw_load_factor = route_heat_ej / (route_capacity_kw / 1e6 * 0.031536)
                if not math.isfinite(raw_load_factor) or raw_load_factor <= 0:
                    continue
                if raw_load_factor > 1:
                    logger.warning(
                        "Capping gas heat load factor %.6g in %s at 100%%.",
                        raw_load_factor, iam_region,
                    )
                load_factor = min(raw_load_factor, 1.0)

                infrastructure = [
                    exchange
                    for exchange in dataset.get("exchanges", [])
                    if exchange.get("type") == "technosphere"
                    and exchange.get("unit") == "unit"
                    and any(
                        term
                        in " ".join(
                            str(exchange.get(key, "")) for key in ("name", "product")
                        ).lower()
                        for term in HEAT_INFRASTRUCTURE_TERMS
                    )
                ]
                if not infrastructure:
                    dataset.setdefault("log parameters", {}).update(
                        {
                            "natural gas heat infrastructure audit": "no matching unit-based furnace or gas CHP exchange",
                            "natural gas heat infrastructure exchanges": [],
                        }
                    )
                    continue

                records = []
                for exchange in infrastructure:
                    exchange_input = exchange.get("input")
                    provider_capacity_kw, capacity_basis = (
                        self._infrastructure_capacity_kw(exchange, providers_by_code)
                    )
                    provider = None
                    if isinstance(exchange_input, (tuple, list)):
                        provider = providers_by_code.get(exchange_input[1])
                    elif isinstance(exchange_input, str):
                        # Premise's in-memory inventories carry provider codes
                        # directly; Brightway exports later wrap them as
                        # (database, code) keys.
                        provider = providers_by_code.get(exchange_input)
                    if provider is None:
                        candidates = [
                            candidate
                            for candidate in self.database
                            if candidate.get("name") == exchange.get("name")
                            and candidate.get("reference product")
                            == exchange.get("product")
                            and candidate.get("location")
                            == exchange.get("location")
                        ]
                        if len(candidates) == 1:
                            provider = candidates[0]
                    if provider_capacity_kw is None and provider and provider.get("code"):
                        provider_capacity_kw, capacity_basis = (
                            self._infrastructure_capacity_kw(
                                {"input": (None, provider["code"])},
                                providers_by_code,
                            )
                        )
                    if (
                        provider_capacity_kw is None
                        and technology == direct_technology
                        and exchange.get("product") == furnace["product"]
                        and gas_furnace_reference_capacity_kw
                    ):
                        # The ecoinvent gas-furnace adapter explicitly says its
                        # inventory is identical to the 1 MW oil furnace. Its
                        # separate ~100 kW figure is gas input, not the rated
                        # capacity of the embedded furnace infrastructure.
                        provider_capacity_kw = gas_furnace_reference_capacity_kw
                        capacity_basis = (
                            "ecoinvent natural-gas furnace adapter documents an "
                            "identical 1 MW oil-furnace infrastructure inventory"
                        )
                    provider_capacity_electric_kw = None
                    if technology == chp_technology and provider_capacity_kw:
                        # The CHP provider rating is electric; convert it to its
                        # IAM heat output basis using the heat/electricity ratio.
                        provider_capacity_electric_kw = provider_capacity_kw
                        provider_capacity_kw *= chp_heat_electricity_ratio
                        capacity_basis = (
                            f"{capacity_basis}; converted from electric rating using "
                            "REMIND heat/electricity output ratio"
                        )
                    old_amount = float(exchange.get("amount", 0))
                    reference_operation_hours, operation_hours_basis = (
                        self._infrastructure_reference_operation_hours(
                            exchange, providers_by_code
                        )
                    )
                    if reference_operation_hours is None:
                        if technology == direct_technology and direct_reference_hours:
                            reference_operation_hours = next(iter(direct_reference_hours))
                            operation_hours_basis = next(iter(direct_reference_basis))
                        elif technology == chp_technology and chp_reference_hours:
                            reference_operation_hours = next(iter(chp_reference_hours))
                            operation_hours_basis = next(iter(chp_reference_basis))
                    record = {
                        "provider": " ".join(
                            str(exchange.get(key, "")) for key in ("name", "product")
                        ).strip(),
                        "provider_activity": (
                            exchange_input
                            or (provider.get("code") if provider else None)
                        ),
                        "provider_capacity_kW": provider_capacity_kw,
                        "provider_capacity_electric_kW": provider_capacity_electric_kw,
                        "capacity_basis": capacity_basis,
                        "old_amount": old_amount,
                        "reference_lifetime_operation_hours": reference_operation_hours,
                        "reference_operation_hours_basis": operation_hours_basis,
                    }
                    if provider_capacity_kw and reference_operation_hours:
                        output_amount = sum(
                            float(exc.get("amount", 0))
                            for exc in ws.production(dataset)
                            if exc.get("unit") == dataset.get("unit")
                            and exc.get("product", dataset.get("reference product"))
                            == dataset.get("reference product")
                        )
                        iam_lifetime_operation_hours = (
                            8760 * load_factor * lifetime_years
                        )
                        new_amount = (
                            old_amount
                            * reference_operation_hours
                            / iam_lifetime_operation_hours
                        )
                        exchange["amount"] = new_amount
                        record["reference_capacity_kW"] = provider_capacity_kw
                        record["new_amount"] = new_amount
                        record["infrastructure_output_amount"] = output_amount
                        record["iam_lifetime_operation_hours"] = (
                            iam_lifetime_operation_hours
                        )
                        record["allocation_preserved"] = True
                    records.append(record)

                dataset.setdefault("log parameters", {}).update(
                    {
                        "calculated natural gas heat load factor": float(load_factor),
                        "raw natural gas heat load factor": float(raw_load_factor),
                        "calculated natural gas heat load factor unit": "fraction",
                        "REMIND natural gas heat output": float(route_heat_ej),
                        "REMIND natural gas heat output unit": "EJ/year",
                        "REMIND natural gas heat capacity": float(route_capacity_kw),
                        "REMIND natural gas heat capacity unit": "kW",
                        "REMIND natural gas heat lifetime": float(lifetime_years),
                        "REMIND natural gas heat lifetime unit": "years",
                        "REMIND natural gas heat IAM region": str(iam_region),
                        "REMIND natural gas heat capacity variable": capacity_variable,
                        "REMIND natural gas heat lifetime variable": lifetime_variable,
                        "REMIND natural gas heat route": technology,
                        "REMIND gas CHP heat/electricity output ratio": chp_heat_electricity_ratio,
                        "REMIND gas CHP electricity capacity": float(
                            electric_capacity_kw
                        ),
                        "REMIND gas CHP electricity lifetime": electric_lifetime_years,
                        "natural gas heat infrastructure exchanges": records,
                        "natural gas heat infrastructure audit": (
                            "updated using disaggregated REMIND gas heat capacity, output and lifetime"
                            if all("new_amount" in record for record in records)
                            else "one or more rated infrastructure capacities could not be resolved"
                        ),
                    }
                )
                if any("new_amount" in record for record in records):
                    self.write_log(dataset=dataset, status="updated")

    def update_solid_fuel_infrastructure(self):
        """Scale the equipment in mapped heat datasets to REMIND utilization."""
        settings = utilization_config(self.model, "solid_heat")
        if not settings:
            return
        if self.version != settings["version"]:
            reason = (
                "reference equipment basis is configured for ecoinvent "
                f"{settings['version']}"
            )
            for technology in settings["routes"]:
                for dataset in self.heat_techs.get(technology, ()):
                    if (
                        dataset.get("unit") == "megajoule"
                        and str(dataset.get("reference product", "")).startswith(
                            settings["reference_product_prefix"]
                        )
                    ):
                        dataset.setdefault("log parameters", {})[
                            "solid fuel heat infrastructure"
                        ] = {
                            "scenario": self.scenario,
                            "year": self.year,
                            "technology": technology,
                            "skipped": reason,
                        }
            return

        electricity_mapping = load_electricity_variables()
        for technology, route in settings["routes"].items():
            electric = electricity_mapping[route["electric_technology"]]
            chp_technology = route.get("chp_technology", technology)
            chp_output = self.heat_metadata[chp_technology]["iam_aliases"][self.model]
            electric_output = electric["iam_aliases"][self.model]
            electric_capacity = electric["capacity_aliases"][self.model]
            direct = "chp_technology" in route
            lifetime_variable = (
                route["lifetime_variable"] if direct else electric["lifetime_aliases"][self.model]
            )
            variables = {
                chp_output: "EJ/yr",
                electric_output: "EJ/yr",
                electric_capacity: "GW",
                lifetime_variable: "years",
            }
            if direct:
                variables[route["capacity_variable"]] = "GW"
                output_variable = route.get("output_variable") or route["total_heat_variable"]
                variables[output_variable] = "EJ/yr"
                if exclusion := route.get("excluded_capacity"):
                    variables[exclusion["variable"]] = exclusion["unit"]

            reference = settings["references"][route["reference"]]
            for dataset in self.heat_techs.get(technology, ()):
                if (
                    dataset["unit"] != "megajoule"
                    or not dataset["reference product"].startswith(settings["reference_product_prefix"])
                ):
                    continue
                location = dataset["location"]
                region = (
                    location if location in self.regions
                    else self.ecoinvent_to_iam_loc.get(location)
                )
                audit = {
                    "scenario": self.scenario, "year": self.year, "IAM region": region,
                    "technology": technology,
                    "variables and units": variables,
                }
                dataset.setdefault("log parameters", {})["solid fuel heat infrastructure"] = audit
                values, missing = select_iam_inputs(self.iam_data.data, variables, region, self.year)
                if missing:
                    audit["skipped"] = "missing IAM inputs or incompatible units"
                    audit["unavailable variables"] = missing
                    continue

                heat, electricity, electrical_capacity = (
                    values[variable] for variable in (chp_output, electric_output, electric_capacity)
                )
                if heat == electricity == electrical_capacity == 0:
                    chp_capacity = 0.0
                elif min(heat, electricity, electrical_capacity) > 0:
                    # The electricity rating is converted to thermal capacity
                    # using the modeled heat-to-electricity output ratio.
                    chp_capacity = electrical_capacity * heat / electricity
                else:
                    audit["skipped"] = "inconsistent CHP heat, electricity or capacity"
                    continue

                generation, capacity = heat, chp_capacity
                if direct:
                    if (exclusion := route.get("excluded_capacity")) and values[exclusion["variable"]] != 0:
                        audit["skipped"] = "no separate direct heat capacity away from the co-producing route"
                        continue
                    capacity = values[route["capacity_variable"]] - chp_capacity
                    generation = values[output_variable]
                    if "total_heat_variable" in route:
                        generation -= heat
                life = values[lifetime_variable]
                if min(generation, capacity, life) <= 0:
                    audit["skipped"] = "nonpositive route output, capacity or lifetime"
                    continue

                raw_load_factor = generation / (capacity * 0.031536)
                if not math.isfinite(raw_load_factor) or raw_load_factor <= 0:
                    audit["skipped"] = "nonpositive or nonfinite load factor"
                    continue
                load_factor = min(raw_load_factor, 1.0)
                if raw_load_factor > 1:
                    logger.warning(
                        "Capping heat load factor %.6g in %s at 100%% for %s.",
                        raw_load_factor, region, technology,
                    )
                operating_hours = 8760 * load_factor * life
                records = self._scale_solid_heat_equipment(dataset, reference, operating_hours)
                if not records:
                    audit["skipped"] = "no equipment with a documented rated capacity and allocation basis"
                    continue
                audit.update({
                    "IAM heat output (EJ/yr)": generation,
                    "IAM thermal capacity (GW)": capacity,
                    "lifetime (years)": life,
                    "raw load factor": raw_load_factor,
                    "load factor": load_factor,
                    "IAM lifetime operating hours": operating_hours,
                    "exchanges": records,
                })
                dataset["comment"] = (
                    f"{dataset.get('comment', '')}\n"
                    f"Premise uses REMIND {self.scenario}, {region}, {self.year}. "
                    f"Heat equipment is allocated over {life:g} years at "
                    f"{load_factor:.2%} utilization."
                ).strip()

    def _scale_solid_heat_equipment(self, dataset, reference, hours):
        product = dataset["reference product"]
        output = sum(
            exchange["amount"] for exchange in ws.production(dataset)
            if exchange.get("product", product) == product and exchange["unit"] == "megajoule"
        )
        equipment = [
            equipment_exchanges(dataset, specification)
            for specification in reference["equipment"].values()
        ]
        if output <= 0 or any(len(group) != 1 or group[0]["amount"] <= 0 for group in equipment):
            return []
        exchanges = [group[0] for group in equipment]
        if pattern := reference.get("hours_comment"):
            documented = bool(re.search(pattern, dataset.get("comment") or ""))
            recipe_amount = reference.get("matching_recipe_amount")
            same_recipe = recipe_amount is not None and math.isclose(
                exchanges[0]["amount"] / output, recipe_amount, rel_tol=1e-8
            )
            # Some regional copies retain the reference exchange and omit
            # the operating-hours comment.
            if not documented and not same_recipe:
                return []

        reference_hours = reference.get("reference_hours")
        capacity = reference.get("thermal_capacity_kw")
        electrical_basis = reference.get("resolve_electrical_capacity", False)
        if electrical_basis:
            capacity, _ = _reference_capacity_from_infrastructure_exchange(
                exchanges[0], self.database
            )
            if capacity is None:
                return []
        elif capacity is None:
            # Infer the effective rating of the furnace represented by the
            # original single-output heat inventory.
            capacity = output / (3.6 * exchanges[0]["amount"] * reference_hours)
        if reference_hours is None:
            reference_hours = output / (3.6 * exchanges[0]["amount"] * capacity)

        # The original one-per-furnace recipe encodes the same amount for
        # both pieces of equipment over the furnace's thermal output.
        exchanges.extend(
            paired_equipment_exchanges(
                dataset, reference.get("paired_equipment"), exchanges[0]["amount"]
            )
        )

        records = []
        for exchange in exchanges:
            old_amount = exchange["amount"]
            rescale_exchange(exchange, reference_hours / hours, remove_uncertainty=False)
            records.append({
                "provider": exchange["name"],
                "reference plant capacity (kW)": capacity,
                "reference capacity basis": "electrical" if electrical_basis else "thermal",
                "reference lifetime operating hours": reference_hours,
                "formula": "old amount × reference lifetime operating hours / IAM lifetime operating hours",
                "old amount": old_amount,
                "new amount": exchange["amount"],
            })
        return records

    def _select_suppliers(self, technology: str, region: str) -> tuple[list, str]:
        activities = self.heat_techs.get(technology, [])
        suppliers = [ds for ds in activities if ds["location"] == region]
        fallback = "IAM region"
        if not suppliers:
            suppliers = [
                ds
                for ds in activities
                if ds["location"] in self.iam_to_ecoinvent_loc[region]
            ]
            fallback = "contained ecoinvent location"
        if not suppliers:
            suppliers = [ds for ds in activities if ds["location"] == "RoW"]
            fallback = "RoW"
        if not suppliers:
            suppliers = [ds for ds in activities if ds["location"] == "GLO"]
            fallback = "GLO"
        suppliers = self.deduplicate_market_suppliers(suppliers)
        if len(suppliers) > 1:
            weighted = get_shares_from_production_volume(suppliers)
            shares = {
                (
                    supplier["name"],
                    supplier["reference product"],
                    supplier["location"],
                    supplier["unit"],
                ): supplier["share"]
                for supplier in weighted
            }
            suppliers = [
                {
                    **supplier,
                    "share": shares[
                        (
                            supplier["name"],
                            supplier["reference product"],
                            supplier["location"],
                            supplier["unit"],
                        )
                    ],
                }
                for supplier in suppliers
            ]
        elif suppliers:
            suppliers = [{**suppliers[0], "share": 1.0}]
        return suppliers, fallback

    def _source_for_region(self, datasets: list, region: str) -> dict:
        for location_group in (
            [region],
            self.iam_to_ecoinvent_loc[region],
            ["RoW"],
            ["GLO"],
        ):
            candidates = [ds for ds in datasets if ds["location"] in location_group]
            if candidates:
                return candidates[0]
        raise ValueError(
            f"No legacy heat market could be frozen for IAM region {region!r}."
        )

    def create_frozen_legacy_suppliers(self, layer: str) -> list:
        """Copy legacy market contents before any heat-market relinking."""

        if layer in self.frozen_suppliers:
            return self.frozen_suppliers[layer]

        if layer == "buildings_end_use":
            source_name = (
                "market for heat, central or small-scale, other than natural gas"
            )
            source_product = "heat, central or small-scale, other than natural gas"
            product = "heat, central or small-scale"
            suffix = "buildings"
        else:
            source_name = (
                "market for heat, district or industrial, other than natural gas"
            )
            source_product = "heat, district or industrial, other than natural gas"
            product = "heat, district or industrial"
            suffix = "district or industrial"

        sources = list(
            ws.get_many(
                self.database,
                ws.equals("name", source_name),
                ws.equals("reference product", source_product),
            )
        )
        if not sources:
            raise ValueError(
                f"Cannot create a frozen legacy heat supplier: {source_name!r} "
                "is absent from the inventory."
            )

        frozen = []
        for region in [region for region in self.regions if region != "World"]:
            dataset = copy.deepcopy(self._source_for_region(sources, region))
            dataset["name"] = f"heat supply, frozen legacy mix, {suffix}"
            dataset["reference product"] = product
            dataset["location"] = region
            dataset["code"] = uuid.uuid4().hex
            dataset["database"] = ""
            dataset["regionalized"] = True
            dataset["heat frozen proxy"] = True
            dataset["comment"] = (
                dataset.get("comment", "")
                + " Frozen before premise heat-market relinking and used only as "
                "an explicit residual or supply-composition proxy."
            )
            for exchange in ws.production(dataset):
                exchange["name"] = dataset["name"]
                exchange["product"] = product
                exchange["location"] = region
                exchange["amount"] = 1.0
                exchange.pop("input", None)

            self.database.append(dataset)
            self.add_to_index(dataset)
            self.created_dataset_codes.add(dataset["code"])
            frozen.append(dataset)

        self.frozen_suppliers[layer] = frozen
        return frozen

    def _electric_conversion_factor(self, dataset: dict) -> float:
        electricity = sum(
            exchange["amount"] * 3.6
            for exchange in ws.technosphere(dataset)
            if exchange.get("amount", 0) > 0
            and exchange.get("unit") == "kilowatt hour"
            and "electricity"
            in f"{exchange.get('name', '')} {exchange.get('product', '')}".lower()
        )
        if electricity <= 0:
            raise ValueError(
                f"No positive electricity input found in heat supplier "
                f"{dataset['name']!r} ({dataset['location']})."
            )
        return 1.0 / electricity

    def _supplier_conversion_factor(self, dataset: dict, conversion: str) -> float:
        if conversion in {"electric_boiler", "heat_pump"}:
            factor = self._electric_conversion_factor(dataset)
        elif conversion == "combustion":
            factor = find_fuel_efficiency(
                dataset=dataset,
                energy_out=1.0,
                fuel_specs=self.fuels_specs,
                fuel_map_reverse=self.fuel_map_reverse,
            )
        elif conversion == "none":
            factor = 1.0
        else:
            raise ValueError(f"Unknown heat conversion type {conversion!r}.")

        bounds = {
            # LHV-based efficiencies can exceed one for condensing boilers. The
            # 1.2 ceiling admits the unmodified ecoinvent LPG inventory (~1.155)
            # while still rejecting allocation/mapping errors by a wide margin.
            "combustion": (0.0, 1.2, False),
            "electric_boiler": (0.95, 1.05, True),
            "heat_pump": (1.0, 6.0, False),
        }
        if conversion in bounds:
            lower, upper, inclusive_lower = bounds[conversion]
            lower_valid = factor >= lower if inclusive_lower else factor > lower
            if not lower_valid or factor > upper:
                raise ValueError(
                    f"Implausible {conversion} delivered-heat factor {factor:.4g} "
                    f"for {dataset['name']!r} ({dataset['location']})."
                )
        return factor

    def convert_to_delivered_heat(
        self, array: xr.DataArray, layer: str
    ) -> xr.DataArray:
        """Convert all final-energy time series to delivered heat before mixing."""

        delivered = array.copy(deep=True)
        factor_log = []
        for technology in array.coords["variables"].values.tolist():
            metadata = self.heat_metadata.get(
                technology,
                {"energy_basis": "heat_output", "conversion": "none"},
            )
            if metadata["energy_basis"] == "heat_output":
                continue
            conversion = metadata.get("conversion", "none")
            for region in [region for region in self.regions if region != "World"]:
                raw = array.sel(variables=technology, region=region).fillna(0)
                if float(raw.max().values) <= 0:
                    continue
                suppliers, fallback = self._select_suppliers(technology, region)
                if not suppliers:
                    raise ValueError(
                        f"Positive IAM heat volume for {technology!r} in {region!r}, "
                        "but no inventory supplier is available."
                    )
                factor = sum(
                    self._supplier_conversion_factor(supplier, conversion)
                    * supplier.get("share", 1.0)
                    for supplier in suppliers
                )
                delivered.loc[dict(variables=technology, region=region)] = raw * factor
                factor_log.append(
                    {
                        "technology": technology,
                        "region": region,
                        "factor": float(factor),
                        "conversion": conversion,
                        "suppliers": [
                            (supplier["name"], supplier["location"])
                            for supplier in suppliers
                        ],
                        "fallback": fallback,
                    }
                )

        self.diagnostics.setdefault(layer, {})["conversion factors"] = factor_log
        self._record_volume_diagnostics(array, delivered, layer)
        return delivered

    def _record_volume_diagnostics(
        self, raw: xr.DataArray, delivered: xr.DataArray, layer: str
    ) -> None:
        raw_year = self._select_year(raw, self.year)
        delivered_year = self._select_year(delivered, self.year)
        raw_totals = raw_year.sum(dim="variables")
        totals = delivered_year.sum(dim="variables")
        records = []
        residual = delivered.attrs.get("residual", raw.attrs.get("residual", {}))
        for technology in raw.coords["variables"].values.tolist():
            for region in [region for region in self.regions if region != "World"]:
                raw_value = float(
                    raw_year.sel(variables=technology, region=region).values
                )
                delivered_value = float(
                    delivered_year.sel(variables=technology, region=region).values
                )
                total = float(totals.sel(region=region).values)
                raw_total = float(raw_totals.sel(region=region).values)
                records.append(
                    {
                        "technology": technology,
                        "region": region,
                        "raw IAM volume": raw_value,
                        "conversion factor": (
                            delivered_value / raw_value if raw_value > 0 else 1.0
                        ),
                        "delivered heat volume": delivered_value,
                        "raw share": raw_value / raw_total if raw_total > 0 else 0,
                        "normalized share": delivered_value / total if total > 0 else 0,
                        "residual": bool(residual.get(technology, False)),
                    }
                )
        self.diagnostics.setdefault(layer, {})["volumes"] = records

    def _secondary_fallback_array(self) -> xr.DataArray | None:
        arrays = [
            array.sum(dim="variables")
            for array in (
                self.iam_data.buildings_heat_end_use,
                self.iam_data.industrial_heat_end_use,
            )
            if array is not None
        ]
        if not arrays:
            return None
        volume = arrays[0]
        for other in arrays[1:]:
            volume, other = xr.align(volume, other, join="outer", fill_value=0)
            volume = volume + other
        volume = volume.expand_dims(variables=["heat, secondary, frozen legacy mix"])
        volume.attrs = {
            "unit": {"heat, secondary, frozen legacy mix": "EJ/yr"},
            "energy_basis": {"heat, secondary, frozen legacy mix": "heat_output"},
            "conversion": {"heat, secondary, frozen legacy mix": "none"},
            "residual": {"heat, secondary, frozen legacy mix": False},
        }
        self.diagnostics.setdefault("secondary_supply", {})["fallback"] = (
            "Frozen legacy district-heat composition; IAM supply detail unavailable."
        )
        return volume

    def _mapping_for_layer(self, array: xr.DataArray, layer: str) -> dict:
        mapping = {}
        for technology in array.coords["variables"].values.tolist():
            if technology == "heat, secondary, frozen legacy mix":
                mapping[technology] = self.create_frozen_legacy_suppliers(
                    "secondary_supply"
                )
                self.heat_techs[technology] = mapping[technology]
                continue
            metadata = self.heat_metadata[technology]
            supplier_type = metadata.get("supplier_type")
            if supplier_type == "frozen_legacy":
                mapping[technology] = self.create_frozen_legacy_suppliers(layer)
            elif supplier_type == "secondary_market":
                mapping[technology] = list(
                    ws.get_many(
                        self.database,
                        ws.equals("name", SECONDARY_MARKET["name"]),
                        ws.equals(
                            "reference product",
                            SECONDARY_MARKET["reference product"],
                        ),
                    )
                )
            else:
                mapping[technology] = self.heat_techs.get(technology, [])
            self.heat_techs[technology] = mapping[technology]
        return mapping

    def _exclude_negligible_unserved_heat(self, array, layer, mapping):
        """Reconcile negligible purchased heat without inventing a supplier.

        IAMs can report tiny end-use heat quantities where secondary supply is
        zero. Use the heat closure tolerance only for missing purchased-heat
        suppliers; retain supported quantities and reject material gaps.
        """
        year = min(max(self.year, array.year.values.min()), array.year.values.max())
        selected = self._select_year(array, year)
        totals = selected.sum(dim="variables")
        excluded = []
        for technology, activities in mapping.items():
            if (
                self.heat_metadata.get(technology, {}).get("supplier_type")
                != "secondary_market"
            ):
                continue
            locations = {activity["location"] for activity in activities}
            for region in (region for region in self.regions if region != "World"):
                if locations.intersection(
                    {region, "RoW", *self.iam_to_ecoinvent_loc[region]}
                ):
                    continue
                volume = float(selected.sel(variables=technology, region=region))
                if volume <= 0:
                    continue
                total = float(totals.sel(region=region))
                tolerance = max(ABSOLUTE_TOLERANCE, RELATIVE_TOLERANCE * total)
                if volume > tolerance:
                    raise ValueError(
                        f"Positive purchased heat for {technology!r} in {region!r}: "
                        f"{volume} exceeds closure tolerance {tolerance}, "
                        "but no regional secondary heat supplier is available."
                    )
                excluded.append(
                    {
                        "technology": technology,
                        "region": region,
                        "year": int(self.year),
                        "market volume": volume,
                        "regional total": total,
                        "tolerance": tolerance,
                    }
                )
        if not excluded:
            return array
        selected = selected.copy(deep=True)
        for record in excluded:
            selected.loc[
                dict(variables=record["technology"], region=record["region"])
            ] = 0.0
        self.diagnostics.setdefault(layer, {})["negligible unserved purchased heat"] = (
            excluded
        )
        # Market creation uses only the requested year; preserve interpolation
        # and clipping semantics while leaving the IAM time series untouched.
        return selected.expand_dims(year=[self.year])

    def create_heat_market(self, array: xr.DataArray, layer: str, market: dict) -> None:
        delivered = self.convert_to_delivered_heat(array, layer)
        market_volumes = delivered
        if self.system_model == "consequential":
            market_volumes = consequential_method(
                delivered,
                self.year,
                self.iam_data.system_model_args,
                f"heat {layer}",
            )

        mapping = self._mapping_for_layer(market_volumes, layer)
        market_volumes = self._exclude_negligible_unserved_heat(
            market_volumes, layer, mapping
        )
        before = {dataset.get("code") for dataset in self.database}
        self.process_and_add_markets(
            name=market["name"],
            reference_product=market["reference product"],
            unit="megajoule",
            mapping=mapping,
            production_volumes=market_volumes,
            system_model=self.system_model,
        )
        self.created_dataset_codes.update(
            dataset["code"]
            for dataset in self.database
            if dataset.get("code") not in before
        )

    def create_layered_heat_markets(self) -> None:
        secondary = self.iam_data.secondary_heat_supply
        if secondary is None and (
            self._has_positive_values(self.iam_data.buildings_heat_end_use)
            or self._has_positive_values(self.iam_data.industrial_heat_end_use)
        ):
            secondary = self._secondary_fallback_array()

        secondary_created = self._has_positive_values(secondary)
        if secondary_created:
            self.create_heat_market(secondary, "secondary_supply", SECONDARY_MARKET)
        else:
            print("No secondary heat supply scenario data available -- skipping")

        buildings_created = self._has_positive_values(
            self.iam_data.buildings_heat_end_use
        )
        if buildings_created:
            self.create_heat_market(
                self.iam_data.buildings_heat_end_use,
                "buildings_end_use",
                BUILDINGS_MARKET,
            )
            self.relink_heat_markets(BUILDING_LEGACY_INPUTS, BUILDINGS_MARKET)
        else:
            print("No buildings heat scenario data available -- skipping")

        industrial_created = self._has_positive_values(
            self.iam_data.industrial_heat_end_use
        )
        if industrial_created:
            self.create_heat_market(
                self.iam_data.industrial_heat_end_use,
                "industrial_end_use",
                INDUSTRIAL_MARKET,
            )
            self.relink_heat_markets(INDUSTRIAL_LEGACY_INPUTS, INDUSTRIAL_MARKET)
        elif secondary_created:
            # Supply-only IAMs (currently TIAM-UCL) update purchased/district
            # heat links but leave onsite building and industrial fuel use alone.
            self.relink_heat_markets(INDUSTRIAL_LEGACY_INPUTS, SECONDARY_MARKET)
        else:
            print("No industrial heat scenario data available -- skipping")

    def _target_location(self, dataset: dict, new_input: dict) -> str | None:
        region = (
            dataset["location"]
            if dataset["location"] in self.regions
            else self.ecoinvent_to_iam_loc.get(dataset["location"])
        )
        candidate = {
            "name": new_input["name"],
            "reference product": new_input["reference product"],
            "unit": "megajoule",
        }
        if region and self.is_in_index(candidate, region):
            return region
        if self.is_in_index(candidate, "World"):
            return "World"
        return None

    def relink_heat_markets(self, current_input: list, new_input: dict) -> None:
        """Rewrite legacy heat consumers, excluding every newly created dataset."""

        names = {item["name"] for item in current_input}
        products = {item["reference product"] for item in current_input}
        for dataset in self.database:
            if dataset.get("code") in self.created_dataset_codes:
                continue
            target_location = self._target_location(dataset, new_input)
            if target_location is None:
                continue
            changed = False
            for exchange in ws.technosphere(dataset):
                if (
                    exchange.get("name") not in names
                    or exchange.get("product") not in products
                ):
                    continue
                exchange["name"] = new_input["name"]
                exchange["product"] = new_input["reference product"]
                exchange["location"] = target_location
                exchange.pop("input", None)
                changed = True
            if changed:
                dataset["exchanges"] = self.summarize_market_exchanges(
                    dataset["exchanges"]
                )

    def assert_no_heat_cycles(self) -> None:
        """Reject direct or indirect links among generated heat datasets."""

        generated = [
            dataset
            for dataset in self.database
            if dataset.get("code") in self.created_dataset_codes
        ]
        keys = {
            (
                dataset["name"],
                dataset["reference product"],
                dataset["location"],
            ): dataset["code"]
            for dataset in generated
        }
        graph = {dataset["code"]: set() for dataset in generated}
        for dataset in generated:
            for exchange in ws.technosphere(dataset):
                target = keys.get(
                    (
                        exchange.get("name"),
                        exchange.get("product"),
                        exchange.get("location"),
                    )
                )
                if target:
                    graph[dataset["code"]].add(target)

        visiting, visited = set(), set()

        def visit(node):
            if node in visiting:
                raise ValueError(
                    "Circular dependency detected in generated heat markets."
                )
            if node in visited:
                return
            visiting.add(node)
            for child in graph[node]:
                visit(child)
            visiting.remove(node)
            visited.add(node)

        for node in graph:
            visit(node)

    def write_log(self, dataset, status="created"):
        """Record a structured heat provenance event."""

        record_change_event(self, dataset, status, sector="heat")
