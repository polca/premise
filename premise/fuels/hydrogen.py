import math

from ..core.logger import create_logger
from ..core.runtime_cache import load_yaml_cached
from .utils import (
    fetch_mapping,
    adjust_electrolysis_electricity_requirement,
)
from .config import HYDROGEN_SOURCES
from ..core.transformation import ws
from ..core.utils import rescale_exchange
from ..iam.data_collection import select_iam_inputs
from ..inventory.activity_maps import FUELS_TECHS
from ..inventory.infrastructure import (
    equipment_exchanges,
    paired_equipment_exchanges,
    utilization_config,
)
from ..reporting.provenance import record_change_event

hydrogen_parameters = fetch_mapping(HYDROGEN_SOURCES)
logger = create_logger("fuel")


class HydrogenMixin:
    def update_reformer_infrastructure(self):
        """Apply REMIND utilization to the documented SMR and ATR plant basis."""
        settings = utilization_config(self.model, "thermal_hydrogen")
        if not settings:
            return

        fuel_mapping = load_yaml_cached(FUELS_TECHS)
        for dataset in self.database:
            technology = self.rev_fuel_map.get(dataset["name"])
            route = settings["routes"].get(technology)
            if route is None or dataset["unit"] != "kilogram":
                continue
            if not dataset["reference product"].startswith(settings["reference_product"]):
                continue

            location = dataset["location"]
            region = (
                location if location in self.iam_data.regions
                else self.ecoinvent_to_iam_loc.get(location)
            )
            variables = {
                fuel_mapping[technology]["iam_aliases"][self.model]: "EJ/yr",
                route["capacity_variable"]: "GW",
                route["lifetime_variable"]: "years",
            }
            audit = {
                "scenario": self.scenario, "year": self.year, "IAM region": region,
                "technology": technology,
                "variables and units": variables,
            }
            dataset.setdefault("log parameters", {})["thermal hydrogen infrastructure"] = audit
            inputs, unavailable = select_iam_inputs(
                self.iam_data.data, variables, region, self.year
            )
            if unavailable:
                audit["skipped"] = "missing IAM inputs or incompatible units"
                audit["unavailable variables"] = unavailable
                continue
            output, capacity, lifetime = inputs.values()
            if min(output, capacity, lifetime) <= 0:
                audit["skipped"] = "nonpositive output, capacity or lifetime"
                continue

            reference = settings["references"].get(route.get("reference"))
            equipment = equipment_exchanges(dataset, reference["equipment"]) if reference else []
            if len(equipment) != 1 or equipment[0]["amount"] <= 0:
                audit["skipped"] = "no verified reference load and lifetime for the factory inventory"
                continue
            raw_load_factor = output / (capacity * 0.031536)
            if not math.isfinite(raw_load_factor) or raw_load_factor <= 0:
                audit["skipped"] = "nonpositive or nonfinite load factor"
                continue
            load_factor = min(raw_load_factor, 1.0)
            if raw_load_factor > 1:
                logger.warning("Capping reformer load factor %.6g in %s at 100%%.", raw_load_factor, region)
            hours = 8760 * load_factor * lifetime
            reference_output_per_hour = reference["capacity_kw"] * 3.6 / reference["hydrogen_lhv_mj_per_kg"]
            reference_hours = reference["life_years"] * reference["annual_hydrogen_kg"] / reference_output_per_hour
            equipment.extend(
                paired_equipment_exchanges(
                    dataset, reference.get("paired_equipment"), equipment[0]["amount"]
                )
            )
            records = []
            for exchange in equipment:
                old_amount = exchange["amount"]
                rescale_exchange(exchange, reference_hours / hours, remove_uncertainty=False)
                records.append({
                    "provider": exchange["name"],
                    "old amount": old_amount,
                    "new amount": exchange["amount"],
                })
            audit.update({
                "IAM hydrogen output (EJ/yr)": output,
                "IAM hydrogen capacity (GW)": capacity,
                "reference hydrogen output capacity (kW)": reference["capacity_kw"],
                "reference lifetime operating hours": reference_hours,
                "lifetime (years)": lifetime,
                "raw load factor": raw_load_factor,
                "load factor": load_factor,
                "formula": "old amount × reference lifetime operating hours / IAM lifetime operating hours",
                "exchanges": records,
            })
            dataset["comment"] = (
                f"{dataset.get('comment', '')}\n"
                f"Premise uses REMIND {self.scenario}, {region}, {self.year}. "
                f"Reformer construction is allocated over {lifetime:g} years "
                f"at {load_factor:.2%} utilization."
            ).strip()

    def update_electrolyzer_infrastructure(self):
        """Allocate PEM equipment over REMIND lifetime hydrogen output."""
        settings = utilization_config(self.model, "electrolysis")
        if not settings:
            return

        technology = settings["technology"]
        fuel_mapping = load_yaml_cached(FUELS_TECHS)
        variables = {
            fuel_mapping[technology]["iam_aliases"][self.model]: "EJ/yr",
            settings["capacity_variable"]: "GW",
            settings["lifetime_variable"]: "years",
        }
        for dataset in self.database:
            if (
                self.rev_fuel_map.get(dataset["name"]) != technology
                or dataset["unit"] != "kilogram"
                or not dataset["reference product"].startswith(settings["reference_product"])
            ):
                continue

            location = dataset["location"]
            region = (
                location if location in self.iam_data.regions
                else self.ecoinvent_to_iam_loc.get(location)
            )
            audit = {
                "scenario": self.scenario,
                "technology": technology,
                "year": self.year,
                "IAM region": region,
                "variables and units": variables,
            }
            dataset.setdefault("log parameters", {})["PEM infrastructure"] = audit
            inputs, unavailable = select_iam_inputs(
                self.iam_data.data, variables, region, self.year
            )
            if unavailable:
                audit["skipped"] = "missing IAM inputs or incompatible units"
                audit["unavailable variables"] = unavailable
                continue

            produced_ej, capacity_gw, lifetime = inputs.values()
            if min(produced_ej, capacity_gw, lifetime) <= 0:
                audit["skipped"] = "nonpositive hydrogen output, capacity or lifetime"
                continue
            # 1 GW for 8,760 hours yields 0.031536 EJ.
            raw_load_factor = produced_ej / (capacity_gw * 0.031536)
            if not math.isfinite(raw_load_factor) or raw_load_factor <= 0:
                audit["skipped"] = "nonpositive or nonfinite load factor"
                continue
            load_factor = min(raw_load_factor, 1.0)
            if raw_load_factor > 1:
                logger.warning(
                    "Capping PEM load factor %.6g in %s at 100%%.",
                    raw_load_factor,
                    region,
                )

            product = dataset["reference product"]
            output = sum(
                exchange["amount"] for exchange in ws.production(dataset)
                if exchange.get("product", product) == product
                and exchange["unit"] == "kilogram"
            )
            electricity = sum(
                exchange["amount"] for exchange in ws.technosphere(dataset)
                if exchange["unit"] == "kilowatt hour"
                and (exchange.get("product") or "").startswith(settings["electricity_product_prefix"])
            )
            equipment = {
                role: equipment_exchanges(dataset, specification)
                for role, specification in settings["equipment"].items()
            }
            if (
                output <= 0
                or electricity <= 0
                or any(
                    len(exchanges) != settings["equipment"][role]["count"]
                    or sum(exchange["amount"] > 0 for exchange in exchanges) != 1
                    or sum(exchange["amount"] < 0 for exchange in exchanges) != 1
                    for role, exchanges in equipment.items()
                )
            ):
                audit["skipped"] = "missing reference production, electricity or rated PEM equipment"
                continue

            operating_hours = 8760 * load_factor * lifetime
            output_per_hour = settings["reference_capacity_kw"] * output / electricity
            lifetime_output = operating_hours * output_per_hour
            stack_count = math.ceil(operating_hours / settings["stack_operating_hours"])
            records = []
            for role, exchanges in equipment.items():
                installations = stack_count if role == "stack" else 1
                for exchange in exchanges:
                    old_amount = exchange["amount"]
                    factor = output * installations / (lifetime_output * abs(old_amount))
                    rescale_exchange(exchange, factor, remove_uncertainty=False)
                    records.append({
                        "provider": exchange["name"],
                        "role": role,
                        "old amount": old_amount,
                        "new amount": exchange["amount"],
                    })

            audit.update({
                "IAM hydrogen output (EJ/yr)": produced_ej,
                "IAM hydrogen capacity (GW)": capacity_gw,
                "lifetime (years)": lifetime,
                "reference electrical capacity (kW)": settings["reference_capacity_kw"],
                "electricity input (kWh/kg hydrogen)": electricity / output,
                "reference hydrogen output (kg/hour)": output_per_hour,
                "stack rating (operating hours)": settings["stack_operating_hours"],
                "lifetime hydrogen output (kg)": lifetime_output,
                "installed stacks": stack_count,
                "raw load factor": raw_load_factor,
                "load factor": load_factor,
                "formula": "reference output × installations / (output per hour × 8,760 × load factor × lifetime)",
                "exchanges": records,
            })
            dataset["comment"] = (
                f"{dataset.get('comment', '')}\n"
                f"Premise uses REMIND {self.scenario}, {region}, {self.year}. "
                f"Electrolyzer infrastructure is allocated over {lifetime:g} "
                f"years at {load_factor:.2%} utilization with {stack_count} stacks."
            ).strip()

    def generate_hydrogen_activities(self):

        self._regionalize_hydrogen_activities()
        self._generate_supporting_hydrogen_datasets()

    def _regionalize_hydrogen_activities(self):

        hydrogen_map = {
            k: v for k, v in self.fuel_map.items() if k.startswith("hydrogen")
        }

        self.process_and_add_activities(
            mapping=hydrogen_map,
            production_volumes=self.iam_data.production_volumes,
            efficiency_adjustment_fn=self._adjust_hydrogen_efficiency,
        )

        # Create markets for hydrogen
        self.process_and_add_fuel_markets(
            reference_fuel="hydrogen",
            name="market for hydrogen, gaseous, low pressure",
            reference_product="hydrogen, gaseous, low pressure",
            unit="kilogram",
            mapping={
                k: v for k, v in self.fuel_map.items() if k.startswith("hydrogen")
            },
            system_model=self.system_model,
            production_volumes=self.iam_data.production_volumes,
            additional_exchanges_fn=self._add_transport_to_hydrogen_datasets,
            flip_treatment_supplier_sign=True,
        )

        # Normalize imported market-average recipes before they are copied by
        # synthetic-fuel regionalization. Adopt the generated market's 30-bar
        # pipeline boundary only for these recipes; geographic relinking resolves
        # their regional suppliers while preserving quantities and uncertainty.
        target = {
            "name": "market for hydrogen, gaseous, low pressure",
            "reference product": "hydrogen, gaseous, low pressure",
            "unit": "kilogram",
        }
        if not any(self.is_in_index(target, region) for region in self.regions):
            return

        source_markets = {
            ("market for hydrogen, liquid", "hydrogen, liquid"),
            ("market for hydrogen, gaseous", "hydrogen, gaseous"),
            (
                "market for hydrogen, gaseous, medium pressure, merchant",
                "hydrogen, gaseous, medium pressure, merchant",
            ),
        }
        for dataset in self.database:
            if "market-average hydrogen" not in dataset["name"].casefold():
                continue

            changed_inputs = []
            for exchange in dataset["exchanges"]:
                source = (
                    exchange.get("name"),
                    exchange.get("reference product", exchange.get("product")),
                )
                if (
                    exchange["type"] != "technosphere"
                    or exchange["unit"] != "kilogram"
                    or source not in source_markets
                ):
                    continue

                changed_inputs.append(
                    {
                        "name": source[0],
                        "product": source[1],
                        "location": exchange["location"],
                        "amount": exchange["amount"],
                    }
                )
                exchange["name"] = target["name"]
                exchange["product"] = target["reference product"]
                if "reference product" in exchange:
                    exchange["reference product"] = target["reference product"]
                exchange.pop("input", None)

            if changed_inputs:
                record_change_event(
                    self,
                    dataset,
                    sector="fuels",
                    reason_code="fuels.market_average_hydrogen",
                    explanation=(
                        "Market-average hydrogen follows the regional IAM mix "
                        "at the generated market's 30-bar pipeline-delivery "
                        "boundary. Hydrogen quantities and existing process "
                        "energy are retained; this replaces the static native "
                        "merchant-supply boundary."
                    ),
                    computed_target_values={
                        "source hydrogen inputs": changed_inputs,
                        "target hydrogen market": target,
                    },
                )

    def _adjust_hydrogen_efficiency(self, dataset, technology):
        """
        Adjust the efficiency of hydrogen production datasets based on the technology.
        """
        params = hydrogen_parameters.get(technology)
        if not params:
            print("Could not find efficiency parameters for technology:", technology)
            return

        feedstock_name = params["feedstock name"]
        feedstock_unit = params["feedstock unit"]
        efficiency = params.get("efficiency")
        floor_value = params.get("floor value")

        initial_energy_use = sum(
            exc["amount"]
            for exc in dataset["exchanges"]
            if exc["unit"] == feedstock_unit
            and feedstock_name in exc["name"]
            and exc["type"] != "production"
        )
        dataset.setdefault("log parameters", {})[
            "initial energy input for hydrogen production"
        ] = initial_energy_use

        new_energy_use = None
        min_energy_use = None
        max_energy_use = None

        if technology in self.fuel_efficiencies.variables.values.tolist():
            scaling_factor = 1 / self.find_iam_efficiency_change(
                data=self.fuel_efficiencies,
                variable=technology,
                location=dataset["location"],
            )
            new_energy_use = max(scaling_factor * initial_energy_use, floor_value)
        elif "electrolysis" in technology:
            new_energy_use, min_energy_use, max_energy_use = (
                adjust_electrolysis_electricity_requirement(self.year, efficiency)
            )
            scaling_factor = (
                new_energy_use / initial_energy_use if initial_energy_use else 1
            )
        else:
            scaling_factor = 1

        if scaling_factor == 1:
            return

        for exc in ws.technosphere(
            dataset,
            ws.contains("name", feedstock_name),
            ws.equals("unit", feedstock_unit),
        ):
            exc["amount"] *= scaling_factor
            exc["uncertainty type"] = 5
            exc["loc"] = exc["amount"]
            if min_energy_use:
                exc["minimum"] = exc["amount"] * (min_energy_use / new_energy_use)
            else:
                exc["minimum"] = exc["loc"] * 0.9
            if max_energy_use:
                exc["maximum"] = exc["amount"] * (max_energy_use / new_energy_use)
            else:
                exc["maximum"] = exc["loc"] * 1.1

        dataset["log parameters"][
            "new energy input for hydrogen production"
        ] = new_energy_use

    def _generate_supporting_hydrogen_datasets(self):
        keywords = [
            "hydrogen supply, distributed by pipeline",
        ]

        hydrogen_distribution_map = {
            k: [ws.get_one(self.database, ws.contains("name", k))] for k in keywords
        }

        self.process_and_add_activities(
            mapping=hydrogen_distribution_map,
        )

    def _add_transport_to_hydrogen_datasets(self, dataset):

        dataset["exchanges"].append(
            {
                "name": "hydrogen supply, distributed by pipeline",
                "product": "hydrogen, gaseous, from pipeline",
                "location": dataset["location"],
                "unit": "kilogram",
                "type": "technosphere",
                "uncertainty type": 0,
                "amount": 1,
            }
        )
