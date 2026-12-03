from .utils import (
    fetch_mapping,
    adjust_electrolysis_electricity_requirement,
)
from .config import HYDROGEN_SOURCES
from ..core.transformation import ws
from ..core.utils import strip_generated_uvek_suffix
from ..reporting.provenance import record_change_event

hydrogen_parameters = fetch_mapping(HYDROGEN_SOURCES)


class HydrogenMixin:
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

        # Bind market-average hydrogen purchases before their consumers are
        # copied. Geographic relinking resolves the relevant scenario region.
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
        native_delivery = "Hydrogen supply, distributed by pipeline, produced by Steam Methane Reforming using natural gas from Switzerland"
        for dataset in self.database:
            if "market-average hydrogen" in dataset["name"].casefold():
                sources = source_markets
            elif (
                dataset["name"] == "preheating of hydrogen"
                and dataset["reference product"] == "hydrogen, hot"
                and dataset["unit"] == "kilogram"
            ):
                sources = {(native_delivery, native_delivery)}
            else:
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
                    or source not in sources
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

    def _link_hydrogen_grid(self, dataset, exchange):
        """Match a reviewed grid input to the scenario market at the same voltage."""
        region = dataset["location"]
        target = {
            "name": f"market group for {exchange['product']}",
            "product": exchange["product"],
            "location": region,
            "unit": exchange["unit"],
        }
        if region not in self.regions or not self.is_in_index(target):
            return

        exchange.update(target)
        exchange.pop("input", None)
        record_change_event(
            self,
            dataset,
            sector="fuels",
            reason_code="fuels.regional_electrolysis_grid",
            explanation="Grid-powered electrolysis buys low-voltage electricity from its scenario region.",
            computed_target_values={"electricity market": target},
        )

    def _adjust_hydrogen_efficiency(self, dataset, technology):
        """
        Adjust the efficiency of hydrogen production datasets based on the technology.
        """
        params = hydrogen_parameters.get(technology)
        if not params:
            print("Could not find efficiency parameters for technology:", technology)
            return

        if source := params.get("regional electricity input"):
            source_fields = {
                key: value for key, value in source.items() if key != "name"
            }
            for exchange in ws.technosphere(dataset):
                if strip_generated_uvek_suffix(exchange["name"]) == source[
                    "name"
                ] and all(
                    exchange.get(key) == value for key, value in source_fields.items()
                ):
                    self._link_hydrogen_grid(dataset, exchange)

        feedstock_name = params["feedstock name"]
        feedstock_unit = params["feedstock unit"]
        feedstocks = [(feedstock_name, feedstock_unit, 1)] + [
            (entry["name"], entry["unit"], entry["conversion factor"])
            for entry in params.get("additional feedstocks", ())
        ]

        def feedstock_factor(exchange):
            return next(
                (
                    factor
                    for name, unit, factor in feedstocks
                    if exchange["unit"] == unit
                    and name.casefold() in exchange["name"].casefold()
                ),
                0,
            )

        efficiency = params.get("efficiency")
        floor_value = params.get("floor value")

        initial_energy_use = sum(
            exc["amount"] * feedstock_factor(exc)
            for exc in dataset["exchanges"]
            if exc["type"] != "production"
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
            scaling_factor = (
                new_energy_use / initial_energy_use if initial_energy_use else 1
            )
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
            lambda exc: feedstock_factor(exc) > 0,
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
