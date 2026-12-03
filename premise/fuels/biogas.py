from .carbon import is_vehicle_fuel_consumer, reclassify_fuel_co2
from .properties import CNG_ENERGY_MJ_PER_KG
from .utils import fetch_mapping
from .config import METHANE_SOURCES
from ..core.transformation import ws
from ..core.utils import rescale_exchange
from ..inventory.activity_maps import FUELS_TECHS, get_mapping

from collections import defaultdict
import math


class BiogasMixin:
    def generate_biogas_activities(self):
        """
        Generate region-specific biogas datasets from methane source mappings.
        """
        fuel_activities = fetch_mapping(METHANE_SOURCES)
        fuel_activities = {
            role: [
                row
                for row in rows
                if not row.get("requires_iam_array")
                or (
                    getattr(self.iam_data, row["requires_iam_array"], None) is not None
                    and float(getattr(self.iam_data, row["requires_iam_array"]).sum())
                    > 0
                )
            ]
            for role, rows in fuel_activities.items()
        }

        methane_map = {
            k: list(
                ws.get_many(
                    self.database,
                    ws.either(*[ws.equals("name", x["name"]) for x in v]),
                    ws.either(
                        *[
                            ws.equals("reference product", x["reference product"])
                            for x in v
                        ]
                    ),
                )
            )
            for k, v in fuel_activities.items()
            if k in self.fuel_map and v
        }

        natural_gas_blend = getattr(self.iam_data, "natural_gas_blend", None)
        if methane_map:
            self.process_and_add_activities(
                mapping=methane_map, production_volumes=self.iam_data.production_volumes
            )
            self.fuel_map = self.mapping.generate_fuel_map(for_markets=True)
        elif getattr(self, "family", "ecoinvent") != "uvek":
            return

        # Create markets for natural gas and biogas.
        if natural_gas_blend is not None:
            blend_variables = set(natural_gas_blend.coords["variables"].values)
            mapping = {
                k: v
                for k, v in self.fuel_map.items()
                if any(k.startswith(x) for x in ["natural gas", "methane"])
                and k in blend_variables
                and natural_gas_blend.sel(variables=k).sum() > 0
            }
            supplier_units = {}
            if "natural gas" in mapping and not mapping["natural gas"]:
                handovers = get_mapping(
                    FUELS_TECHS,
                    var=f"{getattr(self, 'family', 'ecoinvent')}_market_handovers",
                )
                source = next(
                    (
                        entry["source"]
                        for entry in handovers.get("natural gas", ())
                        if entry.get("use_if_market_supplier_missing")
                    ),
                    None,
                )
                if source:
                    suppliers = [
                        ds
                        for ds in self.database
                        if ds.get("premise preserved fuel supply", {}).get("source")
                        == {**source, "location": ds["location"]}
                    ]
                    if suppliers:
                        mapping["natural gas"] = suppliers
                        self.fuel_map["natural gas"] = suppliers
                        supplier_units["natural gas"] = source["unit"]
            if mapping:
                for market_name in [
                    "market for natural gas, high pressure",
                    "market group for natural gas, high pressure",
                    "market for natural gas, low pressure",
                ]:
                    self.process_and_add_fuel_markets(
                        reference_fuel="natural gas",
                        supplier_units=supplier_units,
                        name=market_name,
                        reference_product=market_name.replace(
                            "market for ", ""
                        ).replace("market group for ", ""),
                        unit="cubic meter",
                        mapping=mapping,
                        system_model=self.system_model,
                        production_volumes=self.iam_data.production_volumes,
                        technology_shares=natural_gas_blend,
                        flip_treatment_supplier_sign=True,
                        blacklist={
                            "consequential": [
                                "methane, from biomass",
                            ]
                        },
                    )

                zero_production_regions = ()
                if getattr(self, "family", "ecoinvent") == "uvek":
                    regional_output, _, _ = (
                        self.get_technology_and_regional_production_shares(
                            self.iam_data.production_volumes, mapping
                        )
                    )
                    if regional_output is not None:
                        # A reported zero stays zero when another gas type has
                        # no reported value. Fully missing regions stay missing.
                        totals = regional_output.sum(dim="variables", min_count=1)
                        zero_production_regions = set(
                            totals.where(totals == 0, drop=True).region.values
                        )
                self.regionalize_vehicle_grade_gas(zero_production_regions)

                self.update_carbon_dioxide_emissions()

    def regionalize_vehicle_grade_gas(self, zero_production_regions=()):
        """Regionalize delivery and compression while retaining native coefficients."""
        family = getattr(self, "family", "ecoinvent")
        declarations = get_mapping(FUELS_TECHS, f"{family}_vehicle_gas_suppliers")
        low_pressure = get_mapping(FUELS_TECHS, f"{family}_low_pressure_gas_suppliers")
        # Converted helpers can retain these identities in any background.
        entries = [
            {
                "name": name,
                "reference product": "natural gas, medium pressure, vehicle grade",
                "unit": "kilogram",
            }
            for name in (
                "natural gas production, medium pressure, vehicle grade",
                "market for natural gas, medium pressure, vehicle grade",
            )
        ] + [
            entry
            for group in (declarations, low_pressure)
            for rows in group.values()
            for entry in rows
        ]
        for entry in entries:
            name, product, unit = (
                entry[field] for field in ("name", "reference product", "unit")
            )
            activities = list(
                ws.get_many(
                    self.database,
                    ws.equals("name", name),
                    ws.equals("reference product", product),
                    ws.equals("unit", unit),
                )
            )
            if not activities:
                continue

            replacement = entry.get("upstream replacement")

            def replace_upstream(dataset, technology):
                if not replacement:
                    return
                source, target = replacement["source"], replacement["target"]
                factor = float(replacement["conversion_factor"])
                region = dataset["location"]
                market_region = region
                if region in zero_production_regions and not self.is_in_index(
                    target, region
                ):
                    market_region = "World"
                matches = [
                    e
                    for e in ws.technosphere(dataset)
                    if all(e.get(k) == v for k, v in source.items())
                ]
                if (
                    not matches
                    or not math.isfinite(factor)
                    or factor <= 0
                    or any(
                        not math.isfinite(e["amount"]) or e["amount"] <= 0
                        for e in matches
                    )
                    or not self.is_in_index(target, market_region)
                ):
                    raise ValueError(
                        f"Missing or invalid reviewed gas delivery upstream replacement: {name!r}, {dataset['location']!r}; "
                        f"matched inputs={len(matches)}, target installed={self.is_in_index(target, market_region)}."
                    )
                for exchange in matches:
                    # Geographic relinking can split one purchase among several
                    # providers. Keep those distinct contributions auditable
                    # when the reviewed replacement gives them one provider.
                    original_supplier = tuple(
                        exchange.get(field) for field in ("name", "product", "location")
                    )
                    exchange["comment"] = (
                        exchange.get("comment", "")
                        + f"\nUpstream supplier before reviewed replacement: {original_supplier!r}."
                    )
                    rescale_exchange(exchange, factor, remove_uncertainty=False)
                    exchange.update(target)
                    exchange["location"] = market_region
                    exchange.pop("input", None)
                metadata = (
                    "premise vehicle gas delivery"
                    if unit == "kilogram"
                    else "premise gas delivery"
                )
                dataset[metadata] = {
                    "upstream replacement": replacement,
                    "limitations": [
                        *entry["limitations"],
                        *(
                            [
                                "The IAM reports no positive regional gas production. Use the existing production-weighted World market for the gas that vehicles still consume."
                            ]
                            if market_region != region
                            else []
                        ),
                    ],
                }

            market = (
                "vehicle-grade natural gas"
                if unit == "kilogram"
                else "low-pressure natural gas"
            )
            kwargs = {"mapping": {market: activities}}
            if replacement:
                # Validate native coefficients before the shared geographic
                # relinker runs (which requires finite input quantities).
                for dataset in activities:
                    if not dataset.get("regionalized") and not dataset.get("emptied"):
                        replace_upstream_input = [
                            e
                            for e in ws.technosphere(dataset)
                            if all(
                                e.get(k) == v for k, v in replacement["source"].items()
                            )
                        ]
                        if not replace_upstream_input or any(
                            not math.isfinite(e["amount"]) or e["amount"] <= 0
                            for e in replace_upstream_input
                        ):
                            raise ValueError(
                                f"Missing or invalid reviewed gas delivery upstream replacement: {name!r}"
                            )
                kwargs["efficiency_adjustment_fn"] = replace_upstream
            self.process_and_add_activities(**kwargs)

            # Original geographic activities only forward the same product.
            # Use one reference unit from their IAM replacement, including World. The
            # generic helper otherwise spreads World forwarding over non-World
            # regions with weights that also include World in the denominator.
            for dataset in activities:
                if not dataset.get("emptied", False):
                    continue
                location = self.ecoinvent_to_iam_loc.get(dataset["location"], "World")
                if not self.is_in_index(dataset, location):
                    location = "World"
                if self.is_in_index(dataset, location):
                    dataset["exchanges"] = list(ws.production(dataset)) + [
                        {
                            "name": name,
                            "product": product,
                            "location": location,
                            "unit": unit,
                            "type": "technosphere",
                            "amount": 1.0,
                            "uncertainty type": 0,
                        }
                    ]

    def update_carbon_dioxide_emissions(self):
        """
        Update carbon dioxide emissions for biogas datasets.
        """
        # Filter only relevant fuels
        filtered_mapping = {
            k: v
            for k, v in self.fuel_map.items()
            if k.startswith(("natural gas", "methane"))
        }

        _, tech_shares, region_weights = (
            self.get_technology_and_regional_production_shares(
                production_volumes=self.iam_data.production_volumes,
                mapping=filtered_mapping,
            )
        )

        # Build nested fuel share dictionary
        fuel_shares = defaultdict(dict)
        for (fuel, region), value in tech_shares.items():
            fuel_shares[region][fuel] = float(value)

        fuel_shares = {k: v for k, v in fuel_shares.items() if sum(v.values()) > 0}

        # Compute global weighted mix
        world_mix = defaultdict(float)
        total_weight = 0.0
        for region, fuels in fuel_shares.items():
            weight = region_weights.get(region)
            if weight:
                total_weight += weight
                for fuel, share in fuels.items():
                    world_mix[fuel] += share * weight

        # Normalize global mix
        fuel_shares["World"] = {
            fuel: value / total_weight
            for fuel, value in world_mix.items()
            if total_weight > 0
        }

        # Relevant natural gas market names
        gas_names = {
            "market for natural gas, high pressure",
            "market group for natural gas, high pressure",
            "market for natural gas, low pressure",
        }
        vehicle_gas_name = "market for natural gas, medium pressure, vehicle grade"
        consumer_gas_names = gas_names | {vehicle_gas_name}

        # Low-pressure delivery passes the gas through to a separate burner.
        gas_providers = gas_names | {"Natural gas, low pressure, at consumer"}
        datasets = ws.get_many(
            self.database,
            ws.exclude(ws.either(*[ws.equals("name", name) for name in gas_providers])),
        )

        for ds in datasets:
            # Sum relevant technosphere exchanges and remap locations
            sum_ng = 0
            non_fossil_ng = 0
            for exc in ws.technosphere(
                ds, ws.either(*[ws.equals("name", name) for name in consumer_gas_names])
            ):

                if ds["location"] in self.regions:
                    new_loc = ds["location"]
                else:
                    new_loc = self.ecoinvent_to_iam_loc.get(ds["location"], "World")

                if self.is_in_index(exc, new_loc):
                    exc["location"] = new_loc
                    if exc["amount"] <= 0:
                        continue
                    if exc.get("unit") == "cubic meter":
                        co2 = exc["amount"] * 2.12
                    elif (
                        exc["name"] == vehicle_gas_name
                        and exc.get("unit") == "kilogram"
                    ):
                        # Same reference energy and carbon factor as car_energy.
                        co2 = exc["amount"] * CNG_ENERGY_MJ_PER_KG * 0.06
                    else:
                        continue
                    mix_loc = exc["location"]
                    mix_loc = (
                        mix_loc
                        if mix_loc in fuel_shares
                        else self.ecoinvent_to_iam_loc.get(mix_loc, "World")
                    )
                    mix = fuel_shares.get(mix_loc, {})
                    if not mix:
                        continue
                    share = 1 - sum(
                        mix.get(k, 0.0) for k in ("natural gas", "methane, from coal")
                    ) / sum(mix.values())
                    sum_ng += co2
                    non_fossil_ng += co2 * min(1.0, max(0.0, share))

            if sum_ng == 0 or is_vehicle_fuel_consumer(ds):
                continue

            reclassify_fuel_co2(
                ds,
                sum_ng,
                non_fossil_ng / sum_ng,
                self.biosphere_flows,
                "natural gas",
            )
