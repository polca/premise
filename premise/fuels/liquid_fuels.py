from .carbon import is_vehicle_fuel_consumer, reclassify_fuel_co2
from collections import defaultdict
from uuid import uuid4

from ..core.filesystem_constants import VARIABLES_DIR
from ..core.transformation import ws
from .config import (
    LIQUID_FUEL_SOURCES,
    REGION_BIODIESEL_FEEDSTOCK_MAP,
    REGION_BIOETHANOL_FEEDSTOCK_MAP,
    REGION_CLIMATE_MAP,
)
from .utils import fetch_mapping, get_crops_properties
from .properties import activity_key


class SyntheticFuelsMixin:
    def _cover_uvek_lpg_markets(self, mapping):
        role = "liquefied petroleum gas"
        if getattr(self, "family", "ecoinvent") != "uvek" or role not in mapping:
            return
        suppliers = mapping[role]
        locations = {supplier["location"] for supplier in suppliers}
        _, shares, _ = self.get_technology_and_regional_production_shares(
            self.iam_data.lpg_blend, mapping
        )
        regions = [
            region
            for region in self.regions
            if shares.get((role, region), 0) > 0
            and region not in locations
            and not locations.intersection(self.iam_to_ecoinvent_loc[region])
        ]
        if not regions:
            return
        refinery = ws.get_one(
            suppliers,
            ws.equals("name", "Propane, butane, at refinery"),
            ws.equals("reference product", "Propane, butane, at refinery"),
            ws.equals("unit", "kilogram"),
            ws.equals("location", "RER"),
        )
        copies = list(
            self.fetch_proxies(
                [refinery], regions=regions, relink=False, unlist=False
            ).values()
        )
        for activity in copies:
            activity["comment"] = (
                f"{activity.get('comment', '')}\nEuropean UVEK refinery proxy for the region's fossil LPG role. "
                "The original refinery inputs and allocation are retained. Regional refinery operation and delivery are unspecified."
            )
        self.add_to_index(copies)
        self.database.extend(copies)
        mapping[role] = [*suppliers, *copies]

    def _add_uvek_grass_methanol(self):
        if getattr(self, "family", "ecoinvent") != "uvek":
            return
        role = "methanol, from grass"
        blend = getattr(self.iam_data, "petrol_blend", None)
        if (
            blend is None
            or role not in blend.variables.values
            or self.fuel_map.get(role)
        ):
            return
        if not bool((blend.sel(variables=role).interp(year=self.year) > 0).any()):
            return

        recipe = fetch_mapping(VARIABLES_DIR / "fuels.yaml")[role][
            "uvek_switchgrass_recipe"
        ]
        grass = 1 / recipe["dry_feedstock_yield"]
        water = grass * recipe["evaporation_per_dry_kg"]
        freight = (
            grass
            * recipe["haul_km"]
            / (1000 * (1 - recipe["delivered_moisture_fraction"]))
        )
        vented_co2 = grass * recipe["feedstock_co2_per_dry_kg"] - 44.01 / 32.04
        grid_region = self.geo.ecoinvent_to_iam_location("CH")
        inputs = (
            ("Grass from meadow intensive IP, at field", "kilogram", "CH", grass),
            ("Tap water, at user", "kilogram", "CH", water),
            (
                "market group for electricity, medium voltage",
                "kilowatt hour",
                grid_region,
                recipe["electricity_kwh"],
            ),
            (
                "Limestone, milled, loose, at plant",
                "kilogram",
                "CH",
                recipe["milled_limestone_kg"],
            ),
            (
                "Transport, freight, lorry, 16t-32t gross weight, fleet average",
                "ton kilometer",
                "CH",
                freight,
            ),
        )
        exchanges = []
        for name, unit, location, amount in inputs:
            product = (
                "electricity, medium voltage"
                if location == grid_region and unit == "kilowatt hour"
                else name
            )
            suppliers = list(
                ws.get_many(
                    self.database,
                    ws.equals("name", name),
                    ws.equals("reference product", product),
                    ws.equals("location", location),
                    ws.equals("unit", unit),
                )
            )
            if len(suppliers) != 1:
                raise ValueError(
                    f"Expected one UVEK grass methanol input {name!r} in {location} ({unit}), found {len(suppliers)}."
                )
            supplier = suppliers[0]
            exchanges.append(
                {
                    "type": "technosphere",
                    "name": name,
                    "product": product,
                    "unit": unit,
                    "amount": amount,
                    "location": location,
                    "input": (supplier["database"], supplier["code"]),
                }
            )
        co2 = "Carbon dioxide, non-fossil"
        categories = ("air", "unspecified")
        exchanges.append(
            {
                "type": "biosphere",
                "name": co2,
                "unit": "kilogram",
                "amount": vented_co2,
                "categories": categories,
                "input": (
                    "biosphere3",
                    self.biosphere_flows[(co2, *categories, "kilogram")],
                ),
            }
        )
        name = "Methanol production, from field-cured grass"
        exchanges.append(
            {
                "type": "production",
                "name": name,
                "product": role,
                "unit": "kilogram",
                "location": "CH",
                "amount": 1,
            }
        )
        plant = {
            "name": name,
            "reference product": role,
            "location": "CH",
            "unit": "kilogram",
            "database": "",
            "code": uuid4().hex,
            "exchanges": exchanges,
            "comment": recipe["limitations"]
            + " Sources: "
            + ", ".join(recipe["evidence"]),
        }
        self.database.append(plant)
        self.add_to_index(plant)
        self.fuel_map[role] = [plant]

    def _filter_biodiesel_feedstocks(self) -> None:
        if "biodiesel, from oil crops" not in self.fuel_map:
            return

        region_to_climate = fetch_mapping(REGION_CLIMATE_MAP).get(self.model, {})
        region_to_feedstock = fetch_mapping(REGION_BIODIESEL_FEEDSTOCK_MAP).get(
            self.model, {}
        )
        crops_props = get_crops_properties()
        climate_to_default = crops_props["oil"]["crop_type"].get(self.model, {})

        region_to_oil_crop = {}
        for region, climate in region_to_climate.items():
            default_crop = climate_to_default.get(climate)
            region_to_oil_crop[region] = region_to_feedstock.get(region, default_crop)

        feedstock_to_locations = {}
        feedstock_to_all_locations = {}
        for region, crop in region_to_oil_crop.items():
            if not crop:
                continue
            locs = feedstock_to_locations.setdefault(crop, set())
            locs.add(region)
            for loc in self.iam_to_ecoinvent_loc.get(region, []):
                locs.add(loc)

        def detect_feedstock(name: str) -> str:
            lowered = name.lower()
            if "rapeseed" in lowered:
                return "rapeseed"
            if "soybean" in lowered or "soya" in lowered or "soy" in lowered:
                return "soybean"
            if "palm oil" in lowered or "palm" in lowered:
                return "palm oil"
            return ""

        for ds in self.fuel_map["biodiesel, from oil crops"]:
            feedstock = detect_feedstock(ds["name"])
            if not feedstock:
                continue
            feedstock_to_all_locations.setdefault(feedstock, set()).add(ds["location"])

        feedstock_has_allowed = {
            feedstock: bool(feedstock_to_locations.get(feedstock, set()) & all_locs)
            for feedstock, all_locs in feedstock_to_all_locations.items()
        }

        filtered = []
        for ds in self.fuel_map["biodiesel, from oil crops"]:
            feedstock = detect_feedstock(ds["name"])
            if not feedstock:
                filtered.append(ds)
                continue
            allowed_locs = feedstock_to_locations.get(feedstock, set())
            if feedstock_has_allowed.get(feedstock, False):
                if ds["location"] in allowed_locs:
                    filtered.append(ds)
                continue
            if ds["location"] in feedstock_to_all_locations.get(feedstock, set()):
                filtered.append(ds)

        self.fuel_map["biodiesel, from oil crops"] = filtered

    def _filter_bioethanol_feedstocks(self) -> None:
        region_to_climate = fetch_mapping(REGION_CLIMATE_MAP).get(self.model, {})
        region_to_feedstock = fetch_mapping(REGION_BIOETHANOL_FEEDSTOCK_MAP).get(
            self.model, {}
        )
        crops_props = get_crops_properties()

        crop_type_by_variable = {
            "bioethanol, from sugar": "sugar",
            "bioethanol, from sugar, with CCS": "sugar",
            "bioethanol, from grass": "grass",
            "bioethanol, from grass, with CCS": "grass",
            "bioethanol, from wood": "wood",
            "bioethanol, from wood, with CCS": "wood",
            "bioethanol, from grain": "grain",
            "bioethanol, from grain, with CCS": "grain",
        }

        def detect_feedstock(crop_type: str, name: str) -> str:
            lowered = name.lower()
            if crop_type == "sugar":
                if "sugarbeet" in lowered or "sugar beet" in lowered:
                    return "sugarbeet"
                if "sugarcane" in lowered:
                    return "sugarcane"
            elif crop_type == "grass":
                if "switchgrass" in lowered:
                    return "switchgrass"
                if "miscanthus" in lowered:
                    return "miscanthus"
                if "sorghum" in lowered:
                    return "sorghum"
            elif crop_type == "wood":
                if "poplar" in lowered:
                    return "poplar"
                if "eucalyptus" in lowered:
                    return "eucalyptus"
            elif crop_type == "grain":
                if "corn" in lowered or "maize" in lowered:
                    return "corn"
                if "wheat" in lowered or "rye" in lowered:
                    return "wheat_rye"
            return ""

        for variable, crop_type in crop_type_by_variable.items():
            if variable not in self.fuel_map:
                continue

            region_to_crop = {}
            if crop_type in region_to_feedstock:
                region_to_crop = region_to_feedstock[crop_type]
            else:
                climate_to_default = crops_props[crop_type]["crop_type"].get(
                    self.model, {}
                )
                for region, climate in region_to_climate.items():
                    region_to_crop[region] = climate_to_default.get(climate)

            feedstock_to_locations = {}
            feedstock_to_all_locations = {}
            for region, crop in region_to_crop.items():
                if not crop:
                    continue
                locs = feedstock_to_locations.setdefault(crop, set())
                locs.add(region)
                for loc in self.iam_to_ecoinvent_loc.get(region, []):
                    locs.add(loc)

            for ds in self.fuel_map[variable]:
                feedstock = detect_feedstock(crop_type, ds["name"])
                if not feedstock:
                    continue
                feedstock_to_all_locations.setdefault(feedstock, set()).add(
                    ds["location"]
                )

            feedstock_has_allowed = {
                feedstock: bool(feedstock_to_locations.get(feedstock, set()) & all_locs)
                for feedstock, all_locs in feedstock_to_all_locations.items()
            }

            fallback_feedstock = {}
            if crop_type == "grass":
                if "miscanthus" not in feedstock_to_all_locations:
                    fallback_feedstock["miscanthus"] = "sorghum"
                if "switchgrass" not in feedstock_to_all_locations:
                    fallback_feedstock["switchgrass"] = "sorghum"

            filtered = []
            for ds in self.fuel_map[variable]:
                feedstock = detect_feedstock(crop_type, ds["name"])
                if not feedstock:
                    filtered.append(ds)
                    continue
                allowed_locs = feedstock_to_locations.get(feedstock, set())
                if feedstock_has_allowed.get(feedstock, False):
                    if ds["location"] in allowed_locs:
                        filtered.append(ds)
                    continue
                if ds["location"] in feedstock_to_all_locations.get(feedstock, set()):
                    filtered.append(ds)
                    continue
                fallback = fallback_feedstock.get(feedstock)
                if fallback and ds["location"] in feedstock_to_all_locations.get(
                    fallback, set()
                ):
                    filtered.append(ds)

            self.fuel_map[variable] = filtered

    def generate_synthetic_fuel_activities(self):
        """
        Generate region-specific synthetic fuel datasets.
        """
        self._add_uvek_grass_methanol()
        synfuel_map = {k: v for k, v in self.fuel_map.items() if "synthetic" in k}

        if synfuel_map:
            self.process_and_add_activities(
                mapping=synfuel_map, production_volumes=self.iam_data.production_volumes
            )

        methanol_map = {
            k: v for k, v in self.fuel_map.items() if k.startswith("methanol")
        }

        if methanol_map:
            self.process_and_add_activities(
                mapping=methanol_map,
            )

        liquid_fuel_filters = fetch_mapping(LIQUID_FUEL_SOURCES)
        liquid_fuel_map = self.mapping.generate_sets_from_filters(liquid_fuel_filters)
        for role, definition in liquid_fuel_filters.items():
            slugs = set(definition.get("clic_dependency_slugs", ()))
            if slugs:
                # These intermediates are prepared as dependencies of a fuel,
                # with no IAM market role of their own.
                identities = {
                    activity_key(activity) for activity in liquid_fuel_map.get(role, ())
                }
                dependencies = [
                    activity
                    for activity in self.database
                    if activity.get("clic provenance", {}).get("slug") in slugs
                    and activity_key(activity) not in identities
                ]
                if dependencies:
                    liquid_fuel_map.setdefault(role, []).extend(dependencies)
        if liquid_fuel_map:
            self.process_and_add_activities(
                mapping=liquid_fuel_map,
            )

        # Create other liquid fuels
        self.generate_biofuel_activities()

        # Create markets for liquid fuels
        # update the fuel map to include all liquid fuels
        self.fuel_map = self.mapping.generate_fuel_map(
            model=self.model, for_markets=True
        )
        self._filter_biodiesel_feedstocks()
        self._filter_bioethanol_feedstocks()

        # gasoline
        # check that IAM data has "petrol_blend" attribute
        if hasattr(self.iam_data, "petrol_blend"):
            mapping = {
                k: v
                for k, v in self.fuel_map.items()
                if any(
                    k.startswith(x)
                    for x in ("gasoline", "bioethanol", "ethanol", "petrol", "methanol")
                )
                and self.iam_data.petrol_blend.sel(variables=k).sum() > 0
            }
            if mapping:
                for market_name in [
                    "market for petrol",
                    "market for petrol, low-sulfur",
                    "market for petrol, unleaded",
                ]:
                    self.process_and_add_fuel_markets(
                        reference_fuel="gasoline",
                        name=market_name,
                        reference_product=market_name.replace("market for ", ""),
                        unit="kilogram",
                        mapping=mapping,
                        system_model=self.system_model,
                        production_volumes=self.iam_data.production_volumes,
                        technology_shares=self.iam_data.petrol_blend,
                        flip_treatment_supplier_sign=True,
                        retain_validation_technology=True,
                    )

                # Reclassify combustion carbon once, after all petrol variants exist.
                self.update_fuel_carbon_dioxide_emissions(
                    variables=[
                        k
                        for k in self.fuel_map.keys()
                        if any(
                            k.startswith(x)
                            for x in (
                                "gasoline",
                                "bioethanol",
                                "ethanol",
                                "petrol",
                                "methanol",
                            )
                        )
                    ],
                    market_names=[
                        "market for petrol, low-sulfur",
                        "market for petrol, unleaded",
                    ],
                    co2_intensity=3.15,
                    fossil_variables=[
                        "gasoline",
                        "petrol",
                        "petrol, synthetic, from coal",
                        "petrol, synthetic, from coal, with CCS",
                    ],
                    technology_shares=self.iam_data.petrol_blend,
                )

        # diesel
        # check that IAM data has "diesel_blend" attribute
        if hasattr(self.iam_data, "diesel_blend"):
            mapping = {
                k: v
                for k, v in self.fuel_map.items()
                if any(k.startswith(x) for x in ("diesel", "biodiesel"))
                and self.iam_data.diesel_blend.sel(variables=k).sum() > 0
            }
            if mapping:
                for market_name in [
                    "market for diesel",
                    "market for diesel, low-sulfur",
                    "market group for diesel, low-sulfur",
                    "market group for diesel",
                ]:
                    self.process_and_add_fuel_markets(
                        reference_fuel="diesel",
                        name=market_name,
                        reference_product=market_name.replace(
                            "market for ", ""
                        ).replace("market group for ", ""),
                        unit="kilogram",
                        mapping=mapping,
                        system_model=self.system_model,
                        production_volumes=self.iam_data.production_volumes,
                        technology_shares=self.iam_data.diesel_blend,
                        flip_treatment_supplier_sign=True,
                        retain_validation_technology=True,
                    )

                self.update_fuel_carbon_dioxide_emissions(
                    variables=[
                        k
                        for k in self.fuel_map.keys()
                        if any(k.startswith(x) for x in ("diesel", "biodiesel"))
                    ],
                    market_names=[
                        "market for diesel",
                        "market for diesel, low-sulfur",
                        "market group for diesel, low-sulfur",
                        "market group for diesel",
                    ],
                    co2_intensity=3.15,
                    fossil_variables=[
                        "diesel",
                        "diesel, synthetic, from natural gas",
                        "diesel, synthetic, from natural gas, with CCS",
                        "diesel, synthetic, from coal",
                        "diesel, synthetic, from coal, with CCS",
                    ],
                    technology_shares=self.iam_data.diesel_blend,
                )

        # jet fuel
        # check that IAM data has "kerosene_blend" attribute
        if hasattr(self.iam_data, "kerosene_blend"):
            mapping = {
                k: v
                for k, v in self.fuel_map.items()
                if k.startswith("kerosene")
                and self.iam_data.kerosene_blend.sel(variables=k).sum() > 0
            }
            if mapping:
                self.process_and_add_fuel_markets(
                    reference_fuel="kerosene",
                    name="market for kerosene",
                    reference_product="kerosene",
                    unit="kilogram",
                    mapping=mapping,
                    system_model=self.system_model,
                    production_volumes=self.iam_data.production_volumes,
                    technology_shares=self.iam_data.kerosene_blend,
                    flip_treatment_supplier_sign=True,
                    retain_validation_technology=True,
                )

                self.update_fuel_carbon_dioxide_emissions(
                    variables=[
                        k
                        for k in self.fuel_map.keys()
                        if any(k.startswith(x) for x in ("kerosene",))
                    ],
                    market_names=[
                        "market for kerosene",
                    ],
                    co2_intensity=3.15,
                    fossil_variables=[
                        "kerosene",
                        "kerosene, synthetic, from natural gas, energy allocation",
                        "kerosene, synthetic, from natural gas, energy allocation, with CCS",
                        "kerosene, synthetic, from coal, energy allocation",
                        "kerosene, synthetic, from coal, energy allocation, with CCS",
                    ],
                    technology_shares=self.iam_data.kerosene_blend,
                )

        # lpg
        # check that IAM data has "lpg_blend" attribute
        if hasattr(self.iam_data, "lpg_blend"):
            mapping = {
                k: v
                for k, v in self.fuel_map.items()
                if k.startswith("liquefied petroleum gas")
                and self.iam_data.lpg_blend.sel(variables=k).sum() > 0
            }
            if mapping:
                self._cover_uvek_lpg_markets(mapping)
                self.process_and_add_fuel_markets(
                    reference_fuel="liquefied petroleum gas",
                    name="market for liquefied petroleum gas",
                    reference_product="liquefied petroleum gas",
                    unit="kilogram",
                    mapping=mapping,
                    system_model=self.system_model,
                    production_volumes=self.iam_data.production_volumes,
                    technology_shares=self.iam_data.lpg_blend,
                    flip_treatment_supplier_sign=True,
                    retain_validation_technology=True,
                )

                self.update_fuel_carbon_dioxide_emissions(
                    variables=[
                        k
                        for k in self.fuel_map.keys()
                        if any(k.startswith(x) for x in ("liquefied petroleum gas",))
                    ],
                    market_names=[
                        "market for liquefied petroleum gas",
                    ],
                    co2_intensity=2.88,
                    fossil_variables=[
                        "liquefied petroleum gas, synthetic, from natural gas, with CCS",
                        "liquefied petroleum gas, synthetic, from natural gas",
                        "liquefied petroleum gas, synthetic, from coal",
                        "liquefied petroleum gas",
                        "liquefied petroleum gas, synthetic, from coal, with CCS",
                    ],
                    technology_shares=self.iam_data.lpg_blend,
                )

    def update_fuel_carbon_dioxide_emissions(
        self,
        variables,
        market_names,
        co2_intensity,
        fossil_variables,
        technology_shares=None,
    ):
        """
        Update carbon dioxide emissions for biogas datasets.
        """
        # Filter only relevant fuels
        filtered_mapping = {k: v for k, v in self.fuel_map.items() if k in variables}

        _, tech_shares, region_weights = (
            self.get_technology_and_regional_production_shares(
                production_volumes=self.iam_data.production_volumes,
                mapping=filtered_mapping,
            )
        )
        if technology_shares is not None:
            _, tech_shares, _ = self.get_technology_and_regional_production_shares(
                production_volumes=technology_shares,
                mapping=filtered_mapping,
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

        # Find and process datasets. This ordered scan is equivalent to the
        # historical Wurst predicates but avoids dispatching a callable for
        # every market name against every exchange.
        market_names = frozenset(market_names)
        for ds in self.database:
            if ds["name"] in market_names:
                continue
            # Sum relevant technosphere exchanges and remap locations
            sum_fuel = 0
            non_fossil_fuel = 0
            for exc in ds["exchanges"]:
                if (
                    exc.get("type") != "technosphere"
                    or exc.get("name") not in market_names
                    or exc.get("unit") != "kilogram"
                ):
                    continue

                if ds["location"] in self.regions:
                    new_loc = ds["location"]
                else:
                    new_loc = self.ecoinvent_to_iam_loc.get(ds["location"], "World")

                if self.is_in_index(exc, new_loc):
                    exc["location"] = new_loc
                    if exc["amount"] <= 0:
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
                    share = 1 - sum(mix.get(k, 0.0) for k in fossil_variables) / sum(
                        mix.values()
                    )
                    sum_fuel += exc["amount"]
                    non_fossil_fuel += exc["amount"] * min(1.0, max(0.0, share))

            if sum_fuel == 0 or is_vehicle_fuel_consumer(ds):
                # Road vehicles use final linked supplier carbon properties
                # after all fuel chains have been completed and relinked.
                continue

            reclassify_fuel_co2(
                ds,
                sum_fuel * co2_intensity,
                non_fossil_fuel / sum_fuel,
                getattr(self, "biosphere_flows", {}),
                "|".join(sorted(market_names)),
            )
