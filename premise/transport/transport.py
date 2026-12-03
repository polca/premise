"""
transport.py contains the class Transport, which takes care of importing inventories
for a number of different vehicle types, and create fleet average vehicles based on
IAM data, and integrate them into the database.
"""

import math
import warnings
from typing import Dict, List
from uuid import uuid4

import numpy as np
import yaml
from wurst import searching as ws

from ..inventory.activity_maps import InventorySet, get_mapping
from ..inventory.inventory_copy import clone_inventory_dataset
from ..inventory.inventory_imports import get_biosphere_code
from ..core.filesystem_constants import DATA_DIR, VARIABLES_DIR
from ..core.logger import create_logger
from ..reporting.provenance import record_change_event
from ..inventory.inventory_store import (
    get_scenario_inventory,
    replace_scenario_inventory,
)
from ..core.transformation import BaseTransformation, IAMDataCollection
from ..core.utils import rescale_exchanges, rescale_exchange
from .car_energy import apply_floor, car_class, fuel_balance
from ..fuels.carbon import update_vehicle_fuel_co2
from .vehicle_emissions import fuel_proportional_emission
from .vehicle_energy import canonical_vehicle_energy_product, vehicle_energy_exchange
from .vehicle_energy_use import carrier
from .vehicle_battery import resize_regional_batteries, SPEC_KEY as BATTERY_SIZING_KEY
from .battery_mass import convert_battery_mass_inputs
from .vehicle_hydrogen import (
    compression_electricity_product,
    finish_hydrogen_compression,
    prepare_hydrogen_compression,
)
from .vehicle_lpg import SPEC_KEY as LPG_POLICY_KEY, LPG
from ..validation.validation import (
    CarValidation,
    TruckValidation,
)
from ..validation.validation_framework import record_validation_phase

logger = create_logger("transport")

FILEPATH_TRUCK_LOAD_FACTORS = DATA_DIR / "transport" / "avg_load_factors.yaml"
FILEPATH_VEHICLES_MAP = DATA_DIR / "transport" / "vehicles_map.yaml"


def _update_vehicles(
    scenario,
    vehicle_type,
    version,
    system_model,
    family="ecoinvent",
    biosphere_version=None,
):

    fleet_data = {
        "car": scenario["iam data"].passenger_car_fleet,
        "truck": scenario["iam data"].road_freight_fleet,
        "bus": scenario["iam data"].bus_fleet,
        "train": scenario["iam data"].rail_freight_fleet,
        "two-wheeler": scenario["iam data"].two_wheelers_fleet,
        "ship": scenario["iam data"].sea_freight_fleet,
    }

    has_fleet = True

    if vehicle_type not in fleet_data:
        raise ValueError("Unknown vehicle type.")

    if fleet_data[vehicle_type] is None:
        print(f"No {vehicle_type} fleet scenario data available -- skipping")
        has_fleet = False

    trspt = Transport(
        database=get_scenario_inventory(scenario),
        year=scenario["year"],
        model=scenario["model"],
        pathway=scenario["pathway"],
        iam_data=scenario["iam data"],
        version=version,
        system_model=system_model,
        vehicle_type=vehicle_type,
        relink=False,
        has_fleet=has_fleet,
        index=scenario.get("index"),
        reuse_index=scenario.get("_transport_index_ready", False),
        family=family,
        biosphere_version=biosphere_version,
    )

    trspt.regionalize_transport_datasets()

    if fleet_data[vehicle_type] is not None:
        trspt.create_vehicle_markets()
        trspt.relink_transport_datasets()

    if vehicle_type in {"car", "truck", "train"}:
        # Reuse the fuel module's accounting after regional supplier linking,
        # IAM efficiency scaling and any passenger-car energy floor. Rail
        # refreshes classification while retaining its recorded exhaust total.
        accounting_options = {}
        if vehicle_type == "train" and trspt.vehicle_map:
            accounting_options["recorded_exhaust_filters"] = [
                {
                    "exact": True,
                    "fltr": {
                        "name": sorted(
                            {
                                a["name"]
                                for rows in trspt.vehicle_map.values()
                                for a in rows
                            }
                        ),
                        "unit": "ton kilometer",
                    },
                }
            ]
        update_vehicle_fuel_co2(
            trspt.database,
            biosphere_version or version,
            vehicle_type,
            **accounting_options,
        )

    replace_scenario_inventory(scenario, trspt.database)
    scenario["cache"] = trspt.cache
    scenario["index"] = trspt.index
    scenario["_transport_index_ready"] = True

    if "mapping" not in scenario:
        scenario["mapping"] = {}
    scenario["mapping"][vehicle_type] = trspt.vehicle_map

    validation_func = {
        "car": CarValidation,
        "truck": TruckValidation,
    }

    if vehicle_type in validation_func:
        validate = validation_func[vehicle_type](
            model=scenario["model"],
            scenario=scenario["pathway"],
            year=scenario["year"],
            regions=scenario["iam data"].regions,
            database=trspt.database,
            iam_data=scenario["iam data"],
        )
        record_validation_phase(scenario, validate.run_checks())

    return scenario


def get_battery_size() -> dict:
    """
    Return a dictionary that contains the size of the battery
    for each vehicle type and powertrain.
    :return: dictionary with battery sizes
    """
    with open(
        DATA_DIR / "transport" / "battery_size.yaml", "r", encoding="utf-8"
    ) as stream:
        out = yaml.safe_load(stream)
        return out


def get_average_truck_load_factors() -> Dict[str, Dict[str, Dict[str, float]]]:
    """
    Load average load factors for trucks
    to convert transport demand in vkm into tkm.
    :return: dictionary with load factors per truck size class
    """
    with open(FILEPATH_TRUCK_LOAD_FACTORS, "r", encoding="utf-8") as stream:
        out = yaml.safe_load(stream)
        return out


def get_vehicles_mapping() -> Dict[str, dict]:
    """
    Return a dictionary that contains mapping
    between `carculator` terminology and `ecoinvent` terminology
    regarding size classes, powertrain types, etc.
    :return: dictionary to map terminology between carculator and ecoinvent
    """
    with open(FILEPATH_VEHICLES_MAP, "r", encoding="utf-8") as stream:
        out = yaml.safe_load(stream)
        return out


class Transport(BaseTransformation):
    """
    Class that modifies transport markets in ecoinvent based on IAM output data.

    :ivar database: database dictionary from :attr:`.NewDatabase.database`
    :ivar iam_data: xarray that contains IAM data, from :attr:`.NewDatabase.rdc`
    :ivar model: can be 'remind' or 'image'. str from :attr:`.NewDatabase.model`
    :ivar pathway: file path to vehicle inventories
    :ivar year: year, from :attr:`.NewDatabase.year`
    :ivar version: ecoinvent database version
    :ivar relink: whether to relink supplier of datasets to better-fitted suppliers
    :ivar vehicle_type: "two-wheeler", "car", "bus" or "truck"
    :ivar has_fleet: whether `vehicle_type` has associated fleet data or not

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
        relink: bool,
        vehicle_type: str,
        has_fleet: bool,
        index: dict = None,
        reuse_index: bool = False,
        family: str = "ecoinvent",
        biosphere_version: str = None,
    ):
        super().__init__(
            database,
            iam_data,
            model,
            pathway,
            year,
            version,
            system_model,
            cache=None,
            # The first transport rebuilds because previous sectors can mutate
            # indexed fields directly. Consecutive transport transformations
            # maintain this index incrementally and can share it safely.
            index=index if reuse_index else None,
            family=family,
            biosphere_version=biosphere_version,
        )
        self.version = version
        self.relink = relink
        self.vehicle_type = vehicle_type
        self.has_fleet = has_fleet
        self.database = database
        self.mapping = get_vehicles_mapping()

        self.activity_mapping = InventorySet(
            database=database, version=version, model=model, family=family
        )
        self.vehicle_map = self.activity_mapping.generate_transport_map(
            transport_type=vehicle_type,
        )
        self.vehicle_fuel_map = self.activity_mapping.generate_vehicle_fuel_map(
            transport_type=vehicle_type
        )
        if family == "uvek" and model == "tiam-ucl" and vehicle_type == "ship":
            self.prepare_lng_ship()
        self.rev_map = {}
        for k, v in self.vehicle_map.items():
            for x in v:
                self.rev_map[x["name"]] = k

        if family != "ecoinvent":
            self.annotate_source_assumptions()

        self.battery_size = get_battery_size()

        # check if vehicle map is empty
        for v in self.vehicle_map.values():
            if not v:
                print(f"Vehicle map is empty for {self.vehicle_type}.")

    def annotate_source_assumptions(self):
        """Keep declared source limitations with the regionalized inventories."""
        if self.family == "ecoinvent":
            return
        filename = self.mapping[self.vehicle_type].get("aliases_file")
        if not filename:
            return
        definitions = get_mapping(
            VARIABLES_DIR / filename, f"{self.family}_aliases", model=self.model
        )
        for role, records in self.vehicle_map.items():
            limitations = definitions.get(role, {}).get("native_limitations", [])
            if not limitations:
                continue
            note = "Premise transport source assumptions: " + " ".join(limitations)
            changed = False
            for record in records:
                comment = str(record.get("comment") or "")
                if note not in comment:
                    record["comment"] = (comment + "\n" + note).strip()
                    changed = True
            if changed:
                warnings.warn(
                    f"Reviewed {role} source assumptions are retained in dataset comments.",
                    UserWarning,
                    stacklevel=2,
                )

    def prepare_lng_ship(self):
        """Adapt the reviewed methane vessel to TIAM-UCL's fossil LNG role."""
        role = "ship, synthetic LPG"
        if not self.vehicle_map.get(role):
            return
        (supplier,) = self.vehicle_fuel_map.get(role, ())
        supplier_name = supplier["name"]
        fossil = {
            "Carbon dioxide, non-fossil": "Carbon dioxide, fossil",
            "Carbon monoxide, non-fossil": "Carbon monoxide, fossil",
            "Methane, non-fossil": "Methane, fossil",
        }
        biosphere = get_biosphere_code(self.biosphere_version)
        copies = []
        for source in self.vehicle_map[role]:
            vessel = clone_inventory_dataset(source)
            vessel["code"] = uuid4().hex
            vessel["name"] = (
                "transport, freight, sea, container ship, powered with fossil LNG"
            )
            for production in ws.production(vessel):
                production["name"] = vessel["name"]
                production.pop("input", None)
            gas = ws.get_one(
                ws.technosphere(vessel),
                ws.equals("product", "methane, from electrochemical methanation"),
                ws.equals("unit", "kilogram"),
            )
            # Preserve the propulsion energy using 50 MJ/kg synthetic methane
            # and the native liquefaction inventory's documented 36 MJ/Nm³.
            rescale_exchange(gas, 50 / 36, remove_uncertainty=False)
            gas.update(
                name=supplier_name,
                product=supplier_name,
                location=supplier["location"],
                unit=supplier["unit"],
            )
            gas.pop("input", None)
            if "reference product" in gas:
                gas["reference product"] = supplier_name
            for exchange in ws.biosphere(
                vessel, ws.either(*[ws.equals("name", n) for n in fossil])
            ):
                name = fossil[exchange["name"]]
                categories = tuple(exchange["categories"])
                if len(categories) == 1:
                    categories += ("unspecified",)
                exchange["name"] = name
                exchange["input"] = (
                    exchange["input"][0],
                    biosphere[(name, *categories, exchange["unit"])],
                )
            vessel["comment"] = (
                f"{source.get('comment') or ''}\nAdapted from the published container vessel in Ingwersen et al. "
                "(https://doi.org/10.1016/j.scitotenv.2024.177880). Preserve methane engine and infrastructure assumptions. "
                "Use Qatari UVEK fossil gas at liquefaction as the representative bunker supply. "
                "Terminal distribution and geographic sourcing are unspecified."
            ).strip()
            copies.append(vessel)
        self.add_to_index(copies)
        self.database.extend(copies)
        self.vehicle_map[role] = copies

    def regionalize_transport_datasets(self):
        """
        Regionalize transport datasets, which are currently only available in RER, CA and RoW.
        """

        # Shared source inventories use a static pack-mass proxy. Restore their
        # declared capacity purchase before linking and constant-range sizing.
        self.convert_battery_mass_inputs()
        # create and regionalize transport datasets
        self.process_and_add_activities(
            mapping=self.vehicle_map,
            efficiency_adjustment_fn=self.adjust_transport_efficiency,
        )
        resize_regional_batteries(self)

    def convert_battery_mass_inputs(self):
        """Activate explicit static battery-mass contracts for this vehicle family."""
        return convert_battery_mass_inputs(self.database, self.vehicle_type)

    def create_vehicle_markets(self) -> list:
        """
        Create vehicle market (fleet average) datasets.
        """

        name = f"market for {self.mapping[self.vehicle_type]['name']}"
        reference_product = self.mapping[self.vehicle_type]["name"]
        unit = self.mapping[self.vehicle_type]["unit"]

        self.process_and_add_markets(
            name=name,
            reference_product=reference_product,
            unit=unit,
            mapping=self.vehicle_map,
            system_model=self.system_model,
            production_volumes=self.iam_data.production_volumes,
        )

        # if trucks, build size-specific markets
        if self.vehicle_type == "truck":
            for size in self.mapping[self.vehicle_type]["sizes"]:
                new_name = f"{name}, {size}"
                production_volumes = self.iam_data.production_volumes.sel(
                    variables=[
                        v
                        for v in self.iam_data.production_volumes.coords[
                            "variables"
                        ].values
                        if size in v
                    ]
                )

                if production_volumes.size == 0:
                    continue

                self.process_and_add_markets(
                    name=new_name,
                    reference_product=reference_product,
                    unit=unit,
                    mapping=self.vehicle_map,
                    system_model=self.system_model,
                    production_volumes=production_volumes,
                )

        # if trucks, adjust battery size
        if self.vehicle_type == "truck":
            for ds in ws.get_many(
                self.database,
                ws.contains("name", "battery electric"),
                ws.contains("name", "truck"),
                ws.equals("unit", "unit"),
            ):
                self.adjust_battery_size(ds)

    @staticmethod
    def _transport_market_names_to_try(market_name: str) -> List[str]:
        names = [market_name]
        if market_name.startswith("market for "):
            names.append(market_name.replace("market for ", "market group for ", 1))
        elif market_name.startswith("market group for "):
            names.append(market_name.replace("market group for ", "market for ", 1))

        return names

    def _find_available_transport_market(
        self, dataset: dict, exchange: dict, market_name: str
    ):
        product = self.mapping[self.vehicle_type]["name"]
        locations = []

        try:
            locations.append(self.geo.ecoinvent_to_iam_location(dataset["location"]))
        except (KeyError, ValueError):
            pass

        for location in [
            exchange.get("location"),
            dataset.get("location"),
            "World",
            "RoW",
            "GLO",
        ]:
            if location and location not in locations:
                locations.append(location)

        for name in self._transport_market_names_to_try(market_name):
            for location in locations:
                candidate = {
                    "name": name,
                    "product": product,
                    "location": location,
                }
                if self.is_in_index(candidate, location=location):
                    return name, location

        return None, None

    def relink_transport_datasets(self):
        # if trucks or ships, need to reconnect everything
        # loop through datasets that use truck transport

        if "old" in self.mapping[self.vehicle_type]:
            legacy_markets = self.mapping[self.vehicle_type]["old"]
            for dataset in self.database:
                if "kilometer" in dataset["unit"]:
                    continue
                for exc in dataset["exchanges"]:
                    if (
                        exc.get("type") != "technosphere"
                        or exc.get("name") not in legacy_markets
                        or exc.get("unit") != "ton kilometer"
                    ):
                        continue

                    new_name = legacy_markets[exc["name"]][self.model]
                    resolved_name, resolved_location = (
                        self._find_available_transport_market(
                            dataset=dataset,
                            exchange=exc,
                            market_name=new_name,
                        )
                    )

                    if resolved_name is None:
                        continue

                    original_supplier = (
                        exc["name"],
                        exc.get("product", exc.get("reference product")),
                        exc.get("location"),
                    )
                    exc["name"] = resolved_name
                    exc["product"] = self.mapping[self.vehicle_type]["name"]
                    exc["location"] = resolved_location
                    if original_supplier != (
                        exc["name"],
                        exc["product"],
                        exc["location"],
                    ):
                        exc["comment"] = (
                            f"{exc.get('comment') or ''}\nTransport supplier before "
                            f"regional relinking: {original_supplier!r}."
                        ).strip()
                    if "reference product" in exc:
                        exc["reference product"] = exc["product"]
                    exc.pop("input", None)

    def adjust_transport_efficiency(self, dataset, technology=None):
        """
        Adjust transport efficiency of transport datasets based on IAM data.

        :param dataset: dataset to adjust
        :return: dataset with adjusted transport efficiency
        """

        is_uvek = getattr(self, "family", "ecoinvent") == "uvek"
        if is_uvek and LPG_POLICY_KEY in dataset:
            native_lpg = "Liquefied petroleum gas, at service station"
            market = {"name": f"market for {LPG}", "product": LPG, "unit": "kilogram"}
            for exchange in ws.technosphere(
                dataset,
                ws.equals("name", native_lpg),
                ws.equals("product", native_lpg),
                ws.equals("unit", "kilogram"),
            ):
                for location in (dataset["location"], "World"):
                    if self.is_in_index(market, location):
                        exchange.update(market, location=location)
                        if "reference product" in exchange:
                            exchange["reference product"] = LPG
                        exchange.pop("input", None)
                        break

        if self.vehicle_type == "car":
            data = self.iam_data.passenger_car_efficiencies
        elif self.vehicle_type == "truck":
            data = self.iam_data.road_freight_efficiencies
        elif self.vehicle_type == "bus":
            data = self.iam_data.bus_efficiencies
        elif self.vehicle_type == "train":
            data = self.iam_data.rail_freight_efficiencies
        elif self.vehicle_type == "two-wheeler":
            data = self.iam_data.two_wheelers_efficiencies
        elif self.vehicle_type == "ship":
            data = self.iam_data.sea_freight_efficiencies
        else:
            raise ValueError("Unknown vehicle type.")

        if data is None:
            compression = prepare_hydrogen_compression(dataset)
            finish_hydrogen_compression(dataset, compression)
            return dataset

        variable = self.rev_map[dataset["name"]]

        source = data.attrs.get("vehicle efficiency sources", {}).get(variable)
        if source and dataset["location"] in source["by region"]:
            source_kind = source["by region"][dataset["location"]]
            prefix = "fallback " if source_kind == "proxy intensity" else ""
            dataset.setdefault("log parameters", {})["IAM efficiency source"] = {
                "kind": source_kind,
                "reference year": source["reference year"],
                "intensity variable": (
                    source[f"{prefix}intensity variable"]
                    if source_kind in {"direct intensity", "proxy intensity"}
                    else None
                ),
                "intensity unit": (
                    source[f"{prefix}intensity unit"]
                    if source_kind in {"direct intensity", "proxy intensity"}
                    else None
                ),
            }
            if source_kind == "proxy intensity":
                record = dataset["log parameters"]["IAM efficiency source"]
                record["native intensity variable"] = source["intensity variable"]
                record["reason"] = (
                    "Native regional intensity and energy/service signal unavailable"
                )

        if variable in data.coords["variables"].values:
            efficiency = self.find_iam_efficiency_change(
                data=data,
                variable=variable,
                location=dataset["location"],
            )
            if self.vehicle_type in {"car", "truck"} and (
                not math.isfinite(efficiency) or efficiency <= 0
            ):
                raise ValueError(
                    "Road-vehicle IAM efficiency must be positive and finite"
                )
            scaling_factor = 1 / efficiency
        else:
            # if not found, we assume that the efficiency is 1
            scaling_factor = 1

        if self.vehicle_type in {"car", "truck"} and (
            not math.isfinite(scaling_factor) or scaling_factor <= 0
        ):
            raise ValueError(
                "Road-vehicle IAM scaling factor must be positive and finite"
            )

        compression = prepare_hydrogen_compression(dataset)

        if scaling_factor != 1:
            if self.vehicle_type == "car" and car_class(dataset["name"]) is not None:
                # Fuel aliases for gasoline can miss actual 'market for petrol'
                # exchanges. Use the same explicit fuel selection as validation.
                _, _, fuels, _ = fuel_balance(dataset)
                for exchange in fuels:
                    rescale_exchange(exchange, scaling_factor, remove_uncertainty=False)
                for exchange in dataset["exchanges"]:
                    if fuel_proportional_emission(exchange):
                        rescale_exchange(
                            exchange, scaling_factor, remove_uncertainty=False
                        )
            elif self.vehicle_type == "two-wheeler" and variable.endswith(", gasoline"):
                dataset = rescale_exchanges(
                    dataset,
                    scaling_factor,
                    technosphere_filters=[
                        lambda exchange: carrier(exchange) == "gasoline"
                    ],
                )
            else:
                road_vehicle = self.vehicle_type in {"car", "truck"}
                if is_uvek and road_vehicle and variable not in self.vehicle_fuel_map:
                    # Retained vehicles already carry their exact migrated fuel
                    # links, even when there is no IAM-wide stock alias.
                    fuel_filter = vehicle_energy_exchange
                    if not any(
                        e["amount"] > 0 and fuel_filter(e)
                        for e in ws.technosphere(dataset)
                    ):
                        raise ValueError(
                            f"No supported purchased energy for {variable!r} in {dataset['name']!r}."
                        )
                else:
                    fuel_filter = ws.either(
                        *[
                            ws.contains("name", supplier["name"])
                            for supplier in self.vehicle_fuel_map[variable]
                        ]
                    )
                if is_uvek and self.vehicle_type in {"car", "truck", "bus", "train"}:
                    # A migrated purchase can have a new supplier name for the
                    # same reviewed energy product and unit.
                    energy_products = {
                        (
                            canonical_vehicle_energy_product(
                                supplier["reference product"], supplier["unit"]
                            ),
                            supplier["unit"],
                        )
                        for supplier in self.vehicle_fuel_map.get(variable, ())
                    }
                    fuel_filter = ws.either(
                        fuel_filter,
                        lambda exchange: (
                            canonical_vehicle_energy_product(
                                exchange.get(
                                    "product", exchange.get("reference product")
                                ),
                                exchange.get("unit"),
                            ),
                            exchange.get("unit"),
                        )
                        in energy_products
                        and vehicle_energy_exchange(exchange),
                    )
                dataset = rescale_exchanges(
                    dataset,
                    scaling_factor,
                    technosphere_filters=[
                        fuel_filter,
                        lambda exchange: not road_vehicle
                        or vehicle_energy_exchange(exchange),
                        lambda exchange: compression is None
                        or not compression_electricity_product(
                            exchange, compression[0]
                        ),
                    ],
                    biosphere_filters=(
                        [fuel_proportional_emission] if road_vehicle else None
                    ),
                )

            dataset.setdefault("log parameters", {}).update(
                {"efficiency change": scaling_factor}
            )

            txt = f" Fuel/energy efficiency adjusted by a factor of {scaling_factor} according to the scenario."
            if "comment" not in dataset:
                dataset["comment"] = txt
            else:
                dataset["comment"] += txt

        if self.vehicle_type == "car" and variable in data.coords["variables"].values:
            event = apply_floor(dataset)
            if event is not None:
                event.update(
                    {
                        "year": self.year,
                        "region": dataset["location"],
                        "model": self.model,
                        "pathway": self.scenario,
                        "iam scaling factor": scaling_factor,
                        "source energy MJ/km": event["projected energy MJ/km"]
                        / scaling_factor,
                    }
                )

        finish_hydrogen_compression(dataset, compression)
        self.write_log(dataset)

        return dataset

    def adjust_battery_size(self, ds):
        """
        Adjust battery size for truck datasets.
        """

        if BATTERY_SIZING_KEY in ds:
            return
        # This legacy schedule is expressed in kWh. Mass-based packs must not
        # receive a kWh quantity here.
        battery_exchanges = list(
            ws.technosphere(
                ds,
                ws.contains("name", "market for battery"),
                ws.equals("unit", "kilowatt hour"),
            )
        )
        if not battery_exchanges:
            return
        # detect size in name
        size = [s for s in self.battery_size["truck"] if s in ds["name"]][0]

        if self.year <= min(self.battery_size["truck"][size].keys()):
            mean_battery_size = self.battery_size["truck"][size][
                min(self.battery_size["truck"][size].keys())
            ]["mean"]
            min_battery_size = self.battery_size["truck"][size][
                min(self.battery_size["truck"][size].keys())
            ]["min"]
            max_battery_size = self.battery_size["truck"][size][
                min(self.battery_size["truck"][size].keys())
            ]["max"]
        elif self.year >= max(self.battery_size["truck"][size].keys()):
            mean_battery_size = self.battery_size["truck"][size][
                max(self.battery_size["truck"][size].keys())
            ]["mean"]
            min_battery_size = self.battery_size["truck"][size][
                max(self.battery_size["truck"][size].keys())
            ]["min"]
            max_battery_size = self.battery_size["truck"][size][
                max(self.battery_size["truck"][size].keys())
            ]["max"]
        else:
            mean_battery_size = np.interp(
                self.year,
                list(self.battery_size["truck"][size].keys()),
                [v["mean"] for v in self.battery_size["truck"][size].values()],
            )
            min_battery_size = np.interp(
                self.year,
                list(self.battery_size["truck"][size].keys()),
                [v["min"] for v in self.battery_size["truck"][size].values()],
            )
            max_battery_size = np.interp(
                self.year,
                list(self.battery_size["truck"][size].keys()),
                [v["max"] for v in self.battery_size["truck"][size].values()],
            )

        for exc in battery_exchanges:
            exc["amount"] = mean_battery_size
            exc["uncertainty type"] = 5
            exc["loc"] = float(exc["amount"])
            exc["minimum"] = float(min_battery_size)
            exc["maximum"] = float(max_battery_size)

        if "comment" not in ds:
            ds["comment"] = ""

        ds["comment"] += f" Battery size adjusted to {mean_battery_size} kWh."

    def write_log(self, dataset, status="created"):
        """Record a structured transport provenance event."""

        record_change_event(self, dataset, status, sector="transport")
