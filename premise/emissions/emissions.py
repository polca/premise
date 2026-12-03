"""
Integrates projections regarding emissions of hot pollutants
from GAINS.
"""

import copy
import math
from collections import defaultdict
from functools import lru_cache
from typing import Union

import numpy as np
import xarray as xr
import yaml
from numpy import ndarray

from ..inventory.activity_maps import FUELS_TECHS, GAINS_MAPPING, get_mapping
from ..core.filesystem_constants import DATA_DIR, VARIABLES_DIR
from ..iam.geomap import Geomap
from ..core.logger import create_logger
from ..core.operating_electricity import electricity_market_key
from ..core.runtime_cache import load_yaml_cached
from ..fuels.carbon import update_vehicle_fuel_co2
from ..fuels.properties import PROPERTIES_KEY
from ..reporting.provenance import record_change_event
from ..inventory.inventory_store import (
    CompactInventoryStore,
    LegacyInventoryStore,
    get_scenario_inventory,
    replace_scenario_inventory,
)
from ..inventory.inventory_copy import clone_inventory_dataset
from ..core.utils import rescale_exchange
from ..core.transformation import (
    BaseTransformation,
    IAMDataCollection,
    InventorySet,
    List,
)

logger = create_logger("emissions")

EI_POLLUTANTS = DATA_DIR / "GAINS_emission_factors" / "GAINS_ei_pollutants.yaml"


def fetch_mapping(filepath: str) -> dict:
    """Returns a dictionary from a YML file"""

    with open(filepath, "r", encoding="utf-8") as stream:
        mapping = yaml.safe_load(stream)
    return mapping


_EMISSION_SOURCE_MARKER = "premise emissions source"


def _emission_source_definitions(family):
    return {
        role: definition.get("emission_sources", definition)
        for role, definition in get_mapping(
            filepath=GAINS_MAPPING, var=f"{family}_aliases"
        ).items()
    }


def _prepare_emission_sources(store, updater, biosphere_version):
    """Bind declared source classes and locate auxiliary operating power."""
    import hashlib
    import json

    fields = ("name", "reference product", "unit")

    def signature(record):
        return tuple(
            record.get(
                field, record.get("product") if field == "reference product" else None
            )
            for field in fields
        )

    def region(location):
        return (
            location
            if location in updater.gains_IAM.region
            else updater.ecoinvent_to_iam_loc[location]
        )

    resources = defaultdict(set)
    for role, definition in updater.gains_definitions.items():
        for resource in definition.get("context_resources", ()):
            resources[resource].add(role)
    scopes = {}
    for resource, roles in resources.items():
        review = json.loads((DATA_DIR / resource).read_text())
        for row in review["bindings"]:
            if row["sector"] not in roles:
                continue
            scope = signature(row["caller"]), signature(row["supplier"])
            if scope in scopes and scopes[scope] != row["sector"]:
                raise ValueError("Conflicting emissions source-class assignments.")
            scopes[scope] = row["sector"]
    operating_roles = load_yaml_cached(
        VARIABLES_DIR / "uvek_operating_electricity.yaml"
    )["contextual_combustion_roles"]
    gas_roles = get_mapping(FUELS_TECHS, "uvek_contextual_gas_roles")["natural gas"]
    low_pressure = "Natural gas, low pressure, at consumer"
    high_pressure = "Natural gas, high pressure, at consumer"
    high_pressure_handover = next(
        entry
        for entry in get_mapping(FUELS_TECHS, "uvek_market_handovers")["natural gas"]
        if entry.get("preserve_supply_network")
        and entry["source"]["name"] == high_pressure
    )
    high_pressure_market = tuple(
        high_pressure_handover["target"][field] for field in fields
    )
    pellet_rules = load_yaml_cached(DATA_DIR / "biomass" / "biomass_activities.yaml")[
        "pellet production"
    ]["uvek_aliases"]
    pellet_supplier = pellet_rules["fltr"]
    pellets = (
        *pellet_supplier["name"],
        *pellet_supplier["reference product"],
        pellet_supplier["unit"],
    )
    rows = {
        aid: (activity, tuple(edges))
        for aid, activity, edges in store._iter_storage_activities()
    }
    identities = defaultdict(list)
    aliases = {}
    for aid, (activity, _) in rows.items():
        identities[signature(activity), activity["location"]].append(aid)
        marker = activity.get(_EMISSION_SOURCE_MARKER)
        if marker:
            if marker["sector"] not in updater.gains_definitions:
                raise ValueError("Existing emissions source has an undeclared sector.")
            aliases[activity["name"]] = marker["sector"]

    def supplier(edge):
        matches = identities[signature(edge), edge["location"]]
        if len(matches) != 1:
            raise ValueError("Missing or ambiguous emissions source endpoint.")
        return matches[0]

    pending, retained, reused = [], 0, 0
    for aid, (caller, edge_ids) in rows.items():
        for eid in edge_ids:
            edge = store._storage_exchange(eid)
            role = (
                scopes.get((signature(caller), signature(edge)))
                if edge["type"] == "technosphere" and edge["amount"]
                else None
            )
            if role is None:
                continue
            sid = supplier(edge)
            visited = set()
            while True:
                source, source_ids = rows[sid]
                edges = [store._storage_exchange(i) for i in source_ids]
                if any(e["type"] == "biosphere" and e["amount"] for e in edges):
                    break
                prod = [e for e in edges if e["type"] == "production"]
                tech = [e for e in edges if e["type"] == "technosphere" and e["amount"]]
                if not (
                    len(prod) == len(tech) == 1
                    and prod[0]["amount"] == tech[0]["amount"] == 1
                    and signature(tech[0]) == signature(source)
                    and tech[0].get("uncertainty type", 0) in (0, 1)
                    and not tech[0].get("formula")
                ):
                    sid = None
                    break
                if sid in visited or len(visited) >= 2:
                    raise ValueError("Emissions source handover is cyclic or too deep.")
                visited.add(sid)
                sid = supplier(tech[0])
            if sid is None:
                retained += 1
                continue
            source, source_ids = rows[sid]
            location = (
                caller["location"]
                if caller["location"] in updater.gains_IAM.region
                else source["location"]
            )
            if updater.rev_gains_map.get(source["name"]) == role and region(
                location
            ) == region(source["location"]):
                reused += 1
                continue
            production = [
                store._storage_exchange(i)
                for i in source_ids
                if store._storage_exchange(i)["type"] == "production"
            ]
            if (
                len(production) != 1
                or production[0]["amount"] != 1
                or signature(production[0]) != signature(source)
            ):
                raise ValueError(
                    "Contextual emissions requires an exact +1 source reference."
                )
            if source.get("log parameters", {}).get("GAINS sector"):
                raise ValueError(
                    "A new emissions context needs a source before its GAINS update; rebuild in the normal sector order."
                )
            pending.append((aid, eid, sid, role, location))
    copies, added, relinked = {}, {}, {}
    metadata_fields = (
        "name",
        "reference product",
        "location",
        "unit",
        "database",
        "code",
    )
    with store.transaction("prepare:emissions-source-context") as tx:
        for aid, eid, sid, role, location in pending:
            token = sid, role, location
            source, source_ids = rows[sid]
            if token not in copies:
                source_key = source["database"], source["code"]
                digest = hashlib.sha256(
                    json.dumps([source_key, role, location]).encode()
                ).hexdigest()[:32]
                updates = {
                    "name": f"{source['name']} [role {role}, source {source['location']}, at {location}]",
                    "location": location,
                    "code": "premise-emissions-" + digest,
                    _EMISSION_SOURCE_MARKER: {
                        "source_key": list(source_key),
                        "sector": role,
                        "location": location,
                    },
                }
                target = {
                    field: source.get(field) for field in metadata_fields
                } | updates
                target_key = source["database"], updates["code"]
                endpoints = {}
                reviewed_role, voltage = operating_roles.get(
                    source["name"], (None, "low")
                )
                grid = electricity_market_key(voltage)
                native_grid = (
                    f"Electricity, {voltage} voltage, production ENTSO-E, at grid"
                )
                local_grid = identities.get((grid, location), ())
                regionalize_operating_power = (
                    reviewed_role == role
                    and source["unit"] == "megajoule"
                    and len(local_grid) == 1
                )
                gas_supplier = None
                gas_factor = 1.0
                gas_identity = gas_target = None
                if gas_roles["low pressure"].get(source["name"]) == role:
                    gas_identity = gas_target = (
                        low_pressure,
                        low_pressure,
                        "megajoule",
                    )
                elif gas_roles["high pressure"].get(source["name"]) == role:
                    gas_identity = (high_pressure, high_pressure, "megajoule")
                    gas_target = high_pressure_market
                    gas_factor = high_pressure_handover["conversion_factor"]
                local_gas = identities.get((gas_target, location), ())
                if len(local_gas) == 1:
                    provider = rows[local_gas[0]][0]
                    properties = provider.get(PROPERTIES_KEY, {})
                    if properties.get("unresolved CO2 kg per unit") == 0:
                        gas_supplier = provider
                local_pellets = identities.get((pellets, location), ())
                replace_pellet_supply = (
                    pellet_rules["contextual_combustion_roles"].get(source["name"])
                    == role
                    and len(local_pellets) == 1
                )
                gas_moved = False
                for index, source_eid in enumerate(source_ids):
                    e = store._storage_exchange(source_eid)
                    change = {"output": target_key} if "output" in e else {}
                    if e["type"] == "production":
                        change.update(
                            name=updates["name"], location=location, input=target_key
                        )
                    elif (
                        regionalize_operating_power
                        and e["type"] == "technosphere"
                        and (
                            (signature(e) == grid and e["location"] != location)
                            or (
                                signature(e) == (native_grid, native_grid, grid[2])
                                and e["location"] == "ENTSO-E"
                            )
                        )
                    ):
                        provider = rows[local_grid[0]][0]
                        change.update(
                            name=grid[0],
                            product=grid[1],
                            location=location,
                            input=(provider["database"], provider["code"]),
                        )
                        if "reference product" in e:
                            change["reference product"] = grid[1]
                    elif (
                        replace_pellet_supply
                        and e["type"] == "technosphere"
                        and signature(e) == pellets
                        and e["location"] != location
                    ):
                        provider = rows[local_pellets[0]][0]
                        change.update(
                            location=location,
                            input=(provider["database"], provider["code"]),
                        )
                    elif (
                        gas_supplier is not None
                        and e["type"] == "technosphere"
                        and e["amount"] > 0
                        and signature(e) == gas_identity
                        and (e["location"] != location or gas_factor != 1)
                    ):
                        if gas_factor != 1:
                            purchase = rescale_exchange(
                                dict(e), gas_factor, remove_uncertainty=False
                            )
                            change.update(
                                {
                                    key: value
                                    for key, value in purchase.items()
                                    if key != "output"
                                }
                            )
                            if (
                                purchase.get("uncertainty type", 0) == 0
                                and "loc" in purchase
                            ):
                                change["loc"] = purchase["amount"]
                            if purchase.get("formula"):
                                change["formula"] = (
                                    f"({purchase['formula']}) * {gas_factor!r}"
                                )
                        if "reference product" in e:
                            change["reference product"] = gas_target[1]
                        change.update(
                            name=gas_target[0],
                            product=gas_target[1],
                            unit=gas_target[2],
                            location=location,
                            input=(gas_supplier["database"], gas_supplier["code"]),
                        )
                        gas_moved = True
                    if change:
                        endpoints[index] = change
                clone = tx.clone_activity(sid, updates, endpoints)
                if gas_moved:
                    activity = store._activity_payload(clone)
                    update_vehicle_fuel_co2(
                        [activity, gas_supplier],
                        biosphere_version,
                        recorded_exhaust_filters=[
                            {"exact": True, "fltr": {"name": activity["name"]}}
                        ],
                    )
                    tx.replace_exchanges(clone, activity["exchanges"])
                copies[token] = target
                added[target_key] = target
                aliases[target["name"]] = role
            target = copies[token]
            change = {
                "name": target["name"],
                "location": target["location"],
                "input": (target["database"], target["code"]),
            }
            tx.patch_exchange(eid, change, activity_id=aid)
            relinked[aid] = {
                field: rows[aid][0].get(field) for field in metadata_fields
            }
    return {
        "aliases": aliases,
        "added": added,
        "relinked": relinked,
        "copies": len(added),
        "relinked_exchanges": len(pending),
        "reused_positions": reused,
        "nonemitting_positions": retained,
    }


def _update_contextual_emissions(
    scenario, version, system_model, gains_scenario, family, biosphere_version
):
    """Thin source-topology adapter; all GAINS arithmetic uses Emissions."""
    from ..transport.vehicle_energy_use import refresh_vehicle_energy_emissions
    from ..inventory.inventory_store import create_inventory_store
    from ..core.transformation import (
        _VALIDATION_ADDED_TARGETS_KEY,
        _VALIDATION_RELINKED_TARGETS_KEY,
    )

    if (str(version), system_model, biosphere_version) != (
        "2026",
        "cutoff",
        "3.10",
    ) or gains_scenario not in {"CLE", "MFR"}:
        raise ValueError(
            "UVEK emissions requires 2026 cut-off with biosphere 3.10 and CLE/MFR."
        )
    if scenario["iam data"].gains_data_IAM is None:
        return refresh_vehicle_energy_emissions(scenario)
    original = scenario.get("_inventory_store")
    source = (
        original
        if original is not None
        else create_inventory_store(get_scenario_inventory(scenario), backend="compact")
    )
    working = source.fork("emissions-source-context")
    updater = Emissions.from_inventory_store(
        store=working,
        iam_data=scenario["iam data"],
        model=scenario["model"],
        pathway=scenario["pathway"],
        year=scenario["year"],
        version=version,
        system_model=system_model,
        gains_scenario=gains_scenario,
        family=family,
    )
    prepared = _prepare_emission_sources(working, updater, biosphere_version or version)
    updater.rev_gains_map.update(prepared["aliases"])
    if isinstance(working, CompactInventoryStore):
        affected = updater.update_emissions_in_store(working)
    else:
        working = create_inventory_store(
            updater.iter_updated_legacy_inventory(working), backend=working.backend_name
        )
        affected = set()
    # Commit the owned fork only after preparation and the shared update succeed.
    if original is None:
        replace_scenario_inventory(scenario, working.materialize(), take_ownership=True)
    else:
        scenario["_inventory_store"] = working
    scenario.pop("index", None)
    scenario["cache"] = {
        _VALIDATION_ADDED_TARGETS_KEY: prepared["added"],
        _VALIDATION_RELINKED_TARGETS_KEY: prepared["relinked"],
    }
    changed = {
        (a["name"], a["reference product"], a["location"])
        for a in (*prepared["added"].values(), *prepared["relinked"].values())
    }
    scenario.setdefault("_validation_direct_targets", {})["emissions"] = {
        "activity_keys": sorted(set(affected) | changed, key=repr)
    }
    scenario["emissions diagnostics"] = {
        k: v for k, v in prepared.items() if k not in {"aliases", "added", "relinked"}
    }
    limitations = list(
        dict.fromkeys(
            message
            for definition in updater.gains_definitions.values()
            for message in definition.get("limitations", ())
        )
    )
    scenario.setdefault(
        "background context",
        {
            "family": family,
            "version": str(version),
            "system_model": system_model,
            "biosphere_family": "ecoinvent",
            "biosphere_version": biosphere_version,
        },
    )
    scenario.setdefault("native sector limitations", {})["emissions"] = limitations
    scenario.setdefault("native sector audits", {})["emissions"] = {
        "method": "shared Premise GAINS updater with declared source contexts",
        "mapping_scope": "declared native and CLIC process filters with reviewed source contexts",
        "unclassified_processes_preserved": True,
        **scenario["emissions diagnostics"],
    }
    if limitations:
        import warnings

        warnings.warn(" ".join(limitations), UserWarning, stacklevel=2)
    for activity in (*prepared["added"].values(), *prepared["relinked"].values()):
        updater.write_log(activity, status="updated")
    return refresh_vehicle_energy_emissions(scenario)


def _update_emissions(
    scenario,
    version,
    system_model,
    gains_scenario,
    family="ecoinvent",
    biosphere_version=None,
):
    if family == "uvek":
        return _update_contextual_emissions(
            scenario, version, system_model, gains_scenario, family, biosphere_version
        )
    if family != "ecoinvent":
        raise ValueError(f"Unsupported emissions background family: {family!r}.")
    from ..transport.vehicle_energy_use import refresh_vehicle_energy_emissions

    if scenario["iam data"].gains_data_IAM is None:
        print("No pollutant emissions scenario data available -- skipping")
        return refresh_vehicle_energy_emissions(scenario)

    store = scenario.get("_inventory_store")
    if isinstance(store, (CompactInventoryStore, LegacyInventoryStore)):
        emissions = Emissions.from_inventory_store(
            store=store,
            year=scenario["year"],
            model=scenario["model"],
            pathway=scenario["pathway"],
            iam_data=scenario["iam data"],
            version=version,
            system_model=system_model,
            gains_scenario=gains_scenario,
        )
        if isinstance(store, CompactInventoryStore):
            affected_activity_keys = emissions.update_emissions_in_store(store)
            scenario.setdefault("_validation_direct_targets", {})["emissions"] = {
                "activity_keys": sorted(affected_activity_keys, key=repr)
            }
        else:
            replace_scenario_inventory(
                scenario,
                emissions.iter_updated_legacy_inventory(store),
                take_ownership=True,
            )
        return refresh_vehicle_energy_emissions(scenario)

    emissions = Emissions(
        database=get_scenario_inventory(scenario),
        year=scenario["year"],
        model=scenario["model"],
        pathway=scenario["pathway"],
        iam_data=scenario["iam data"],
        version=version,
        system_model=system_model,
        gains_scenario=gains_scenario,
    )

    emissions.update_emissions_in_database()
    replace_scenario_inventory(scenario, emissions.database)

    return refresh_vehicle_energy_emissions(scenario)


class Emissions(BaseTransformation):
    """
    Class that modifies emissions of hot pollutants
    according to GAINS projections.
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
        gains_scenario: str,
    ):
        super().__init__(
            database,
            iam_data,
            model,
            pathway,
            year,
            version,
            system_model,
        )

        self.version = version
        self.gains_IAM = self.prepare_data(iam_data.gains_data_IAM)
        self._compile_gains_factor_lookup()
        self.ei_pollutants = fetch_mapping(EI_POLLUTANTS)
        self.gains_pollutant = {v: k for k, v in self.ei_pollutants.items()}
        self.gains_scenario = gains_scenario

        mapping = InventorySet(self.database)
        self.gains_map = mapping.generate_gains_mapping()
        self.rev_gains_map = {}

        for s in self.gains_map:
            for t in self.gains_map[s]:
                self.rev_gains_map[t["name"]] = s

    @classmethod
    def from_inventory_store(
        cls,
        *,
        store: CompactInventoryStore | LegacyInventoryStore,
        iam_data: IAMDataCollection,
        model: str,
        pathway: str,
        year: int,
        version: str,
        system_model: str,
        gains_scenario: str,
        family: str = "ecoinvent",
    ) -> "Emissions":
        """Create an updater from store metadata without materializing exchanges."""

        updater = object.__new__(cls)
        updater.database = None
        updater.family = family
        updater.gains_definitions = _emission_source_definitions(family)
        updater.iam_data = iam_data
        updater.model = model
        updater.regions = iam_data.regions
        updater.geo = Geomap(model=model)
        updater.scenario = pathway
        updater.year = year
        updater.version = version
        updater.system_model = system_model
        updater.cache = {}
        updater.index = {}
        updater.gains_IAM = updater.prepare_data(iam_data.gains_data_IAM)
        updater._compile_gains_factor_lookup()
        updater.ei_pollutants = fetch_mapping(EI_POLLUTANTS)
        updater.gains_pollutant = {
            value: key for key, value in updater.ei_pollutants.items()
        }
        updater.gains_scenario = gains_scenario

        locations = {
            activity.get("location")
            for _, activity, _ in store._iter_storage_activities()
            if activity.get("location") is not None
        }
        locations.update(("LA", "FJ", "GN"))
        aliases = {}
        for definition in updater.gains_definitions.values():
            for location, mapped in definition.get("location_aliases", {}).items():
                if location in aliases and aliases[location] != mapped:
                    raise ValueError("Conflicting emissions geography aliases.")
                aliases[location] = mapped
        updater.ecoinvent_to_iam_loc = {
            location: updater.geo.ecoinvent_to_iam_location(
                aliases.get(location, location)
            )
            for location in locations
        }
        updater.iam_to_ecoinvent_loc = defaultdict(list)
        for location, region in updater.ecoinvent_to_iam_loc.items():
            updater.iam_to_ecoinvent_loc[region].append(location)
        updater.rev_gains_map = updater._compile_store_gains_mapping(
            store, family=family
        )
        return updater

    @staticmethod
    def _compile_store_gains_mapping(
        store: CompactInventoryStore | LegacyInventoryStore,
        *,
        family: str = "ecoinvent",
    ) -> dict[str, str]:
        """Compile the existing family filters against store metadata."""

        if family not in {"ecoinvent", "uvek"}:
            raise ValueError(f"Unsupported emissions background family: {family!r}.")

        activities = {
            activity_id: activity
            for activity_id, activity, _ in store._iter_storage_activities()
        }
        strings: dict[str, dict[str, set[int]]] = {
            "name": defaultdict(set),
            "reference product": defaultdict(set),
        }
        for activity_id, activity in activities.items():
            for field_name in strings:
                value = activity.get(field_name)
                if isinstance(value, str):
                    strings[field_name][value].add(activity_id)

        predicate_cache: dict[tuple[str, str], set[int]] = {}

        def containing(field_name: str, term: str, *, exact=False) -> set[int]:
            if exact:
                return strings.get(field_name, {}).get(term, set())
            key = (field_name, term)
            if key not in predicate_cache:
                predicate_cache[key] = {
                    activity_id
                    for value, activity_ids in strings.get(field_name, {}).items()
                    if term in value
                    for activity_id in activity_ids
                }
            return predicate_cache[key]

        def normalise(filters, *, default_field="name") -> dict[str, list[str]]:
            if isinstance(filters, str):
                return {default_field: [filters]}
            if isinstance(filters, list):
                return {default_field: filters}
            return {
                field_name: values if isinstance(values, list) else [values]
                for field_name, values in (filters or {}).items()
            }

        reverse: dict[str, str] = {}
        mappings = _emission_source_definitions(family)
        all_activity_ids = set(activities)
        for sector, specification in mappings.items():
            if not specification.get("fltr"):
                continue
            candidates = all_activity_ids
            for field_name, terms in normalise(specification.get("fltr")).items():
                field_matches: set[int] = set()
                for term in terms:
                    field_matches.update(
                        containing(
                            field_name, term, exact=specification.get("exact", False)
                        )
                    )
                candidates = candidates.intersection(field_matches)
            excluded: set[int] = set()
            for field_name, terms in normalise(specification.get("mask")).items():
                for term in terms:
                    excluded.update(containing(field_name, term))
            for activity_id in candidates.difference(excluded):
                reverse[activities[activity_id]["name"]] = sector
        return reverse

    @staticmethod
    def add_world_region(data: xr.DataArray) -> xr.DataArray:
        """
        Add a ``World`` region by summing absolute GAINS emissions.

        The emissions update later converts absolute emissions to scaling factors
        relative to 2020. Summing before that conversion gives ``World`` datasets
        an emissions-weighted global correction factor instead of leaving them
        unchanged or averaging regional ratios.
        """

        if "region" not in data.dims:
            return data

        has_world = "World" in data.coords["region"].values
        regional_data = data.drop_sel(region="World") if has_world else data
        world_data = regional_data.sum(dim="region", skipna=True).expand_dims(
            region=["World"]
        )

        if has_world:
            data = data.drop_sel(region="World")

        return xr.concat([data, world_data], dim="region")

    def prepare_data(self, data):

        def _safe_divide(x):
            return xr.where((np.isnan(x)) | (x == 0), 1, x)

        data = self.add_world_region(data)
        base = data.sel(year=2020, method="nearest")

        if self.year in data.coords["year"]:
            year_slice = data.sel(year=self.year)
        else:
            year_slice = data.interp(year=self.year)

        data = year_slice / _safe_divide(base)

        # replace 0 values with 1
        data = xr.where((np.isnan(data)) | (data == 0), 1, data)

        return data

    def _compile_gains_factor_lookup(self) -> None:
        """Keep GAINS selections in NumPy instead of rebuilding xarray indexes."""

        ordered = self.gains_IAM.transpose("region", "pollutant", "sector")
        self._gains_factor_values = np.asarray(ordered.values)
        self._gains_region_index = {
            value: position
            for position, value in enumerate(ordered.coords["region"].values)
        }
        self._gains_pollutant_index = {
            value: position
            for position, value in enumerate(ordered.coords["pollutant"].values)
        }
        self._gains_sector_index = {
            value: position
            for position, value in enumerate(ordered.coords["sector"].values)
        }

    @staticmethod
    def _rescaled_exchange_updates(exchange, scaling_factor: float) -> dict:
        """Return the exact field changes made by Wurst's uncertainty rescaler."""

        updates = {"amount": exchange["amount"] * scaling_factor}
        uncertainty_type = exchange.get("uncertainty type")
        if uncertainty_type not in {1, 2, 3, 4, 5}:
            return updates

        if "loc" in exchange:
            updates["loc"] = (
                exchange["loc"] + math.log(scaling_factor)
                if uncertainty_type == 2
                else exchange["loc"] * scaling_factor
            )
        if "scale" in exchange and uncertainty_type != 2:
            updates["scale"] = exchange["scale"] * abs(scaling_factor)
        for bound in ("minimum", "maximum"):
            if bound in exchange:
                updates[bound] = exchange[bound] * scaling_factor
        return updates

    def update_emissions_in_database(self):
        for ds in self.database:
            name = ds["name"]
            loc = ds["location"]

            if name in self.rev_gains_map:
                iam_loc = self.ecoinvent_to_iam_loc.get(loc)
                if iam_loc and iam_loc in self.gains_IAM.coords["region"]:
                    sector = self.rev_gains_map[name]
                    self.update_pollutant_emissions(
                        ds,
                        sector,
                        regions=self.gains_IAM.region.values,
                    )
                    self.write_log(ds, status="updated")

    def iter_updated_legacy_inventory(self, store: LegacyInventoryStore):
        """Build a replacement graph, copying only exchanges emissions can edit.

        Store transactions replace payloads instead of mutating them, so
        unchanged exchange dictionaries can be shared between the two stores.
        Activity metadata and every potentially modified biosphere exchange
        are isolated before invoking the same dictionary transformation.
        """
        relevant = set(self.ei_pollutants)
        regions = self.gains_IAM.region.values
        state = store._state
        for activity_id in store.iter_activity_ids():
            dataset = clone_inventory_dataset(state.activities[activity_id])
            sector = self.rev_gains_map.get(dataset["name"])
            iam_location = self.ecoinvent_to_iam_loc.get(dataset["location"])
            selected = (
                dataset["name"] in self.rev_gains_map
                and iam_location
                and iam_location in self.gains_IAM.coords["region"]
            )
            exchanges = []
            for exchange_id in state.activity_exchanges[activity_id]:
                exchange = state.exchanges[exchange_id]
                if (
                    selected
                    and exchange["type"] == "biosphere"
                    and exchange["name"] in relevant
                ):
                    exchange = clone_inventory_dataset(exchange)
                exchanges.append(exchange)
            dataset["exchanges"] = exchanges
            if selected:
                self.update_pollutant_emissions(dataset, sector, regions)
                self.write_log(dataset, status="updated")
            yield dataset

    def _emission_selected(self, dataset, exchange, sector):
        definition = getattr(self, "gains_definitions", {}).get(sector, {})
        compartments = definition.get("emission_compartments")
        if (
            compartments
            and (exchange.get("categories") or (None,))[0] not in compartments
        ):
            return False
        pollutants = definition.get("pollutants")
        if pollutants and exchange["name"] not in pollutants:
            return False
        return not any(
            dataset["name"] in row["activities"]
            and exchange["name"] in row["pollutants"]
            for row in definition.get("exclude_pollutants", ())
        )

    def update_emissions_in_store(
        self, store: CompactInventoryStore
    ) -> frozenset[tuple[str, str, str]]:
        """Patch hot-pollutant exchanges directly in a compact transaction."""

        relevant = set(self.ei_pollutants)
        regions = self.gains_IAM.region.values
        affected_activity_keys = set()
        with store.transaction("sector:emissions") as transaction:
            for activity_id, dataset, exchange_ids in store._iter_storage_activities():
                name = dataset["name"]
                location = dataset["location"]
                sector = self.rev_gains_map.get(name)
                iam_location = self.ecoinvent_to_iam_loc.get(location)
                if (
                    sector is None
                    or not iam_location
                    or iam_location not in self.gains_IAM.coords["region"]
                ):
                    continue

                log_parameters = copy.deepcopy(dataset.get("log parameters", {}))
                # Only pollutants processed before this activity pass are skipped.
                # All compartments for a newly processed pollutant must be scaled.
                previously_processed = frozenset(log_parameters)
                log_changed = False
                for exchange_id in exchange_ids:
                    exchange = store._storage_exchange(exchange_id)
                    if (
                        exchange.get("type") != "biosphere"
                        or exchange.get("name") not in relevant
                        or not self._emission_selected(dataset, exchange, sector)
                    ):
                        continue
                    gains_pollutant = self.ei_pollutants[exchange["name"]]
                    scaling_factor = self.find_gains_emissions_change(
                        pollutant=gains_pollutant,
                        location=(location if location in regions else iam_location),
                        sector=sector,
                    )
                    if not 1 > scaling_factor > 0:
                        continue
                    if gains_pollutant in previously_processed:
                        continue

                    transaction.patch_exchange(
                        exchange_id,
                        self._rescaled_exchange_updates(
                            exchange,
                            scaling_factor,
                        ),
                        activity_id=activity_id,
                    )
                    if "GAINS sector" not in log_parameters:
                        log_parameters["GAINS sector"] = sector
                    log_parameters[gains_pollutant] = scaling_factor
                    log_changed = True

                if log_changed:
                    transaction.patch_activity(
                        activity_id,
                        {"log parameters": log_parameters},
                    )
                    affected_activity_keys.add(
                        (
                            dataset.get("name"),
                            dataset.get("reference product"),
                            dataset.get("location"),
                        )
                    )
                log_dataset = dict(dataset)
                if log_changed:
                    log_dataset["log parameters"] = log_parameters
                self.write_log(log_dataset, status="updated")
        return frozenset(affected_activity_keys)

    def update_pollutant_emissions(
        self, dataset: dict, sector: str, regions: list
    ) -> dict:
        """
        Update pollutant emissions based on GAINS data.
        We apply a correction factor equal to the relative
        change in emissions compared to 2020

        :param dataset: dataset to adjust non-CO2 emission for
        :param sector: GAINS industrial sector to look up
        :return: Does not return anything. Modified in place.
        """

        # Update biosphere exchanges according to GAINS emission values
        relevant = set(self.ei_pollutants)
        biosphere_excs = [
            exc
            for exc in dataset["exchanges"]
            if exc["type"] == "biosphere"
            and exc["name"] in relevant
            and self._emission_selected(dataset, exc, sector)
        ]

        # Keep the idempotence guard fixed for this activity pass. Updating the
        # log inside the loop must not skip later compartments of the same pollutant.
        previously_processed = frozenset(dataset.get("log parameters", {}))
        for exc in biosphere_excs:
            gains_pollutant = self.ei_pollutants[exc["name"]]
            scaling_factor = self.find_gains_emissions_change(
                pollutant=gains_pollutant,
                location=(
                    dataset["location"]
                    if dataset["location"] in regions
                    else self.ecoinvent_to_iam_loc[dataset["location"]]
                ),
                sector=sector,
            )

            if 1 > scaling_factor > 0:
                if gains_pollutant not in previously_processed:
                    rescale_exchange(exc, scaling_factor, remove_uncertainty=False)

                    logp = dataset.setdefault("log parameters", {})
                    if "GAINS sector" not in logp:
                        logp["GAINS sector"] = sector
                    logp[gains_pollutant] = scaling_factor

        return dataset

    @lru_cache
    def find_gains_emissions_change(
        self, pollutant: str, location: str, sector: str
    ) -> Union[ndarray, float]:
        """
        Return the relative change in emissions compared to 2020
        for a given pollutant, location and sector.
        :param pollutant: name of pollutant
        :param sector: name of technology/sector
        :param location: location of emitting dataset
        :model: GAINS model
        :return: a
        """

        if not hasattr(self, "_gains_factor_values"):
            self._compile_gains_factor_lookup()

        sf = self._gains_factor_values[
            self._gains_region_index[location],
            self._gains_pollutant_index[pollutant],
            self._gains_sector_index[sector],
        ].item()

        if np.isnan(sf) or sf == 0.0:
            return 1.0

        return float(sf)

    def write_log(self, dataset, status="created"):
        """Record a structured emissions provenance event."""

        record_change_event(self, dataset, status, sector="emissions")
