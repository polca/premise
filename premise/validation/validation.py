"""
This module contains classes for validating datasets after they have been transformed.
"""

import csv
import math
from collections import defaultdict
from functools import cached_property, lru_cache

import numpy as np
import pandas as pd
import yaml
from ..transport.car_energy import car_class, fuel_balance, fuel_spec, minimum_energy
from ..inventory.inventory_normalization import (
    normalize_inventory_numeric_types,
    normalize_inventory_uncertainty,
    normalize_exact_deterministic_exchange_duplicates,
)

from ..core.filesystem_constants import DATA_DIR
from ..export.export_payload import (
    mark_prepared_export_inventory,
    normalize_activity_parameters,
    prepare_fast_exchange_payload,
)
from ..iam.geomap import Geomap
from ..iam.electricity_mix import (
    electricity_market_name,
    electricity_market_periods,
    electricity_window_average,
    is_residential_solar,
)
from ..core.logger import create_logger
from ..inventory.inventory_imports import (
    find_biosphere_flow_code,
    get_biosphere_code,
    get_classification_entry,
    get_classifications,
    get_correspondence_bio_flows,
)
import country_converter as coco
import wurst.searching as ws
from ..iam.marginal_mixes import consequential_method

from .validation_framework import (
    VALIDATION_RULESET_VERSION,
    ActivitySelector,
    InventoryGraphValidator,
    PremiseValidationError,
    ValidationCertificate,
    ValidationIntent,
    ValidationIssue,
    ValidationPhaseResult,
    ValidationReport,
    ValidationRuleResult,
    ValidationSuppression,
    inventory_activity_fingerprints,
    inventory_cycle_signatures,
    inventory_store_fingerprint,
)

__all__ = [
    "VALIDATION_RULESET_VERSION",
    "ActivitySelector",
    "InventoryGraphValidator",
    "PremiseValidationError",
    "ValidationCertificate",
    "ValidationIntent",
    "ValidationIssue",
    "ValidationPhaseResult",
    "ValidationReport",
    "ValidationRuleResult",
    "ValidationSuppression",
    "inventory_activity_fingerprints",
    "inventory_cycle_signatures",
    "inventory_store_fingerprint",
]

logger = create_logger("validation")


def _export_numeric_scalar(value):
    """Return the scalar the fast writer can serialize, or ``None``."""

    if isinstance(value, (bool, np.bool_)):
        return None
    if isinstance(value, np.ndarray):
        if value.size != 1:
            return None
        value = value.reshape(-1)[0]
    if isinstance(value, np.generic):
        value = value.item()
    if not isinstance(value, (int, float)):
        return None
    return value


def _exchange_export_fields(exchange):
    """Return the fields shared by export preparation and schema checks."""

    accessor = getattr(exchange, "_premise_export_fields", None)
    if accessor is not None:
        return accessor()
    return (
        exchange.get("type"),
        exchange.get("name"),
        exchange.get("product"),
        exchange.get("location"),
        exchange.get("unit"),
        exchange.get("amount"),
        exchange.get("categories"),
        exchange.get("input"),
    )


def independent_consequential_mix(iam_data, sector, year):
    """Recompute a marginal vector from the pre-transformation IAM market data."""

    inputs = getattr(iam_data, "_validation_market_inputs", {})
    raw = inputs.get(sector)
    if raw is None:
        return None
    cache = getattr(iam_data, "_validation_market_oracles", None)
    if cache is None:
        cache = iam_data._validation_market_oracles = {}
    key = (sector, int(year), repr(getattr(iam_data, "system_model_args", None)))
    if key not in cache:
        oracle = consequential_method(
            raw.copy(deep=True),
            int(year),
            getattr(iam_data, "system_model_args", None),
            sector,
        )
        cache[key] = oracle.bfill(dim="year").fillna(0)
    return cache[key]


@lru_cache(maxsize=1)
def load_electricity_keys():
    # load electricity keys from data/utils/validation/electricity.yaml

    with open(DATA_DIR / "utils/validation/electricity.yaml", encoding="utf-8") as f:
        electricity_keys = yaml.safe_load(f)

    return electricity_keys


@lru_cache(maxsize=1)
def load_waste_keys():
    # load waste keys from data/utils/validation/waste flows.yaml

    with open(DATA_DIR / "utils/validation/waste flows.yaml", encoding="utf-8") as f:
        waste_keys = yaml.safe_load(f)

    return waste_keys


@lru_cache(maxsize=1)
def load_waste_flows_exceptions():
    # load waste flows exceptions.yaml from data/utils/validation/waste flows exceptions.yaml

    with open(
        DATA_DIR / "utils/validation/waste flows exceptions.yaml", encoding="utf-8"
    ) as f:
        waste_flows_exceptions = yaml.safe_load(f)

    return waste_flows_exceptions


@lru_cache(maxsize=1)
def load_circular_exceptions():
    # load circular exceptions.yaml from data/utils/validation/circular exceptions.yaml.yaml

    with open(
        DATA_DIR / "utils/validation/circular exceptions.yaml", encoding="utf-8"
    ) as f:
        circular_exceptions = yaml.safe_load(f)

    return circular_exceptions


@lru_cache(maxsize=1)
def load_car_exhaust_pollutants():
    fp = DATA_DIR / "transport" / "car" / "EF_HBEFA42_exhaust.csv"
    nested_dict = {}

    with open(str(fp), mode="r") as file:
        # Create a CSV reader object
        csv_reader = csv.DictReader(file)

        # Iterate through each row in the CSV
        for row in csv_reader:
            powertrain = row["powertrain"]
            euro_class = row["euro_class"]
            component = row["component"]
            value = float(row["value"])

            # Build the nested dictionary
            if powertrain not in nested_dict:
                nested_dict[powertrain] = {}

            if euro_class not in nested_dict[powertrain]:
                nested_dict[powertrain][euro_class] = {}

            nested_dict[powertrain][euro_class][component] = value

    return nested_dict


TRANSPORT_POLLUTANT_ALIASES = {
    "lead": {"lead", "lead ii"},
    "carbon monoxide": {
        "carbon monoxide",
        "carbon monoxide, fossil",
        "carbon monoxide, non-fossil",
    },
    "methane": {"methane", "methane, fossil", "methane, non-fossil"},
    "nmvoc": {
        "nmvoc",
        "nmvoc, non-methane volatile organic compounds",
        "non-methane hydrocarbon",
    },
    "hydrocarbon": {"hydrocarbon", "hydrocarbons"},
    "hydrocarbons": {"hydrocarbon", "hydrocarbons"},
    "particulate": {
        "particulate matter, < 2.5 um",
        "particulates, < 2.5 um",
        "particulate matters 2.5",
    },
    "dinitrogen monoxide": {"dinitrogen monoxide", "dinitrogen oxide"},
    "ethene": {"ethene", "ethylene"},
    "propene": {"propene", "propylene"},
    "pah": {
        "pah, polycyclic aromatic hydrocarbons",
        "pah polycyclic aromatic hydrocarbons",
    },
    "pah polycyclic aromatic hydrocarbons": {
        "pah, polycyclic aromatic hydrocarbons",
        "pah polycyclic aromatic hydrocarbons",
    },
}

TRANSPORT_EURO_CLASSES = {
    "EURO-III": "3",
    "EURO-IV": "4",
    "EURO-V": "5",
    "EURO-VI": "6",
    "EURO-2": "2",
    "EURO-3": "3",
    "EURO-4": "4",
    "EURO-5": "5",
    "EURO-6": "6.2",
    "EURO-6ab": "6",
}


def transport_emission_class(name):
    """Resolve the complete EURO label to the packaged coefficient key.

    Keep the existing generic car EURO-6 convention (6.2); it does not establish
    a more specific certification class. Roman VI and car 6ab are separate keys.
    """
    return TRANSPORT_EURO_CLASSES.get(name.rsplit(", ", 1)[-1])


def matches_transport_air_pollutant(exchange, pollutant):
    """Match explicit air-flow aliases, never a substring of another species."""
    categories = exchange.get("categories") or ()
    if exchange.get("type") != "biosphere" or not categories or categories[0] != "air":
        return False
    name = exchange.get("name", "").casefold()
    pollutant = pollutant.casefold()
    return name in TRANSPORT_POLLUTANT_ALIASES.get(pollutant, {pollutant})


@lru_cache(maxsize=1)
def load_truck_exhaust_pollutants():
    fp = DATA_DIR / "transport" / "truck" / "EF_HBEFA42_exhaust.csv"
    nested_dict = {}

    with open(str(fp), mode="r") as file:
        # Create a CSV reader object
        csv_reader = csv.DictReader(file)

        # Iterate through each row in the CSV
        for row in csv_reader:
            powertrain = row["powertrain"]
            euro_class = row["euro_class"]
            component = row["component"]
            size = row["size"]
            value = float(row["value"])

            # Build the nested dictionary
            if powertrain not in nested_dict:
                nested_dict[powertrain] = {}

            if euro_class not in nested_dict[powertrain]:
                nested_dict[powertrain][euro_class] = {}

            if size not in nested_dict[powertrain][euro_class]:
                nested_dict[powertrain][euro_class][size] = {}

            nested_dict[powertrain][euro_class][size][component] = value

    return nested_dict


def clean_up(exc):
    """Remove keys from ``exc`` that are not in the schema."""

    FORBIDDEN_FIELDS_TECH = [
        "categories",
    ]

    FORBIDDEN_FIELDS_BIO = ["location", "product"]

    for field in list(exc.keys()):
        if exc[field] is None or exc[field] == "None":
            del exc[field]
            continue

        if exc["type"] == "biosphere" and field in FORBIDDEN_FIELDS_BIO:
            del exc[field]
        if exc["type"] == "technosphere" and field in FORBIDDEN_FIELDS_TECH:
            del exc[field]

    return exc


def _load_mining_shares_mapping_for_validation(ei_version):
    """
    Minimal local loader to avoid importing metals.py and creating a cycle.
    Mirrors the basic behavior of load_mining_shares_mapping used for checks.
    """
    fp = DATA_DIR / "metals" / "mining_shares_mapping.xlsx"

    if ei_version == "3.11":
        df = pd.read_excel(fp, sheet_name="ei311")
    elif ei_version == "3.12":
        df = pd.read_excel(fp, sheet_name="ei312")
    else:
        df = pd.read_excel(fp, sheet_name="ei310")

    df.columns = df.columns.str.replace("Year ", "", regex=False)
    return df


def convert_numpy_generics_to_float(
    records, *, in_place: bool = False, convert_keys: bool = False
) -> list:
    """
    Convert NumPy scalars to Python floats in nested dictionaries and sequences.

    NumPy booleans become 0.0 or 1.0. Arrays and other values remain unchanged.

    :param records: List of dictionaries to sanitize.
    :param in_place: If True, modify the input records in place. If False,
        return a new sanitized copy.
    :param convert_keys: Convert NumPy keys to floats and stringify float keys.
        Copying also stringifies existing float keys. In-place keys are rewritten
        only in dictionaries containing a NumPy key.
    :return: Sanitized list of dictionaries.
    """

    def _sanitize(obj):
        if isinstance(obj, np.generic):
            return float(obj)

        if isinstance(obj, dict):
            if in_place and not (
                convert_keys and any(isinstance(k, np.generic) for k in obj.keys())
            ):
                for k in list(obj.keys()):
                    obj[k] = _sanitize(obj[k])
                return obj

            if convert_keys:
                new_obj = {}
                for k, v in obj.items():
                    new_k = float(k) if isinstance(k, np.generic) else k
                    if isinstance(new_k, float):
                        new_k = str(new_k)
                    new_obj[new_k] = _sanitize(v)
            else:
                return {k: _sanitize(v) for k, v in obj.items()}

            if in_place:
                obj.clear()
                obj.update(new_obj)
                return obj
            return new_obj

        if isinstance(obj, list):
            if in_place:
                for i in range(len(obj)):
                    obj[i] = _sanitize(obj[i])
                return obj
            else:
                return [_sanitize(v) for v in obj]

        if isinstance(obj, tuple):
            return tuple(_sanitize(v) for v in obj)

        if isinstance(obj, set):
            return {_sanitize(v) for v in obj}

        # Anything else (including numpy arrays) left as-is
        return obj

    return _sanitize(records)


class FastExportSession:
    """Normalize and validate one exporter graph with one shared index/pass."""

    _VALID_EXCHANGE_TYPES = frozenset({"production", "technosphere", "biosphere"})
    _ACTIVITY_FIELDS = (
        "name",
        "reference product",
        "location",
        "unit",
        "code",
        "database",
        "exchanges",
    )

    def __init__(self, validator):
        self.validator = validator
        self.database = validator.database
        self.db_name = validator.db_name
        self.biosphere_name = validator.biosphere_name

    def _provider_index(self):
        counts = {}
        codes = {}
        for dataset in self.database:
            key = (
                dataset.get("name"),
                dataset.get("reference product"),
                dataset.get("location"),
                dataset.get("unit"),
            )
            counts[key] = counts.get(key, 0) + 1
            codes.setdefault(key, set()).add(dataset.get("code"))
        return counts, codes

    @staticmethod
    def _valid_input(exchange_input, database_name, provider_codes):
        return (
            isinstance(exchange_input, (tuple, list))
            and len(exchange_input) == 2
            and exchange_input[0] == database_name
            and exchange_input[1] in provider_codes
        )

    def _normalize_provider_input(
        self,
        exchange,
        exchange_input,
        provider_count,
        provider_codes,
    ):
        normalized_input = None
        linkable_codes = {code for code in provider_codes if code is not None}
        if provider_count == 1:
            provider_code = next(iter(provider_codes))
            if provider_code is not None:
                normalized_input = self.db_name, provider_code
        elif (
            provider_count > 1
            and isinstance(exchange_input, (tuple, list))
            and len(exchange_input) == 2
            and exchange_input[1] in linkable_codes
        ):
            normalized_input = self.db_name, exchange_input[1]

        if normalized_input is None:
            exchange.pop("input", None)
        elif exchange_input != normalized_input:
            exchange["input"] = normalized_input
        return normalized_input

    def _normalize_biosphere_input(
        self, exchange, exchange_input, name, unit, categories
    ):
        if isinstance(exchange_input, (tuple, list)) and len(exchange_input) == 2:
            normalized_input = (
                self.biosphere_name,
                exchange_input[1],
            )
        else:
            normalized_input = (
                self.biosphere_name,
                self.validator._biosphere_exchange_code(name, categories or (), unit),
            )
        if exchange_input != normalized_input:
            exchange["input"] = normalized_input
        return normalized_input

    def run(self):
        provider_counts, provider_codes = self._provider_index()
        validator = self.validator

        for dataset in self.database:
            if dataset.get("database") != self.db_name:
                dataset["database"] = self.db_name

            missing = [
                field
                for field in self._ACTIVITY_FIELDS
                if field not in dataset or dataset[field] in (None, "")
            ]
            if missing:
                validator.log_issue(
                    dataset,
                    "export schema missing activity fields",
                    f"Activity is missing exporter fields: {missing}.",
                    issue_type="major",
                )
            if dataset.get("database") != self.db_name:
                validator.log_issue(
                    dataset,
                    "export schema database mismatch",
                    f"Activity database is {dataset.get('database')!r}; expected {self.db_name!r}.",
                    issue_type="major",
                )

            prepared_exchanges = []
            for exchange in dataset.get("exchanges", []):
                (
                    exchange_type,
                    exchange_name,
                    exchange_product,
                    exchange_location,
                    exchange_unit,
                    amount,
                    categories,
                    exchange_input,
                ) = _exchange_export_fields(exchange)

                provider_key = None
                provider_count = 0
                candidate_codes = set()
                if exchange_type in {"production", "technosphere"}:
                    provider_key = (
                        exchange_name,
                        exchange_product,
                        exchange_location,
                        exchange_unit,
                    )
                    provider_count = provider_counts.get(provider_key, 0)
                    candidate_codes = provider_codes.get(provider_key, set())
                    exchange_input = self._normalize_provider_input(
                        exchange,
                        exchange_input,
                        provider_count,
                        candidate_codes,
                    )
                elif exchange_type == "biosphere":
                    exchange_input = self._normalize_biosphere_input(
                        exchange,
                        exchange_input,
                        exchange_name,
                        exchange_unit,
                        categories,
                    )

                prepared_exchange = prepare_fast_exchange_payload(
                    exchange,
                    input_override=exchange_input,
                )
                prepared_exchanges.append(prepared_exchange)
                exchange_type = prepared_exchange.get("type")
                exchange_name = prepared_exchange.get("name")
                exchange_product = prepared_exchange.get("product")
                exchange_location = prepared_exchange.get("location")
                exchange_unit = prepared_exchange.get("unit")
                amount = prepared_exchange.get("amount")
                categories = prepared_exchange.get("categories")
                exchange_input = prepared_exchange.get("input")

                if exchange_type not in self._VALID_EXCHANGE_TYPES:
                    validator.log_issue(
                        dataset,
                        "export schema exchange type",
                        f"Exchange {exchange_name} has invalid type {exchange_type!r}.",
                        issue_type="major",
                    )
                scalar_amount = _export_numeric_scalar(amount)
                if scalar_amount is None:
                    validator.log_issue(
                        dataset,
                        "export schema amount",
                        f"Exchange {exchange_name} has non-numeric amount {amount!r}.",
                        issue_type="major",
                    )
                elif not math.isfinite(scalar_amount):
                    validator.log_issue(
                        dataset,
                        "export schema amount",
                        f"Exchange {exchange_name} has non-finite amount {amount!r}.",
                        issue_type="major",
                    )

                required = {"name", "unit", "type", "amount"}
                if exchange_type in {"production", "technosphere"}:
                    required.update({"product", "location", "input"})
                elif exchange_type == "biosphere":
                    required.update({"categories", "input"})
                values = {
                    "name": exchange_name,
                    "product": exchange_product,
                    "location": exchange_location,
                    "unit": exchange_unit,
                    "type": exchange_type,
                    "amount": amount,
                    "categories": categories,
                    "input": exchange_input,
                }
                missing_exchange = [
                    field for field in required if values.get(field) is None
                ]
                if missing_exchange:
                    validator.log_issue(
                        dataset,
                        "export schema missing exchange fields",
                        f"Exchange {exchange_name} is missing fields: {missing_exchange}.",
                        issue_type="major",
                    )

                if exchange_type in {"production", "technosphere"}:
                    resolves_provider = self._valid_input(
                        exchange_input,
                        self.db_name,
                        candidate_codes,
                    )
                    if provider_count != 1 and not resolves_provider:
                        validator.log_issue(
                            dataset,
                            "export schema provider cardinality",
                            f"{exchange_type.title()} exchange {provider_key} resolves to {provider_count} providers.",
                            issue_type="major",
                        )
                    elif not resolves_provider:
                        validator.log_issue(
                            dataset,
                            "export schema provider input",
                            f"{exchange_type.title()} exchange {provider_key} has an invalid input identifier.",
                            issue_type="major",
                        )
                if exchange_type == "biosphere" and self.biosphere_name is not None:
                    if not (
                        isinstance(exchange_input, (tuple, list))
                        and len(exchange_input) == 2
                        and exchange_input[0] == self.biosphere_name
                    ):
                        validator.log_issue(
                            dataset,
                            "export schema biosphere input",
                            f"Biosphere exchange {exchange_name} has an invalid input identifier.",
                            issue_type="major",
                        )

            dataset["exchanges"] = prepared_exchanges

        self.database = mark_prepared_export_inventory(self.database)
        validator.database = self.database
        return validator._finalize_logs()


class BaseDatasetValidator:
    """
    Base class for validating datasets after they have been transformed.
    """

    def __init__(
        self,
        model,
        scenario,
        year,
        regions,
        database,
        original_database=None,
        db_name=None,
        biosphere_name=None,
        version=None,
        system_model="cutoff",
        extra_regions=None,
    ):
        self.original_database = original_database
        self.database = database
        self.model = model
        self.scenario = scenario
        self.year = year
        self.regions = regions
        self.valid_regions = set(regions or []) | set(extra_regions or [])
        self.db_name = db_name
        self.geo = Geomap(model)
        self.minor_issues_log = []
        self.major_issues_log = []
        self.validation_issues = []
        self.biosphere_name = biosphere_name
        self.version = version
        self.system_model = system_model
        self.biosphere_codes = get_biosphere_code(version)
        self.classifications = get_classifications()

    @cached_property
    def _biosphere_flow_aliases(self):
        return get_correspondence_bio_flows()

    def _biosphere_exchange_code(self, name, categories, unit):
        subcompartment = categories[1] if len(categories) > 1 else "unspecified"
        key = (name, categories[0], subcompartment, unit)
        try:
            return self.biosphere_codes[key]
        except KeyError:
            code = find_biosphere_flow_code(
                self.biosphere_codes, self._biosphere_flow_aliases, key
            )
            if code is None:
                raise
            return code

    def expected_iam_location(self, location):
        """Return an IAM location without remapping an existing IAM region."""

        if location in self.regions:
            return location
        return self.geo.ecoinvent_to_iam_location(location)

    def check_matrix_squareness(self):
        """Check that unique activity and production identities have equal counts."""

        products, activities = [], []

        for ds in self.database:
            activities.append(
                (ds["name"], ds["reference product"], ds["unit"], ds["location"])
            )
            for e in ds["exchanges"]:
                if e["type"] == "production":
                    products.append((e["name"], e["product"], e["unit"], e["location"]))

        activity_count = len(set(activities))
        product_count = len(set(products))
        if activity_count != product_count:
            self.log_issue(
                {},
                "non-square matrix",
                f"Matrix is not square: {activity_count} activities, {product_count} products.",
                issue_type="major",
            )

    def check_uncertainty(self):
        MANDATORY_UNCERTAINTY_FIELDS = {
            2: {"loc", "scale"},
            3: {"loc", "scale"},
            4: {"minimum", "maximum"},
            5: {"loc", "minimum", "maximum"},
            6: {"loc", "minimum", "maximum"},
            7: {"minimum", "maximum"},
            8: {"loc", "scale", "shape"},
            9: {"loc", "scale", "shape"},
            10: {"loc", "scale", "shape"},
            11: {"loc", "scale", "shape"},
            12: {"loc", "scale", "shape"},
        }

        for ds in self.database:
            for exc in ds["exchanges"]:
                try:
                    uncertainty_type = int(exc.get("uncertainty type", 0))
                except (TypeError, ValueError, OverflowError):
                    self.log_issue(
                        ds,
                        "invalid uncertainty type",
                        f"Exchange {exc.get('name')} has an invalid uncertainty type.",
                        issue_type="major",
                    )
                    continue
                if uncertainty_type not in range(13):
                    self.log_issue(
                        ds,
                        "invalid uncertainty type",
                        f"Exchange {exc.get('name')} has unsupported uncertainty type {uncertainty_type}.",
                        issue_type="major",
                    )
                    continue
                if uncertainty_type in [0, 1]:
                    continue
                required = MANDATORY_UNCERTAINTY_FIELDS[uncertainty_type]
                if not all(field in exc for field in required):
                    self.log_issue(
                        ds,
                        "incomplete uncertainty data",
                        f"Exchange {exc.get('name')} has incomplete uncertainty data.",
                        issue_type="major",
                    )
                    continue
                parameters = [exc[field] for field in required]
                if not all(
                    isinstance(value, (int, float, np.number)) and np.isfinite(value)
                    for value in parameters
                ):
                    self.log_issue(
                        ds,
                        "invalid uncertainty data",
                        f"Exchange {exc.get('name')} has non-finite uncertainty data.",
                        issue_type="major",
                    )
                    continue
                if "scale" in required and exc["scale"] < 0:
                    self.log_issue(
                        ds,
                        "negative uncertainty scale",
                        f"Exchange {exc.get('name')} has a negative uncertainty scale.",
                        issue_type="major",
                    )
                if "minimum" in required and "maximum" in required:
                    if exc["minimum"] > exc["maximum"]:
                        self.log_issue(
                            ds,
                            "invalid uncertainty bounds",
                            f"Exchange {exc.get('name')} has minimum above maximum.",
                            issue_type="major",
                        )
                    if "loc" in required and not (
                        exc["minimum"] <= exc["loc"] <= exc["maximum"]
                    ):
                        self.log_issue(
                            ds,
                            "uncertainty loc outside bounds",
                            f"Exchange {exc.get('name')} has loc outside its bounds.",
                            issue_type="major",
                        )

    def check_datasets_integrity(self):
        # Verify no unintended loss of datasets
        original_activities = [
            (ds["name"], ds["reference product"], ds["location"])
            for ds in (self.original_database or [])
        ]

        new_activities = [
            (ds["name"], ds["reference product"], ds["location"])
            for ds in self.database
        ]

        for ds in original_activities:
            if ds not in new_activities:
                message = f"Dataset {ds} was lost during transformation"
                self.log_issue(
                    {"name": ds[0], "reference product": ds[1], "location": ds[2]},
                    "lost dataset",
                    message,
                    issue_type="major",
                )

        # Ensure no datasets have null or empty values for required keys
        required_activity_keys = [
            "name",
            "location",
            "reference product",
            "unit",
            "exchanges",
        ]
        for dataset in self.database:
            for key in required_activity_keys:
                if key not in dataset or not dataset[key]:
                    message = f"Dataset {dataset.get('name', 'Unknown')} is missing required key: {key}"
                    self.log_issue(dataset, "missing key", message, issue_type="major")

            # Making sure that every technosphere exchange has a `product` field
            for exc in dataset.get("exchanges", []):
                if exc.get("type") == "technosphere" and exc.get("product") is None:
                    candidate = [
                        x
                        for x in new_activities
                        if x[0] == exc["name"] and x[2] == exc["location"]
                    ]
                    if len(candidate) > 1:
                        message = f"Exchange {exc['name']} in {dataset['name']} has multiple possible products: {candidate}."
                        self.log_issue(
                            dataset,
                            "multiple exchange products",
                            message,
                            issue_type="major",
                        )
                    else:
                        message = f"Exchange {exc['name']} in {dataset['name']} is missing the 'product' key."
                        self.log_issue(
                            dataset,
                            "missing exchange product",
                            message,
                            issue_type="major",
                        )

    def check_for_orphaned_datasets(self):
        # check the presence of orphan datasets
        consumed_datasets = {
            (exc["name"], exc["product"], exc["location"])
            for ds in self.database
            for exc in ds.get("exchanges", [])
            if exc["type"] == "technosphere"
        }
        for dataset in self.database:
            key = (dataset["name"], dataset["reference product"], dataset["location"])
            if key not in consumed_datasets and not any(
                x in dataset["name"] for x in ["market for", "market group for"]
            ):
                message = f"Orphaned dataset found: {dataset['name']}"
                self.log_issue(dataset, "orphaned dataset", message)

    def check_new_location(self):
        original_locations = set([ds["location"] for ds in self.original_database])
        new_locations = set([ds["location"] for ds in self.database])

        for loc in new_locations:
            if loc not in original_locations:
                if loc not in self.valid_regions:
                    try:
                        self.geo.ecoinvent_to_iam_location(loc)
                    except (KeyError, ValueError):
                        message = f"New unregistered location found: {loc}"
                        self.log_issue(
                            {"location": loc},
                            "new location",
                            message,
                            issue_type="major",
                        )

    def validate_dataset_structure(self):
        # Check that all datasets have a list of exchanges and each exchange has a type
        for dataset in self.database:
            if not isinstance(dataset.get("exchanges"), list):
                message = (
                    f"Dataset {dataset['name']} does not have a list of exchanges."
                )
                self.log_issue(
                    dataset, "missing exchanges", message, issue_type="major"
                )

            for exchange in dataset.get("exchanges", []):
                if "type" not in exchange:
                    message = f"Exchange in dataset {dataset['name']} is missing the 'type' key."
                    self.log_issue(
                        dataset, "missing exchange type", message, issue_type="major"
                    )

                if "amount" not in exchange:
                    self.log_issue(
                        dataset,
                        "missing exchange amount",
                        f"Exchange in dataset {dataset['name']} is missing the 'amount' key.",
                        issue_type="major",
                    )
                elif not isinstance(exchange["amount"], (int, float, np.number)):
                    self.log_issue(
                        dataset,
                        "invalid exchange amount",
                        f"Exchange in dataset {dataset['name']} has a non-numeric amount.",
                        issue_type="major",
                    )
                elif not np.isfinite(exchange["amount"]):
                    self.log_issue(
                        dataset,
                        "non-finite exchange amount",
                        f"Exchange in dataset {dataset['name']} has a non-finite amount.",
                        issue_type="major",
                    )

            # if list of exchanges is 2, and the two exchanges are identical
            if len(dataset.get("exchanges", [])) == 2:
                if (
                    dataset["exchanges"][0]["name"],
                    dataset["exchanges"][0].get("product"),
                    dataset["exchanges"][0].get("location"),
                ) == (
                    dataset["exchanges"][1]["name"],
                    dataset["exchanges"][1].get("product"),
                    dataset["exchanges"][1].get("location"),
                ):
                    message = f"Dataset {dataset['name']} has two identical exchanges."
                    self.log_issue(
                        dataset, "identical exchanges", message, issue_type="major"
                    )

    def verify_data_consistency(self):
        # Check for negative amounts in exchanges that should only have positive amounts
        WASTE_KEYS = load_waste_keys()
        non_negative_exchanges = load_waste_flows_exceptions()

        for dataset in self.database:
            for exchange in dataset.get("exchanges", []):
                if exchange.get("amount", 0) < 0 and exchange["type"] == "production":
                    # check that `name` and `product` field of `exchange`
                    # do not contain substring in `WASTE_KEYS`
                    if not any([x in exchange["name"].lower() for x in WASTE_KEYS]):
                        if not any(
                            [x in exchange["product"].lower() for x in WASTE_KEYS]
                        ):
                            message = f"Dataset {dataset['name']} has a negative production amount."
                            self.log_issue(dataset, "negative production", message)

                if (
                    any(item in WASTE_KEYS for item in exchange["name"].split())
                    and exchange["type"] == "technosphere"
                    and exchange["unit"]
                    not in ["megajoule", "kilowatt hour", "ton kilometer"]
                    and exchange["name"] not in non_negative_exchanges
                ):
                    if exchange.get("amount", 0) > 0:
                        message = f"Positive technosphere amount for a possible waste exchange {exchange['name']}, {exchange['amount']}."
                        self.log_issue(dataset, "positive waste", message)

    def check_relinking_logic(self):
        # Verify that technosphere exchanges link to existing datasets
        dataset_names = {
            (ds["name"], ds["reference product"], ds["location"])
            for ds in self.database
        }
        for dataset in self.database:
            for exchange in dataset.get("exchanges", []):
                if (
                    exchange["type"] == "technosphere"
                    and (
                        exchange["name"],
                        exchange["product"],
                        exchange["location"],
                    )
                    not in dataset_names
                ):
                    message = f"Dataset {dataset['name']} in {dataset['location']} links to a non-existing dataset: {exchange['name']} in {exchange['location']}."
                    self.log_issue(
                        dataset, "non-existing dataset", message, issue_type="major"
                    )

    def check_for_duplicates(self):
        """Reject exact duplicate records without deleting semantic duplicates."""

        seen: dict[str, dict] = {}
        for dataset in self.database:
            fingerprint = repr(dataset)
            if fingerprint in seen:
                key = (
                    dataset.get("name"),
                    dataset.get("reference product"),
                    dataset.get("location"),
                )
                self.log_issue(
                    dataset,
                    "exact duplicate activity",
                    f"Exact accidental duplicate activity record found: {key}.",
                    issue_type="major",
                )
            else:
                seen[fingerprint] = dataset

    def check_for_circular_references(self):
        circular_exceptions = load_circular_exceptions()
        for dataset in self.database:
            key = (dataset["name"], dataset["reference product"], dataset["location"])
            for exchange in dataset["exchanges"]:
                if (
                    exchange["type"] == "technosphere"
                    and (
                        exchange["name"],
                        exchange.get("product"),
                        exchange.get("location"),
                    )
                    == key
                ):
                    if (
                        exchange["amount"] >= 0.2
                        and dataset["name"] not in circular_exceptions
                    ):
                        message = f"Dataset {dataset['name']} potentially has a circular reference to itself."
                        self.log_issue(dataset, "circular reference", message)

    def check_database_name(self):
        """Check export identifiers without changing activity or exchange fields."""
        for ds in self.database:
            if self.db_name is not None and ds.get("database") != self.db_name:
                self.log_issue(
                    ds,
                    "incorrect database name",
                    f"Activity database is {ds.get('database')!r}, expected {self.db_name!r}.",
                    issue_type="major",
                )
            for exc in ds["exchanges"]:
                if exc["type"] == "biosphere":
                    exchange_input = exc.get("input")
                    if self.biosphere_name is not None and (
                        not isinstance(exchange_input, (tuple, list))
                        or len(exchange_input) != 2
                        or exchange_input[0] != self.biosphere_name
                    ):
                        self.log_issue(
                            ds,
                            "incorrect biosphere database",
                            f"Biosphere exchange {exc.get('name')} has an invalid input identifier.",
                            issue_type="major",
                        )

    def remove_unused_fields(self):
        """
        Remove fields which have no values from each dataset in database.
        """

        for dataset in self.database:
            for key in list(dataset.keys()):
                if dataset[key] is None:
                    del dataset[key]

    def correct_fields_format(self):
        """
        Correct the format of some fields.
        """

        for dataset in self.database:
            if "parameters" in dataset:
                normalize_activity_parameters(dataset)
                if not isinstance(dataset["parameters"], list):
                    dataset["parameters"] = [dataset["parameters"]]
            if "categories" in dataset:
                if not isinstance(dataset["categories"], tuple):
                    dataset["categories"] = tuple(dataset["categories"])

            # remove fields that are None
            for key, value in list(dataset.items()):
                if value is None:
                    del dataset[key]

        normalize_inventory_numeric_types(self.database)

        # we also want to remove any numpy generics
        # that would prevent json serialization
        self.database = convert_numpy_generics_to_float(
            self.database,
            in_place=getattr(self, "_correct_fields_in_place", False),
        )

    def check_amount_format(self):
        """
        Check that numeric fields are finite and exporter-compatible.
        """

        for dataset in self.database:
            for exc in dataset["exchanges"]:
                amount = exc.get("amount")
                if not isinstance(amount, (int, float, np.number)) or isinstance(
                    amount, (bool, np.ndarray)
                ):
                    self.log_issue(
                        dataset,
                        "invalid amount format",
                        f"Exchange {exc.get('name')} has invalid amount {amount!r}.",
                        issue_type="major",
                    )
                elif not np.isfinite(amount):
                    self.log_issue(
                        dataset,
                        "non-finite amount",
                        f"Exchange {exc.get('name')} has non-finite amount {amount!r}.",
                        issue_type="major",
                    )

            for k, v in dataset.items():
                if isinstance(v, dict):
                    for _, value in v.items():
                        if isinstance(value, np.ndarray):
                            self.log_issue(
                                dataset,
                                "invalid dataset numeric format",
                                "Dataset metadata contains a NumPy array.",
                                issue_type="major",
                            )

            for e in dataset["exchanges"]:
                for _, value in e.items():
                    if isinstance(value, np.ndarray):
                        self.log_issue(
                            dataset,
                            "invalid exchange numeric format",
                            f"Exchange {e.get('name')} contains a NumPy array.",
                            issue_type="major",
                        )

    def reformat_parameters(self):
        for ds in self.database:
            params = ds.get("parameters", None)

            if params is not None:
                # Normalize to a list
                if isinstance(params, dict):
                    # dict of {name: amount}
                    params = [{"name": k, "amount": v} for k, v in params.items()]

                elif not isinstance(params, list):
                    # single scalar / object -> wrap
                    params = [params]

                # Now params is a list (maybe empty)
                if params:
                    first = params[0]

                    # Case A: list of dicts like [{"a": 1}, {"b": 2}]
                    # but avoid reprocessing already-normalized [{"name": ..., "amount": ...}]
                    if isinstance(first, dict) and not {"name", "amount"}.issubset(
                        first
                    ):
                        params = [
                            {"name": k, "amount": v}
                            for o in params
                            if isinstance(o, dict)
                            for k, v in o.items()
                        ]

                ds["parameters"] = params

            # Remove None-valued keys
            for key, value in list(ds.items()):
                if value is None:
                    del ds[key]

            if not getattr(self, "_defer_exchange_cleanup", False):
                ds["exchanges"] = [clean_up(exc) for exc in ds["exchanges"]]

    def add_missing_classifications(self):

        missing_classifications = []

        for ds in self.database:
            if not ds.get("classifications"):
                classification = get_classification_entry(
                    self.classifications, ds["name"], ds["reference product"]
                )
                if classification:
                    ds["classifications"] = [
                        (
                            "ISIC rev.4 ecoinvent",
                            classification["ISIC rev.4 ecoinvent"],
                        ),
                        (
                            "CPC",
                            classification["CPC"],
                        ),
                    ]
                else:
                    missing_classifications.append(
                        [ds["name"], ds["reference product"]]
                    )

        with open("missing_classifications.csv", "w") as f:
            writer = csv.writer(f)
            writer.writerow(["name", "reference product"])
            for row in missing_classifications:
                writer.writerow(row)

    def log_issue(
        self,
        dataset,
        reason,
        message,
        issue_type="minor",
        *,
        checked_object_count=1,
        expected=None,
        actual=None,
    ):

        if issue_type == "minor":
            log = self.minor_issues_log
        else:
            log = self.major_issues_log

        entry = {
            "name": dataset.get("name"),
            "reference product": dataset.get("reference product"),
            "location": dataset.get("location"),
            "severity": issue_type,
            "reason": reason,
            "message": message,
        }
        log.append(entry)
        stable_reason = "".join(
            character if character.isalnum() else "_" for character in reason.upper()
        ).strip("_")
        validation_issues = getattr(self, "validation_issues", None)
        if validation_issues is None:
            validation_issues = self.validation_issues = []
        validation_issues.append(
            ValidationIssue(
                rule_id=f"LEGACY.{stable_reason}",
                severity="warning" if issue_type == "minor" else "error",
                message=message,
                checked_object_count=checked_object_count,
                expected=expected,
                actual=actual,
                activity_key=(
                    dataset.get("name"),
                    dataset.get("reference product"),
                    dataset.get("location"),
                ),
            )
        )

    def save_log(self):
        # Save the validation log
        for entry in self.minor_issues_log + self.major_issues_log:
            logger.info(
                f"{self.model}|{self.scenario}|{self.year}|"
                f"{entry['name']}|{entry['reference product']}|"
                f"{entry['location']}|{entry['severity']}|{entry['reason']}|{entry['message']}"
            )

    def run_all_checks(self):
        """Run a strictly read-only complete export validation pass."""

        self.check_datasets_integrity()
        self.check_matrix_squareness()
        self.validate_dataset_structure()
        self.verify_data_consistency()
        self.check_relinking_logic()
        self.check_new_location()
        self.check_for_orphaned_datasets()
        self.check_for_duplicates()
        self.check_for_circular_references()
        self.check_database_name()
        self.check_amount_format()
        self.check_uncertainty()
        return self._finalize_logs()

    def run_fast_export_checks(self):
        """
        Backwards-compatible name for the exporter-specific schema pass.
        """

        return self.run_export_schema_checks()

    def run_fast_export_session(self):
        """Prepare and validate Brightway fields in one indexed traversal."""

        report = FastExportSession(self).run()
        return self.database, report

    def run_export_schema_checks(self):
        """Validate normalized exporter fields in one read-only streaming pass."""

        valid_types = {"production", "technosphere", "biosphere"}
        providers = {}
        provider_codes = {}
        for dataset in self.database:
            key = (
                dataset.get("name"),
                dataset.get("reference product"),
                dataset.get("location"),
                dataset.get("unit"),
            )
            providers[key] = providers.get(key, 0) + 1
            provider_codes.setdefault(key, set()).add(dataset.get("code"))
        for dataset in self.database:
            missing = [
                field
                for field in (
                    "name",
                    "reference product",
                    "location",
                    "unit",
                    "code",
                    "database",
                    "exchanges",
                )
                if field not in dataset or dataset[field] in (None, "")
            ]
            if missing:
                self.log_issue(
                    dataset,
                    "export schema missing activity fields",
                    f"Activity is missing exporter fields: {missing}.",
                    issue_type="major",
                )
            if self.db_name is not None and dataset.get("database") != self.db_name:
                self.log_issue(
                    dataset,
                    "export schema database mismatch",
                    f"Activity database is {dataset.get('database')!r}; expected {self.db_name!r}.",
                    issue_type="major",
                )
            for exchange in dataset.get("exchanges", []):
                exchange_type = exchange.get("type")
                if exchange_type not in valid_types:
                    self.log_issue(
                        dataset,
                        "export schema exchange type",
                        f"Exchange {exchange.get('name')} has invalid type {exchange_type!r}.",
                        issue_type="major",
                    )
                amount = exchange.get("amount")
                scalar_amount = _export_numeric_scalar(amount)
                if scalar_amount is None:
                    self.log_issue(
                        dataset,
                        "export schema amount",
                        f"Exchange {exchange.get('name')} has non-numeric amount {amount!r}.",
                        issue_type="major",
                    )
                elif not math.isfinite(scalar_amount):
                    self.log_issue(
                        dataset,
                        "export schema amount",
                        f"Exchange {exchange.get('name')} has non-finite amount {amount!r}.",
                        issue_type="major",
                    )
                required = {"name", "unit", "type", "amount"}
                if exchange_type in {"production", "technosphere"}:
                    required.update({"product", "location", "input"})
                elif exchange_type == "biosphere":
                    required.update({"categories", "input"})
                missing_exchange = [
                    field for field in required if exchange.get(field) is None
                ]
                if missing_exchange:
                    self.log_issue(
                        dataset,
                        "export schema missing exchange fields",
                        f"Exchange {exchange.get('name')} is missing fields: {missing_exchange}.",
                        issue_type="major",
                    )
                if exchange_type in {"production", "technosphere"}:
                    provider_key = (
                        exchange.get("name"),
                        exchange.get("product"),
                        exchange.get("location"),
                        exchange.get("unit"),
                    )
                    provider_count = providers.get(provider_key, 0)
                    exchange_input = exchange.get("input")
                    resolves_provider = (
                        provider_count > 0
                        and isinstance(exchange_input, (tuple, list))
                        and len(exchange_input) == 2
                        and exchange_input[0] == self.db_name
                        and exchange_input[1] in provider_codes[provider_key]
                    )
                    if provider_count != 1 and not resolves_provider:
                        self.log_issue(
                            dataset,
                            "export schema provider cardinality",
                            f"{exchange_type.title()} exchange {provider_key} resolves to {provider_count} providers.",
                            issue_type="major",
                        )
                    elif not resolves_provider:
                        self.log_issue(
                            dataset,
                            "export schema provider input",
                            f"{exchange_type.title()} exchange {provider_key} has an invalid input identifier.",
                            issue_type="major",
                        )
                if exchange_type == "biosphere" and self.biosphere_name is not None:
                    exchange_input = exchange.get("input")
                    if not (
                        isinstance(exchange_input, (tuple, list))
                        and len(exchange_input) == 2
                        and exchange_input[0] == self.biosphere_name
                    ):
                        self.log_issue(
                            dataset,
                            "export schema biosphere input",
                            f"Biosphere exchange {exchange.get('name')} has an invalid input identifier.",
                            issue_type="major",
                        )
        return self._finalize_logs()

    def make_normalizer(self):
        """Return an explicit normalizer carrying the same export context."""

        return DatasetNormalizer.from_validator(self)

    def _finalize_logs(self, *, phase_id=None, phase_kind=None):
        self.save_log()
        issues_by_rule = {}
        for issue in getattr(self, "validation_issues", ()):
            issues_by_rule.setdefault(issue.rule_id, []).append(issue)
        results = tuple(
            ValidationRuleResult(
                rule_id=rule_id,
                severity=issues[0].severity,
                applicability="applicable",
                checked_object_count=sum(
                    issue.checked_object_count for issue in issues
                ),
                actual={"issue_count": len(issues)},
                issues=tuple(issues),
            )
            for rule_id, issues in sorted(issues_by_rule.items())
        )
        is_export = self.__class__ is BaseDatasetValidator and self.db_name is not None
        phase = ValidationPhaseResult(
            phase_id=phase_id
            or (
                f"export:schema:{self.db_name}"
                if is_export
                else f"sector:{self.__class__.__name__.removesuffix('Validation').lower()}"
            ),
            kind=phase_kind or ("export" if is_export else "sector"),
            rule_results=results,
        )
        report = ValidationReport(
            scenario_identity=(
                getattr(self, "model", None),
                getattr(self, "scenario", None),
                getattr(self, "year", None),
            ),
            store_generation=0,
            ruleset_version=VALIDATION_RULESET_VERSION,
            certificate_key="legacy-export-validation",
            rule_results=results,
            phase_results=(phase,),
        )
        self.report = report
        report.raise_for_errors()
        return report


class DatasetNormalizer(BaseDatasetValidator):
    """Explicit, mutating export preparation kept separate from validation."""

    @classmethod
    def from_validator(cls, validator: BaseDatasetValidator):
        normalizer = object.__new__(cls)
        normalizer.__dict__.update(validator.__dict__)
        normalizer.minor_issues_log = []
        normalizer.major_issues_log = []
        normalizer.validation_issues = []
        return normalizer

    def normalize_dataset_integrity(self) -> None:
        """Infer products from unique name/location matches and remove null metadata.

        Build the lookup only for incomplete inventories, retaining duplicate matches
        so ambiguous providers are never inferred.
        """

        activities = None
        products_by_identity = None
        for dataset in self.database:
            for exchange in dataset.get("exchanges", []):
                if (
                    exchange.get("type") == "technosphere"
                    and exchange.get("product") is None
                ):
                    if activities is None:
                        activities = [
                            (
                                ds.get("name"),
                                ds.get("reference product"),
                                ds.get("location"),
                            )
                            for ds in self.database
                        ]
                        try:
                            products_by_identity = defaultdict(list)
                            for name, product, location in activities:
                                products_by_identity[name, location].append(product)
                        except TypeError:
                            # Preserve comparison-based matching for unhashable metadata.
                            products_by_identity = None
                    try:
                        candidates = (
                            products_by_identity.get(
                                (exchange.get("name"), exchange.get("location")), ()
                            )
                            if products_by_identity is not None
                            else None
                        )
                    except TypeError:
                        candidates = None
                    if candidates is None:
                        candidates = [
                            product
                            for name, product, location in activities
                            if name == exchange.get("name")
                            and location == exchange.get("location")
                        ]
                    if len(candidates) == 1:
                        exchange["product"] = candidates[0]
        self.database = [
            {key: value for key, value in dataset.items() if value is not None}
            for dataset in self.database
        ]

    def assign_database_and_inputs(self) -> None:
        """Assign exporter database names and canonical biosphere identifiers."""

        providers = {}
        for dataset in self.database:
            key = (
                dataset.get("name"),
                dataset.get("reference product"),
                dataset.get("location"),
                dataset.get("unit"),
            )
            providers.setdefault(key, []).append(dataset)
        for dataset in self.database:
            dataset["database"] = self.db_name
            for exchange in dataset.get("exchanges", []):
                exchange_type = exchange.get("type")
                if exchange_type in {"production", "technosphere"}:
                    provider_key = (
                        exchange.get("name"),
                        exchange.get("product"),
                        exchange.get("location"),
                        exchange.get("unit"),
                    )
                    candidates = providers.get(provider_key, ())
                    exchange_input = exchange.get("input")
                    candidate_codes = {
                        candidate.get("code")
                        for candidate in candidates
                        if candidate.get("code") is not None
                    }
                    if len(candidates) == 1 and candidates[0].get("code") is not None:
                        exchange["input"] = (
                            self.db_name,
                            candidates[0]["code"],
                        )
                    elif (
                        len(candidates) > 1
                        and isinstance(exchange_input, (tuple, list))
                        and len(exchange_input) == 2
                        and exchange_input[1] in candidate_codes
                    ):
                        exchange["input"] = (self.db_name, exchange_input[1])
                    else:
                        exchange.pop("input", None)
                elif exchange_type == "biosphere":
                    exchange_input = exchange.get("input")
                    if (
                        isinstance(exchange_input, (tuple, list))
                        and len(exchange_input) == 2
                    ):
                        if exchange_input[0] != self.biosphere_name:
                            exchange["input"] = (
                                self.biosphere_name,
                                exchange_input[1],
                            )
                    else:
                        exchange["input"] = (
                            self.biosphere_name,
                            self._biosphere_exchange_code(
                                exchange["name"],
                                exchange.get("categories", ()),
                                exchange["unit"],
                            ),
                        )

    def normalize_uncertainty(self) -> None:
        """Preserve the historical uncertainty-repair order before checking."""

        normalize_inventory_uncertainty(self.database)

    def prepare_fast_export_fields(self):
        """Apply only the identifiers required by the fast Brightway writer."""

        self.assign_database_and_inputs()
        return self.database

    def normalize_database(self):
        """Apply historical export normalization without semantic validation."""

        self.normalize_dataset_integrity()
        self.assign_database_and_inputs()
        self.remove_unused_fields()
        self._correct_fields_in_place = True
        try:
            self.correct_fields_format()
        finally:
            self._correct_fields_in_place = False
        self._defer_exchange_cleanup = False
        self.reformat_parameters()
        self.add_missing_classifications()
        self.normalize_uncertainty()
        return self.database

    def check_amount_format_for_export(self) -> None:
        """Convert NumPy scalar fields exactly once for exporter compatibility."""

        normalize_inventory_numeric_types(self.database)


class BatteryValidation(BaseDatasetValidator):
    def __init__(self, model, scenario, year, regions, database, iam_data):
        super().__init__(model, scenario, year, regions, database)
        self.iam_data = iam_data

    @staticmethod
    def _battery_product(exchange):
        return str(
            exchange.get("product", exchange.get("reference product", ""))
        ).lower()

    def _check_capacity_shares(self, dataset, exchanges):
        # Shares represent installed kWh, not a battery mass in kg.
        total = sum(exc["amount"] for exc in exchanges)
        if any(exc["amount"] < 0 for exc in exchanges) or not np.isclose(
            total, 1.0, rtol=1e-3, atol=1e-8
        ):
            self.log_issue(
                dataset,
                "Incorrect market shares",
                f"Installed-capacity shares must be nonnegative and sum to 1; got {total}.",
                issue_type="major",
            )

    def _check_modular_capacity(self, dataset, exchanges, energy_density):
        # The revised recipes separate cell kg, non-cell hardware per kWh and
        # controls in units. Cell and hardware providers already include EoL.
        roles = {"cell": [], "hardware": [], "controls": []}
        unexpected = []
        for exc in exchanges:
            product = self._battery_product(exc)
            if (
                product.startswith("battery cell,")
                and "including end-of-life treatment" in product
            ):
                role, unit = "cell", "kilogram"
            elif product.startswith("battery pack component provision,"):
                role, unit = "hardware", "kilowatt hour"
            elif product.startswith(
                (
                    "battery monitoring and central control system,",
                    "battery control and cooling system,",
                    "battery auxiliaries supply and end-of-life treatment,",
                )
            ):
                role, unit = "controls", "unit"
            else:
                unexpected.append(exc["name"])
                continue
            if exc.get("unit") != unit or exc["amount"] < 0:
                unexpected.append(exc["name"])
            roles[role].append(exc)
        missing = [
            role
            for role, values in roles.items()
            if not values or sum(e["amount"] for e in values) <= 0
        ]
        if unexpected or missing:
            self.log_issue(
                dataset,
                "Invalid modular battery capacity",
                f"Expected cell kg including EoL, hardware per kWh including EoL and controls in units; missing={missing}, unexpected or incorrectly signed/unit inputs={unexpected}.",
                issue_type="major",
            )
            return
        hardware = sum(e["amount"] for e in roles["hardware"])
        if not np.isclose(hardware, 1.0, rtol=1e-3, atol=1e-8):
            self.log_issue(
                dataset,
                "Incorrect battery hardware capacity",
                f"Non-cell hardware must provide 1 kWh per installed kWh; got {hardware}.",
                issue_type="major",
            )
        target = energy_density.get(dataset["name"])
        baseline = dataset.get("log parameters", {}).get("old battery mass")
        density = dataset.get("battery cell energy density")
        expected = None
        if target is not None and baseline is not None:
            # Source-corrected cells need not have the old absolute density.
            # The transform applies relative learning to their baseline mass.
            years = sorted(target)
            current = np.interp(self.year, years, [target[y]["mean"] for y in years])
            expected = baseline * target[2020]["mean"] / current
        elif (
            target is None
            and density is not None
            and np.isfinite(density)
            and density > 0
        ):
            expected = 1.0 / density
        if expected is not None:
            mass = sum(e["amount"] for e in roles["cell"])
            if not np.isclose(mass, expected, rtol=1e-3, atol=1e-8):
                self.log_issue(
                    dataset,
                    "Incorrect battery cell mass",
                    f"Cell mass is {mass} kg/kWh; expected {expected} kg/kWh from the source mass and relative density learning.",
                    issue_type="major",
                )

    def _check_pack_capacity(self, dataset, exchanges, energy_density):
        """Validate public CLIC converters with pack kg, waste kg and controls/unit."""
        roles = {"pack": [], "waste": [], "controls": []}
        unexpected = []
        for exchange in exchanges:
            product = self._battery_product(exchange)
            if product.startswith(("battery pack,", "battery,")):
                role, unit, positive = "pack", "kilogram", True
            elif product == "used li-ion battery":
                role, unit, positive = "waste", "kilogram", False
            elif product.startswith(
                (
                    "battery monitoring and central control system,",
                    "battery control and cooling system,",
                )
            ):
                role, unit, positive = "controls", "unit", True
            else:
                unexpected.append(exchange["name"])
                continue
            if (
                exchange.get("unit") != unit
                or (exchange["amount"] > 0) != positive
                or exchange["amount"] == 0
            ):
                unexpected.append(exchange["name"])
            roles[role].append(exchange)
        missing = [role for role, rows in roles.items() if not rows]
        pack = sum(row["amount"] for row in roles["pack"])
        waste = -sum(row["amount"] for row in roles["waste"])
        if unexpected or missing or not np.isclose(pack, waste, rtol=0.0, atol=1e-8):
            self.log_issue(
                dataset,
                "Invalid separated battery pack capacity",
                f"Expected positive pack kg, equal negative waste kg, and positive controls in units; "
                f"missing={missing}, invalid={unexpected}, pack={pack}, waste={waste}.",
                issue_type="major",
            )
            return
        target = energy_density.get(dataset["name"])
        baseline = dataset.get("log parameters", {}).get("old battery mass")
        if target is not None and baseline is not None:
            years = sorted(target)
            density = np.interp(
                self.year, years, [target[year]["mean"] for year in years]
            )
            expected = baseline * target[2020]["mean"] / density
            if not np.isclose(pack, expected, rtol=1e-3, atol=1e-8):
                self.log_issue(
                    dataset,
                    "Incorrect battery pack mass",
                    f"Manufactured pack mass is {pack}; relative density learning requires {expected}.",
                    issue_type="major",
                )

    def _check_legacy_capacity(self, dataset, exchanges):
        # Retain the older manufactured-pack / equal-mass waste contract.
        # Only kg belong in this mass balance; operation energy is not mass.
        masses = [exc for exc in exchanges if exc.get("unit") == "kilogram"]
        manufactured = sum(exc["amount"] for exc in masses if exc["amount"] > 0)
        discarded = -sum(exc["amount"] for exc in masses if exc["amount"] < 0)
        if not np.isclose(manufactured - discarded, 0.0, rtol=0.0, atol=1e-8):
            self.log_issue(
                dataset,
                "EoL not balanced with battery input",
                f"Manufactured pack mass is {manufactured} kg/kWh; discarded mass is {discarded} kg/kWh.",
                issue_type="major",
            )
        if manufactured < 2:
            self.log_issue(
                dataset,
                "Energy density too high",
                f"Manufactured pack mass is {manufactured} kg/kWh, not at least 2 kg/kWh for this legacy inventory.",
                issue_type="major",
            )

    def check_battery_capacity(self):
        # Import locally: battery transforms import this validation class.
        from ..batteries.battery import load_cell_energy_density
        from ..inventory.activity_maps import expand_inventory_name_mapping

        energy_density = expand_inventory_name_mapping(
            self.database, load_cell_energy_density()
        )
        for ds in ws.get_many(
            self.database,
            ws.contains("name", "market for battery capacity"),
            ws.equals("location", "GLO"),
            ws.equals("unit", "kilowatt hour"),
        ):
            exchanges = list(ws.technosphere(ds))
            if any(
                _export_numeric_scalar(exc.get("amount")) is None
                or not np.isfinite(exc["amount"])
                for exc in exchanges
            ):
                self.log_issue(
                    ds,
                    "Invalid battery exchange amount",
                    "Battery inputs must be finite numbers.",
                    issue_type="major",
                )
                continue
            products = [self._battery_product(exc) for exc in exchanges]
            modular = any(
                product.startswith(
                    (
                        "battery cell,",
                        "battery pack component provision,",
                        "battery monitoring and central control system,",
                        "battery control and cooling system,",
                        "battery auxiliaries supply and end-of-life treatment,",
                    )
                )
                for product in products
            )
            capacity = [
                exc
                for exc, product in zip(exchanges, products)
                if product.startswith("electricity storage capacity")
                and exc.get("unit") == "kilowatt hour"
            ]
            separated_pack = any(
                product.startswith("battery pack,") for product in products
            ) or (
                modular and any(product.startswith("battery,") for product in products)
            )
            if separated_pack:
                self._check_pack_capacity(ds, exchanges, energy_density)
            elif modular:
                self._check_modular_capacity(ds, exchanges, energy_density)
            elif capacity:
                if len(capacity) != len(exchanges):
                    self.log_issue(
                        ds,
                        "Invalid battery capacity market",
                        "A capacity market must supply installed-capacity kWh; non-capacity inputs cannot be summed as shares.",
                        issue_type="major",
                    )
                self._check_capacity_shares(ds, capacity)
            else:
                self._check_legacy_capacity(ds, exchanges)

    def run_battery_checks(self):
        self.check_battery_capacity()
        return self._finalize_logs()


class HeatValidation(BaseDatasetValidator):
    def __init__(self, model, scenario, year, regions, database, iam_data):
        super().__init__(model, scenario, year, regions, database)
        self.iam_data = iam_data

    def check_heat_markets_input(self):

        # Check that the sum of heat inputs in
        # the market for heat is equal to 1

        for ds in ws.get_many(
            self.database,
            ws.either(
                *[
                    ws.equals("name", name)
                    for name in (
                        "market for heat, for buildings",
                        "market for heat, district or industrial",
                        "market for heat, secondary, district or industrial",
                    )
                ]
            ),
            ws.equals("unit", "megajoule"),
            ws.equals("regionalized", True),
        ):
            total = sum(
                [
                    exc["amount"]
                    for exc in ds["exchanges"]
                    if exc["type"] == "technosphere" and exc["unit"] == "megajoule"
                ]
            )
            if not np.isclose(total, 1.0, rtol=1e-6, atol=1e-6):
                message = f"Total exchange amount is {total}, not 1.0"
                self.log_issue(
                    ds, "Incorrect market shares", message, issue_type="major"
                )

    def check_heat_conversion_efficiency(self):

        # Check that the heat conversion efficiency
        # is within the expected range

        for ds in self.database:
            if (
                "heat" in ds["name"]
                and ds["unit"] == "megajoule"
                and not any(
                    x in ds["name"]
                    for x in [
                        "heat pump",
                        "heat recovery",
                        "heat storage",
                        "treatment of",
                        "market for",
                        "market group for",
                        "frozen legacy mix",
                        "nuclear cogeneration",
                    ]
                )
                and ds["location"] in self.regions
            ):

                expected_co2 = 0.0

                energy = sum(
                    [
                        exc["amount"]
                        for exc in ds["exchanges"]
                        if exc["unit"] == "megajoule" and exc["type"] == "technosphere"
                    ]
                )
                energy += sum(
                    [
                        exc["amount"]
                        for exc in ds["exchanges"]
                        if exc["unit"] == "megajoule"
                        and exc["type"] == "biosphere"
                        and exc["name"].startswith("Energy")
                    ]
                )

                # add input of coal
                coal = sum(
                    [
                        exc["amount"] * 26.4
                        for exc in ds["exchanges"]
                        if "hard coal" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "kilogram"
                    ]
                )

                expected_co2 += coal * 0.098

                # add input of coal briquettes
                briquettes = sum(
                    [
                        exc["amount"]
                        for exc in ds["exchanges"]
                        if "briquettes" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "megajoule"
                    ]
                )

                expected_co2 += briquettes * 0.098

                # add input of natural gas
                nat_gas = sum(
                    [
                        exc["amount"]
                        * (
                            36
                            if exc["unit"] == "cubic meter"
                            else 46.5 if "vehicle grade" in exc["name"] else 47.5
                        )
                        for exc in ds["exchanges"]
                        if "natural gas" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] in ["cubic meter", "kilogram"]
                    ]
                )

                expected_co2 += nat_gas * 0.06

                # add input of liquefied natural gas

                lpg = sum(
                    [
                        exc["amount"]
                        * (
                            36
                            if exc["unit"] == "cubic meter"
                            else 46.5 if "vehicle grade" in exc["name"] else 47.5
                        )
                        for exc in ds["exchanges"]
                        if "liquefied petroleum gas" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] in ["cubic meter", "kilogram"]
                    ]
                )

                expected_co2 += lpg * 0.0631

                # add input of diesel
                diesel = sum(
                    [
                        exc["amount"] * 42.6
                        for exc in ds["exchanges"]
                        if "diesel" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "kilogram"
                    ]
                )

                expected_co2 += diesel * 0.0732

                # add input of light fuel oil
                light_fue_oil = sum(
                    [
                        exc["amount"] * 42.6
                        for exc in ds["exchanges"]
                        if "light fuel oil" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "kilogram"
                    ]
                )

                expected_co2 += light_fue_oil * 0.0686

                # add input of heavy fuel oil
                heavy_fuel_oil = sum(
                    [
                        exc["amount"] * 38.5
                        for exc in ds["exchanges"]
                        if "heavy fuel oil" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "kilogram"
                    ]
                )

                expected_co2 += heavy_fuel_oil * 0.0739

                # add input of biomass
                biomass = sum(
                    [
                        exc["amount"] * 16.2
                        for exc in ds["exchanges"]
                        if any(x in exc["name"] for x in ["biomass", "wood", "timber"])
                        and "ethanol" not in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "kilogram"
                    ]
                )

                expected_co2 += biomass * 0.112

                # add input of methane
                methane = sum(
                    [
                        exc["amount"]
                        * (
                            36
                            if exc["unit"] == "cubic meter"
                            else 46.5 if "vehicle grade" in exc["name"] else 47.5
                        )
                        for exc in ds["exchanges"]
                        if "methane" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] in ["kilogram", "cubic meter"]
                    ]
                )

                expected_co2 += methane * 0.06

                # add input of biogas
                biogas = sum(
                    [
                        exc["amount"] * 22.7
                        for exc in ds["exchanges"]
                        if "biogas" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "cubic meter"
                    ]
                )

                expected_co2 += biogas * 0.058

                # add input of methanol
                methanol = sum(
                    [
                        exc["amount"] * 20
                        for exc in ds["exchanges"]
                        if "methanol" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "kilogram"
                    ]
                )

                expected_co2 += methanol * 0.069

                # add input of hydrogen
                hydrogen = sum(
                    [
                        exc["amount"] * 120
                        for exc in ds["exchanges"]
                        if "hydrogen" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "kilogram"
                    ]
                )

                # add input of electricity
                electricity = sum(
                    [
                        exc["amount"] * 3.6
                        for exc in ds["exchanges"]
                        if "electricity" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "kilowatt hour"
                    ]
                )

                energy_input = sum(
                    [
                        energy,
                        coal,
                        briquettes,
                        nat_gas,
                        lpg,
                        diesel,
                        light_fue_oil,
                        heavy_fuel_oil,
                        biomass,
                        methane,
                        biogas,
                        hydrogen,
                        methanol,
                        electricity,
                    ]
                )

                if energy_input <= 0:
                    continue

                efficiency = 1 / energy_input

                if efficiency > 1.2 and not any(
                    x in ds["name"]
                    for x in ["co-generation", "allocated", "allocation"]
                ):
                    message = f"Heat conversion efficiency is {efficiency:.2f}, expected to be less than 1.2."
                    self.log_issue(
                        ds, "heat conversion efficiency", message, issue_type="major"
                    )

                if efficiency > 3.0 and "co-generation" in ds["name"]:
                    message = f"Heat conversion efficiency is {efficiency:.2f}, expected to be less than 3.0."
                    self.log_issue(
                        ds,
                        "heat conversion efficiency",
                        message,
                        issue_type="major",
                    )

                co2 = sum(
                    [
                        exc["amount"]
                        for exc in ds["exchanges"]
                        if exc["name"].startswith("Carbon dioxide")
                        and exc["type"] == "biosphere"
                    ]
                )

                if not math.isclose(co2, expected_co2, rel_tol=0.2):
                    if "co-generation" not in ds["name"]:
                        message = f"CO2 emissions are {co2:.3f}, expected to be {expected_co2:.3f}."
                        self.log_issue(ds, "CO2 emissions", message, issue_type="major")

    def check_purchased_heat_links(self):
        """Ensure each end-use market links to secondary heat at most once."""

        for ds in ws.get_many(
            self.database,
            ws.either(
                ws.equals("name", "market for heat, for buildings"),
                ws.equals("name", "market for heat, district or industrial"),
            ),
            ws.equals("regionalized", True),
        ):
            links = [
                exc
                for exc in ws.technosphere(ds)
                if exc.get("name")
                == "market for heat, secondary, district or industrial"
                and exc.get("product") == "heat, district or industrial"
            ]
            if len(links) > 1:
                self.log_issue(
                    ds,
                    "Duplicate purchased heat link",
                    f"Found {len(links)} links to the secondary heat market.",
                    issue_type="major",
                )

    def check_heat_iam_values(self):
        """Check raw heat layers for finite, non-negative IAM volumes."""

        for attribute in (
            "buildings_heat_end_use",
            "industrial_heat_end_use",
            "secondary_heat_supply",
        ):
            array = getattr(self.iam_data, attribute, None)
            if array is None:
                continue
            if not bool(np.isfinite(array.fillna(0)).all()):
                self.log_issue(
                    {},
                    "non-finite IAM heat values",
                    f"Non-finite values found in IAM heat layer {attribute}.",
                    issue_type="major",
                )
            if bool((array.fillna(0) < 0).any()):
                self.log_issue(
                    {},
                    "negative IAM heat values",
                    f"Negative values found in IAM heat layer {attribute}.",
                    issue_type="major",
                )

    def run_heat_checks(self):
        self.check_heat_iam_values()
        self.check_heat_markets_input()
        self.check_purchased_heat_links()
        self.check_heat_conversion_efficiency()
        return self._finalize_logs()


class TransportValidation(BaseDatasetValidator):
    def __init__(self, model, scenario, year, regions, database, iam_data):
        super().__init__(model, scenario, year, regions, database)
        self.iam_data = iam_data
        self.exhaust = None

    def validate_and_normalize_exchanges(self):
        for act in [
            a
            for a in self.database
            if a["name"].startswith("transport, ")
            and ", unspecified" in a["name"]
            and "hydrogen" not in a["name"]
        ]:
            total = sum(
                exc["amount"]
                for exc in act["exchanges"]
                if exc["type"] == "technosphere"
            )
            if not np.isclose(total, 1.0, rtol=1e-3):
                message = f"Total exchange amount is {total}, not 1.0"
                self.log_issue(
                    act, "total exchange amount not 1.0", message, issue_type="major"
                )

    def check_vehicles(self):
        for act in [
            a
            for a in self.database
            if a["name"].startswith("transport, ") and ", unspecified" in a["name"]
        ]:
            # check that all transport exchanges are differently named
            names = [
                exc["name"] for exc in act["exchanges"] if exc["type"] == "technosphere"
            ]
            if len(names) != len(set(names)):
                message = "Duplicate transport exchanges"
                self.log_issue(
                    act, "duplicate transport exchanges", message, issue_type="major"
                )

    def calculate_fuel_consumption(self, ds):
        """Return fuel LHV in MJ per reference activity; reject missing fuel.

        Cars and trucks share the explicit market/market-group and unit lookup.
        A missing or unsupported fuel is not evidence of zero fuel energy.
        """
        energy = 0.0
        for exchange in ds["exchanges"]:
            if exchange.get("type") != "technosphere":
                continue
            properties = fuel_spec(exchange.get("name", ""), exchange.get("unit", ""))
            if properties is None:
                continue
            amount = float(exchange["amount"])
            if not math.isfinite(amount) or amount < 0:
                raise ValueError(
                    "Transport fuel amounts must be finite and nonnegative"
                )
            energy += amount * properties[0]
        if not math.isfinite(energy):
            raise ValueError("Transport fuel energy must be finite")
        if energy <= 0:
            raise LookupError("No positive supported transport fuel input")
        return energy

    def calculate_actual_emission(self, ds, pollutant):
        return sum(
            x["amount"]
            for x in ds["exchanges"]
            if matches_transport_air_pollutant(x, pollutant)
        )

    def validate_emissions(self, ds, actual, expected, pollutant):
        """Report a hot-factor diagnostic without changing combined emissions.

        The inherited twofold screen is a heuristic, not a calibrated bound or
        a regulatory limit. A disagreement cannot establish an inventory error:
        cold starts, evaporation, deterioration and calibration may be present.
        """
        if not all(math.isfinite(value) and value >= 0 for value in (actual, expected)):
            self.log_issue(
                ds,
                "invalid transport emission amount",
                f"{pollutant}: actual={actual}, hot reference={expected}; "
                "emission amounts and references must be finite and nonnegative.",
                issue_type="major",
            )
            return
        if actual == expected == 0.0:
            return
        if actual == 0.0:
            self.log_issue(
                ds,
                "transport emission unavailable",
                f"No positive inventory emission for {pollutant}; hot-only "
                f"reference={expected} kg per reference activity. "
                "An absent or zero flow is not a missing coefficient.",
            )
            return
        lower, upper = 0.5 * expected, 2 * expected
        # Accept numerical noise at a boundary without widening the scientific screen.
        within = lower <= actual <= upper or any(
            math.isclose(actual, bound, rel_tol=1e-6) for bound in (lower, upper)
        )
        if not within:
            self.log_issue(
                ds,
                "transport hot emission diagnostic",
                f"{pollutant}: combined inventory={actual} kg; hot-only "
                f"reference={expected} kg per reference activity. Outside "
                "the heuristic 0.5–2 × screen. Cold starts, evaporation, "
                "deterioration and model calibration are not reconstructed; "
                "this is not a like-for-like total-emission or EURO-limit check. "
                "Inventory preserved; investigate using the component inventory.",
            )

    def check_pollutant_emissions(self, vehicle_name):

        # Pre-filter datasets
        relevant_ds = [
            ds
            for ds in self.database
            if ds["name"].startswith(vehicle_name)
            and ds["location"] in self.regions
            and any(
                fuel in ds["name"] for fuel in ["gasoline", "diesel", "compressed gas"]
            )
        ]

        scope_groups = defaultdict(list)
        for ds in relevant_ds:
            parts = ds["name"].split(", ")
            if len(parts) < 3:
                continue
            powertrain = parts[-3]
            if powertrain not in self.exhaust:
                continue
            euro_class = transport_emission_class(ds["name"])
            factors = self.exhaust[powertrain].get(euro_class)
            if factors is not None and vehicle_name == "transport, freight, lorry":
                factors = factors.get(parts[-2].removesuffix(" gross weight"))
            if factors is None:
                self.log_issue(
                    ds,
                    "transport emission reference unavailable",
                    "No exact powertrain/EURO-class/size reference; "
                    "inventory preserved without selecting a neighbouring class.",
                )
                continue
            try:
                fuel_consumption = self.calculate_fuel_consumption(ds)
            except LookupError as error:
                self.log_issue(
                    ds,
                    "transport emission fuel reference unavailable",
                    f"Cannot construct a hot reference: {error}. "
                    "Inventory preserved; no zero-fuel assumption.",
                )
                fuel_consumption = None
            except (ValueError, TypeError) as error:
                self.log_issue(
                    ds,
                    "invalid transport fuel input",
                    f"Cannot construct a hot reference: {error}.",
                    issue_type="major",
                )
                fuel_consumption = None

            unavailable = []
            for pollutant, factor in factors.items():
                exchanges = [
                    x
                    for x in ds["exchanges"]
                    if matches_transport_air_pollutant(x, pollutant)
                ]
                invalid = False
                for exchange in exchanges:
                    amount = exchange.get("amount")
                    if (
                        not isinstance(amount, (int, float, np.number))
                        or not math.isfinite(amount)
                        or amount < 0
                    ):
                        self.log_issue(
                            ds,
                            "invalid transport emission amount",
                            f"{exchange['name']}: {amount!r}; expected a finite "
                            "nonnegative mass.",
                            issue_type="major",
                        )
                        invalid = True
                    if exchange.get("unit") != "kilogram":
                        self.log_issue(
                            ds,
                            "invalid transport emission unit",
                            f"{exchange['name']}: {exchange.get('unit')!r}; "
                            "expected kilogram.",
                            issue_type="major",
                        )
                        invalid = True
                if invalid:
                    continue
                if pollutant == "NMVOC":
                    unavailable.append(
                        "NMVOC is a residual/speciated flow, not the parent NMHC total"
                    )
                    continue
                if pollutant == "Hydrocarbon" and not exchanges:
                    unavailable.append(
                        "aggregate THC is not exported; named species cannot substitute for it"
                    )
                    continue
                if fuel_consumption is not None:
                    self.validate_emissions(
                        ds,
                        sum(x["amount"] for x in exchanges),
                        factor / 1000 * fuel_consumption,
                        pollutant,
                    )
            if unavailable:
                scope_groups[
                    (powertrain, euro_class, tuple(sorted(unavailable)))
                ].append(
                    {
                        "activity": {
                            field: ds.get(field)
                            for field in (
                                "name",
                                "reference product",
                                "location",
                                "unit",
                            )
                        },
                        "reason": "; ".join(sorted(unavailable))
                        + ". No aggregate was synthesized; inventory preserved.",
                    }
                )
        for (powertrain, euro_class, unavailable), decisions in scope_groups.items():
            self.log_issue(
                {"name": vehicle_name},
                "transport emission scope unavailable",
                f"Comparable hydrocarbon aggregates unavailable for {len(decisions)} "
                f"{powertrain} activities, reference EURO class {euro_class}: "
                + "; ".join(unavailable)
                + ". Inventory preserved. See this issue's actual.activity_decisions "
                "for all affected activities and reasons.",
                checked_object_count=len(decisions),
                expected="Comparable parent hydrocarbon aggregates",
                actual={
                    "vehicle_family": vehicle_name,
                    "powertrain": powertrain,
                    "euro_class": euro_class,
                    "unavailable_scopes": unavailable,
                    "affected_activity_count": len(decisions),
                    "activity_decisions": decisions,
                },
            )

    def check_vehicle_efficiency(
        self,
        vehicle_name,
        fossil_minimum=0.0,
        fossil_maximum=0.5,
        elec_minimum=0.01,
        elec_maximum=0.35,
    ):
        # check that the efficiency of the car production datasets
        # is within the expected range

        for ds in self.database:
            if "plugin" in ds["name"]:
                continue

            if ds["name"].startswith(vehicle_name) and ds["location"] in self.regions:
                if (
                    vehicle_name == "transport, passenger car"
                    and car_class(ds["name"]) is not None
                ):
                    self.check_car_fuel_energy(ds)
                    continue
                if vehicle_name == "transport, passenger car" and ds["name"].startswith(
                    "transport, passenger car, battery electric,"
                ):
                    self.check_car_electric_energy(ds, elec_minimum, elec_maximum)
                    continue
                electricity_consumption = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if (
                            x["name"].startswith("market group for electricity")
                            or x["name"].startswith("market for electricity")
                        )
                        and x["type"] == "technosphere"
                    ]
                )
                # FCEV electricity is hydrogen compression at the refuelling
                # station, not battery traction; BEV consumption bounds do not apply.
                if electricity_consumption > 0 and "fuel cell" not in ds["name"]:
                    if (
                        electricity_consumption < elec_minimum
                        or electricity_consumption > elec_maximum
                    ):
                        message = f"Electricity consumption per 100 km is incorrect: {electricity_consumption * 100}."
                        self.log_issue(
                            ds,
                            "electricity consumption too high",
                            message,
                            issue_type="major",
                        )

                fuel_consumption = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if (
                            x["name"].startswith("market for diesel")
                            or x["name"].startswith("market for petrol")
                        )
                        and x["type"] == "technosphere"
                    ]
                )

                if fuel_consumption == 0:

                    fuel_consumption += sum(
                        [
                            x["amount"]
                            * (
                                46.5
                                if "vehicle grade" in x["name"]
                                else 47.5 if x["unit"] == "kilogram" else 36
                            )
                            / 42.6
                            for x in ds["exchanges"]
                            if (
                                x["name"].startswith("market for natural gas")
                                or x["name"].startswith("market group for natural gas")
                            )
                            and x["type"] == "technosphere"
                        ]
                    )

                if fuel_consumption > 0:
                    if (
                        fuel_consumption < fossil_minimum
                        or fuel_consumption > fossil_maximum
                    ):
                        message = f"Fuel consumption per 100 km is incorrect: {fuel_consumption * 100}."
                        self.log_issue(
                            ds,
                            "fuel consumption incorrect",
                            message,
                            issue_type="major",
                        )

                        # sum the amounts of Carbon dioxide (fossil and non-fossil)
                        # and make sure it is roughly equal to 3.15 kg CO2/kg diesel
                        co2 = sum(
                            [
                                x["amount"]
                                for x in ds["exchanges"]
                                if x["name"].startswith("Carbon dioxide")
                                and x["type"] == "biosphere"
                                and x.get("categories", [None])[0] == "air"
                            ]
                        )
                        if not math.isclose(co2, 3.15 * fuel_consumption, rel_tol=0.1):
                            message = f"CO2 emissions per km are incorrect: {co2} instead of {3.15 * fuel_consumption}."
                            self.log_issue(
                                ds,
                                "CO2 emissions incorrect",
                                message,
                                issue_type="major",
                            )

    def check_car_electric_energy(self, ds, minimum=0.1, maximum=0.35):
        """Validate purchased grid energy; heuristic bounds remain warnings.

        A fixed present-day lower bound cannot certify future vehicle energy.
        Keep positive, finite, per-vehicle-km accounting mandatory without
        clipping a source inventory or its IAM efficiency trajectory.
        """
        electricity = [
            e
            for e in ds["exchanges"]
            if e.get("type") == "technosphere"
            and (
                e.get("product", "").startswith("electricity,")
                or e.get("name", "").startswith(
                    ("market for electricity", "market group for electricity")
                )
            )
        ]
        production = [e for e in ds["exchanges"] if e.get("type") == "production"]
        valid = (
            ds.get("unit") in ("kilometer", "vehicle-kilometer")
            and len(production) == 1
            and production[0].get("unit") == ds["unit"]
            and math.isfinite(production[0]["amount"])
            and production[0]["amount"] > 0
            and bool(electricity)
            and all(
                e.get("unit") == "kilowatt hour"
                and math.isfinite(e["amount"])
                and e["amount"] >= 0
                for e in electricity
            )
        )
        energy = (
            sum(e["amount"] for e in electricity) / production[0]["amount"]
            if valid
            else 0
        )
        if not valid or energy <= 0:
            self.log_issue(
                ds,
                "invalid car electricity accounting",
                "BEV requires positive finite purchased kWh per vehicle-km and one positive reference production exchange.",
                issue_type="major",
            )
        elif not minimum <= energy <= maximum:
            self.log_issue(
                ds,
                "car electricity plausibility",
                f"Purchased energy is {energy * 100} kWh/100 vehicle-km, outside the heuristic {minimum * 100}–{maximum * 100} range. Inventory preserved; review source specifications and IAM efficiency adjustment.",
            )

    def check_car_fuel_energy(self, ds):
        """Read-only, fuel-specific checks independent of the floor binding."""
        try:
            energy, expected_co2, _, production = fuel_balance(ds)
            minimum = minimum_energy(ds)
        except (ValueError, KeyError, TypeError) as error:
            self.log_issue(
                ds, "invalid car fuel accounting", str(error), issue_type="major"
            )
            return
        if (
            minimum is not None
            and energy < minimum
            and not math.isclose(energy, minimum, rel_tol=1e-12)
        ):
            self.log_issue(
                ds,
                "fuel consumption incorrect",
                f"Fuel energy is {energy} MJ/vehicle-km; minimum={minimum}.",
                issue_type="major",
            )
        # The inherited upper screen is not a physical maximum. Historical
        # IAM adjustments and vehicle size can legitimately exceed it.
        if energy > 4.26:
            self.log_issue(
                ds,
                "car fuel energy plausibility",
                f"Fuel energy is {energy} MJ/vehicle-km, above the heuristic "
                "4.26 MJ/vehicle-km screen. Inventory preserved; investigate "
                "the baseline vehicle and IAM efficiency adjustment.",
            )
        actual_co2 = (
            sum(
                exc["amount"]
                for exc in ds["exchanges"]
                if exc.get("type") == "biosphere"
                and exc.get("name", "").startswith("Carbon dioxide")
                and exc.get("categories", [None])[0] == "air"
            )
            / production
        )
        if not math.isfinite(actual_co2) or not math.isclose(
            actual_co2, expected_co2, rel_tol=0.1
        ):
            self.log_issue(
                ds,
                "CO2 emissions incorrect",
                f"Direct CO2 is {actual_co2} kg/km; fuel-specific expectation={expected_co2}. "
                "Total fossil + biogenic CO2 checked; generic market carbon split is not inferred.",
                issue_type="major",
            )

    def run_vehicle_checks(self):
        self.validate_and_normalize_exchanges()
        self.check_vehicles()

    def check_hydrogen_compression(self, vehicle_name):
        """Check documented compression electricity against current H2 purchases."""
        from ..transport.vehicle_hydrogen import (
            COMPRESSION_KEY,
            compression_electricity,
            compression_specification,
            hydrogen_amount,
        )

        for ds in self.database:
            if (
                not ds.get("name", "").startswith(vehicle_name)
                or COMPRESSION_KEY not in ds
                or ds.get("emptied", False)
            ):
                continue
            try:
                specification = compression_specification(ds)
                hydrogen = hydrogen_amount(ds, specification)
                expected = hydrogen * specification["electricity kWh per kg H2"]
                amounts = [
                    e["amount"]
                    for e in ds["exchanges"]
                    if compression_electricity(e, specification)
                ]
                if not amounts or any(not math.isfinite(x) or x < 0 for x in amounts):
                    raise ValueError("Invalid compression electricity purchases")
                if not math.isclose(
                    sum(amounts), expected, rel_tol=1e-8, abs_tol=1e-12
                ):
                    raise ValueError(
                        f"Compression electricity is {sum(amounts)} kWh; final H2 "
                        f"requires {expected} kWh"
                    )
            except (KeyError, TypeError, ValueError) as error:
                self.log_issue(
                    ds,
                    "incorrect hydrogen compression electricity",
                    str(error),
                    issue_type="major",
                )

    def check_lpg_supply(self, vehicle_type):
        """Check LPG identity, coverage and final energy/carbon independently of saved logs."""
        from ..transport.vehicle_lpg import describe_lpg_supply, services_and_providers

        services, providers = services_and_providers(self.database, vehicle_type)
        for dataset in services:
            try:
                describe_lpg_supply(dataset, providers, self)
            except (KeyError, TypeError, ValueError) as error:
                self.log_issue(
                    dataset,
                    "invalid LPG vehicle supply",
                    str(error),
                    issue_type="major",
                )

    def check_vehicle_fuel_carbon(self, vehicle_name):
        """Check the split directly against current fuel links."""
        from ..fuels.carbon import vehicle_fuel_carbon
        from ..fuels.properties import activity_key

        providers = {activity_key(ds): ds for ds in self.database}
        for ds in self.database:
            if not ds.get("name", "").startswith(vehicle_name):
                continue
            try:
                balance = vehicle_fuel_carbon(ds, providers)
            except (KeyError, TypeError, ValueError) as error:
                self.log_issue(
                    ds, "invalid vehicle fuel carbon", str(error), issue_type="major"
                )
                continue
            if balance is None:
                continue
            if balance["status"] == "unresolved":
                self.log_issue(
                    ds,
                    "vehicle fuel carbon unavailable",
                    "; ".join(balance["reasons"]),
                    issue_type="minor",
                )
                continue
            for name, field in (
                ("Carbon dioxide, fossil", "fossil CO2 kg"),
                ("Carbon dioxide, non-fossil", "non-fossil CO2 kg"),
            ):
                amounts = [
                    e["amount"]
                    for e in ds["exchanges"]
                    if e.get("type") == "biosphere"
                    and e.get("name") == name
                    and e.get("categories", (None,))[0] == "air"
                    and e.get("unit") == "kilogram"
                ]
                actual = sum(value for value in amounts if value >= 0)
                if any(
                    not math.isfinite(value) for value in amounts
                ) or not math.isclose(
                    actual, balance[field], rel_tol=1e-8, abs_tol=1e-12
                ):
                    self.log_issue(
                        ds,
                        "vehicle fuel carbon split incorrect",
                        f"{name}: {actual} kg; final linked fuel requires {balance[field]} kg.",
                        issue_type="major",
                    )


class TruckValidation(TransportValidation):

    def __init__(self, model, scenario, year, regions, database, iam_data):
        super().__init__(model, scenario, year, regions, database, iam_data)
        self.exhaust = load_truck_exhaust_pollutants()

    def run_checks(self):
        self.run_vehicle_checks()
        self.check_vehicle_fuel_carbon("transport, freight, lorry,")
        self.check_lpg_supply("truck")
        self.check_hydrogen_compression("transport, freight, lorry,")
        self.check_vehicle_efficiency(
            vehicle_name="transport, freight, lorry",
            fossil_minimum=0.0,
            fossil_maximum=0.5,
            elec_minimum=0.01,
            elec_maximum=0.9,
        )
        self.check_pollutant_emissions(vehicle_name="transport, freight, lorry")
        return self._finalize_logs()


class CarValidation(TransportValidation):

    def __init__(self, model, scenario, year, regions, database, iam_data):
        super().__init__(model, scenario, year, regions, database, iam_data)
        self.exhaust = load_car_exhaust_pollutants()

    def run_checks(self):
        self.run_vehicle_checks()
        self.check_vehicle_fuel_carbon("transport, passenger car,")
        self.check_lpg_supply("car")
        self.check_hydrogen_compression("transport, passenger car,")
        self.check_pollutant_emissions(vehicle_name="transport, passenger car")
        self.check_vehicle_efficiency(
            vehicle_name="transport, passenger car",
            fossil_minimum=0.02,
            fossil_maximum=0.1,
            elec_minimum=0.1,
            elec_maximum=0.35,
        )
        return self._finalize_logs()


class ElectricityValidation(BaseDatasetValidator):
    def __init__(
        self,
        model,
        scenario,
        year,
        regions,
        database,
        iam_data,
        technology_map=None,
        system_model="cutoff",
    ):
        super().__init__(
            model,
            scenario,
            year,
            regions,
            database,
            system_model=system_model,
        )
        self.iam_data = iam_data
        self.technology_map = technology_map or {}

    def check_complete_electricity_supplier_vectors(self):
        """Check regional generation and residential PV shares for every market period."""

        target_mix = self.iam_data.electricity_mix
        if self.system_model == "consequential":
            target_mix = independent_consequential_mix(
                self.iam_data, "electricity", self.year
            )
        if target_mix is None or not self.technology_map:
            self.log_issue(
                {},
                "missing electricity validation targets",
                "Electricity supplier-vector validation has no IAM mix or technology mapping.",
                issue_type="major",
            )
            return

        provider_to_technology = {}
        for technology, providers in self.technology_map.items():
            for provider in providers:
                provider_to_technology.setdefault(
                    (
                        provider.get("name"),
                        provider.get("reference product"),
                        provider.get("location"),
                    ),
                    technology,
                )

        periods = electricity_market_periods(self.system_model)
        regions = [region for region in self.regions if region != "World"]
        names = {
            electricity_market_name(voltage, period)
            for voltage in ("high", "low")
            for period in periods
        }
        markets = defaultdict(list)
        for dataset in self.database:
            if dataset.get("name") in names and dataset.get("location") in regions:
                markets[dataset["name"], dataset["location"]].append(dataset)

        for period in periods:
            mix = target_mix
            if "year" in target_mix.dims:
                if self.system_model == "consequential":
                    mix = target_mix.sel(year=self.year)
                else:
                    mix = electricity_window_average(target_mix, self.year, period)
            for region in regions:
                shares = {
                    str(technology): max(float(value), 0.0)
                    for technology, value in zip(
                        mix.coords["variables"].values, mix.sel(region=region).values
                    )
                }
                residential = {
                    tech: share
                    for tech, share in shares.items()
                    if is_residential_solar(tech)
                }
                generation = {
                    tech: share
                    for tech, share in shares.items()
                    if tech not in residential
                }
                for voltage, suppliers, total in (
                    ("high", generation, sum(generation.values())),
                    ("low", residential, sum(shares.values())),
                ):
                    name = electricity_market_name(voltage, period)
                    candidates = markets[name, region]
                    if len(candidates) != 1:
                        self.log_issue(
                            {
                                "name": name,
                                "reference product": f"electricity, {voltage} voltage",
                                "location": region,
                            },
                            "incorrect electricity market count",
                            f"Expected one regional electricity market, found {len(candidates)}.",
                            issue_type="major",
                        )
                        continue
                    (market,) = candidates
                    if not np.isfinite(total) or total <= 0:
                        self.log_issue(
                            market,
                            "invalid electricity target vector",
                            "IAM electricity supplier vector is empty or non-finite.",
                            issue_type="major",
                        )
                        continue
                    expected = {
                        tech: share / total for tech, share in suppliers.items()
                    }
                    self._check_electricity_market_vector(
                        market,
                        expected,
                        provider_to_technology,
                        upstream=(
                            electricity_market_name("medium", period)
                            if voltage == "low"
                            else None
                        ),
                    )

    def _check_electricity_market_vector(
        self, market, expected, provider_to_technology, upstream
    ):
        actual = defaultdict(float)
        unmatched = []
        for exchange in market["exchanges"]:
            if exchange.get("type") != "technosphere":
                continue
            key = (
                exchange.get("name"),
                exchange.get("product"),
                exchange.get("location"),
            )
            if key[2] == market["location"] and key[0] in (market["name"], upstream):
                continue
            technology = exchange.get(
                "premise electricity technology"
            ) or provider_to_technology.get(key)
            if technology in expected:
                actual[technology] += float(exchange["amount"])
            elif (
                upstream is None
                or technology is not None
                or (key[1] or "").startswith("electricity")
            ):
                unmatched.append(key)

        for technology, expected_share in expected.items():
            actual_share = actual[technology]
            if not math.isclose(
                actual_share, expected_share, rel_tol=1e-5, abs_tol=1e-8
            ):
                self.log_issue(
                    market,
                    "incorrect electricity supplier vector",
                    f"Electricity technology {technology} has share {actual_share}; expected {expected_share}.",
                    issue_type="major",
                )
        if unmatched:
            self.log_issue(
                market,
                "unmapped electricity suppliers",
                f"Electricity market contains {len(unmatched)} supplier(s) outside the declared technology mapping.",
                issue_type="major",
            )

    def check_electricity_market_composition(self):
        def _is_electricity(exc, dataset):
            return (
                exc["type"] == "technosphere"
                and exc["unit"] == "kilowatt hour"
                and "electricity" in exc.get("product")
                and exc["name"] != dataset["name"]
            )

        # checks that inputs in an electricity markets equal more or less to 1
        for dataset in self.database:
            if (
                dataset["name"].lower().startswith("market group for electricity")
                and dataset["location"] in self.regions
                and dataset["location"] != "World"
            ):
                total = sum(
                    [
                        x["amount"] if _is_electricity(x, dataset) else 0
                        for x in dataset["exchanges"]
                    ]
                )
                if total < 0.99 or total > 1.15:
                    log_params = dataset.get("log parameters", {})
                    dropped_share = log_params.get("dropped electricity share", None)
                    missing_techs = log_params.get(
                        "missing electricity technologies", ""
                    )

                    message = f"Electricity market inputs sum to {total}."
                    if dropped_share is not None:
                        message += f" Dropped technology share: {dropped_share}."
                    if missing_techs:
                        message += f" Missing supplier technologies: {missing_techs}."

                    self.log_issue(
                        dataset,
                        "electricity market not summing to 1",
                        message,
                        issue_type="major",
                    )

    def check_old_datasets(self):
        # ensure old electricity markets only have
        # one technosphere exchange
        # linking to the newly created markets

        for dataset in self.database:
            if (
                (
                    dataset["name"].lower().startswith("market group for electricity")
                    or dataset["name"].lower().startswith("market for electricity")
                )
                and not dataset.get("reference product", "").startswith(
                    "electricity storage capacity"
                )
                and dataset["location"] not in self.regions
                and not any(
                    i.lower() in dataset["name"].lower()
                    for i in [
                        "aluminium",
                        "railways",
                        "reuse",
                        "cobalt",
                        "renewable",
                        "coal",
                    ]
                )
            ):
                input_exc = [
                    x for x in dataset["exchanges"] if x["type"] == "technosphere"
                ]
                if len(input_exc) != 1:
                    message = f"Electricity market has {len(input_exc)} inputs."
                    self.log_issue(
                        dataset,
                        "old electricity market has more than one input",
                        message,
                        issue_type="major",
                    )
                else:
                    if (
                        not input_exc[0]["name"].startswith(
                            "market group for electricity"
                        )
                        or not input_exc[0]["location"] in self.regions
                    ):
                        message = "Electricity market input is incorrect."
                        self.log_issue(
                            dataset,
                            "incorrect old electricity market input",
                            message,
                            issue_type="major",
                        )

                    # check the location of the input
                    # matches the location of the dataset
                    # according to the geo-linking rules
                    self.check_geo_linking(
                        input_exc[0]["location"], dataset["location"], dataset["name"]
                    )

    def check_geo_linking(self, exc_loc, dataset_loc, dataset_name):
        # check that the location of the input
        # matches the location of the dataset
        # according to the ecoinvent-IAM geo-linking rules
        if dataset_loc in ["RER", "Europe without Switzerland", "FR"]:
            if exc_loc not in ["EUR", "WEU", "EU-15", "FRA"]:
                message = "Electricity market input has incorrect location."
                self.log_issue(
                    {"location": dataset_loc},
                    f"{dataset_name} has incorrect old electricity market input: {exc_loc}",
                    message,
                )
        if exc_loc != self.geo.ecoinvent_to_iam_location(dataset_loc):
            message = "Electricity market input has incorrect location."
            self.log_issue(
                {"location": dataset_loc},
                "incorrect old electricity market input",
                message,
            )

    def check_electricity_mix(self):
        # check that the electricity mix in the market datasets
        # corresponds to the IAM scenario projection
        vars = [
            x
            for x in self.iam_data.electricity_mix.coords["variables"].values
            if x.lower().startswith("hydro")
        ]

        if self.year in self.iam_data.electricity_mix.coords["year"].values:

            hydro_share = self.iam_data.electricity_mix.sel(
                variables=vars, year=self.year
            ).sum(dim="variables") / self.iam_data.electricity_mix.sel(
                variables=[
                    v
                    for v in self.iam_data.electricity_mix.variables.values
                    if v.lower() != "solar pv residential"
                ],
                year=self.year,
            ).sum(
                dim="variables"
            )
        else:
            hydro_share = self.iam_data.electricity_mix.sel(variables=vars).interp(
                year=self.year
            ).sum(dim="variables") / self.iam_data.electricity_mix.sel(
                variables=[
                    v
                    for v in self.iam_data.electricity_mix.variables.values
                    if v.lower() != "solar pv residential"
                ],
            ).interp(
                year=self.year
            ).sum(
                dim="variables"
            )

        for ds in self.database:
            if (
                ds["name"] == "market group for electricity, high voltage"
                and ds["location"] in self.regions
                and ds["location"] != "World"
            ):
                hydro_sum = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["name"].startswith("electricity production, hydro")
                    ]
                )

                # check that hydro_sum is roughly equal to the IAM hydro share
                share = hydro_share.sel(region=ds["location"]).values.item(0)
                if math.isclose(hydro_sum, share, rel_tol=0.1) is False:
                    message = f"Electricity market hydro share is incorrect: {hydro_sum} instead of {share}."
                    self.log_issue(
                        ds,
                        "incorrect electricity market hydro share",
                        message,
                        issue_type="major",
                    )

        # check that the sum of photovoltaic electricity input and
        # input from medium voltage electricity in the low voltage
        # market is at least 1, allowing for floating-point roundoff

        for ds in self.database:
            if (
                ds["name"] == "market group for electricity, low voltage"
                and ds["location"] in self.regions
                and ds["location"] != "World"
            ):
                pv_sum = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["name"].startswith("electricity production, photovoltaic")
                    ]
                )
                mv_sum = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["name"].startswith(
                            "market group for electricity, medium voltage"
                        )
                    ]
                )

                total_share = pv_sum + mv_sum
                if total_share < 1 and not math.isclose(
                    total_share, 1.0, rel_tol=1e-12
                ):
                    message = f"Electricity market PV and MV share is incorrect: {total_share} instead of >= 1."
                    self.log_issue(
                        ds,
                        "incorrect electricity market PV and MV share",
                        message,
                        issue_type="major",
                    )

    def _record_electricity_quality_check(
        self, checks, dataset, reason, message, values, capture_only
    ):
        """Retain comparable source/scenario measurements without changing checks."""
        key = (
            tuple(
                dataset.get(field)
                for field in ("name", "reference product", "location", "unit")
            ),
            reason,
        )
        checks.setdefault(key, []).append(values)
        if capture_only or not values["failed"]:
            return
        candidates = getattr(self, "source_electricity_checks", {}).get(key, ())
        source = candidates[0] if len(candidates) == 1 else None
        origin, change = "unresolved", "source counterpart unavailable"
        if len(candidates) > 1:
            change = "ambiguous source counterparts"
        elif source is not None:
            if source["basis"] != values["basis"]:
                change = "check boundary changed"
            elif (
                source["quality_errors"]
                or values["quality_errors"]
                or not all(math.isfinite(v["deviation"]) for v in (source, values))
            ):
                change = "invalid measurements prevent comparison"
            elif not source["failed"]:
                origin, change = "new", "new discrepancy"
            else:
                origin = "inherited"
                before, after = source["deviation"], values["deviation"]
                change = (
                    "unchanged"
                    if math.isclose(before, after, rel_tol=1e-6, abs_tol=1e-12)
                    else "worsened" if after > before else "improved"
                )
        self.log_issue(
            dataset,
            reason,
            message + f" Source comparison: {origin}; {change}.",
            expected=values["expected"],
            actual={
                "origin": origin,
                "change": change,
                "source_match_count": len(candidates),
                "source": source,
                "scenario": values,
            },
        )

    def check_efficiency(self, *, capture_only=False):
        """Check power-plant efficiency/carbon and return measured outcomes.

        ``capture_only`` records source outcomes without emitting issues. Normal
        checks compare warnings with ``source_electricity_checks`` when present.
        """

        electricity_vars = load_electricity_keys()
        checks = {}
        LHV = electricity_vars["LHV"]
        fuel_CO2 = electricity_vars["CO2"]
        exceptions = electricity_vars["exceptions"]

        from ..core.utils import get_fuel_properties
        from ..fuels.properties import PROPERTIES_KEY, activity_key

        fuel_specs = get_fuel_properties()
        dry_wood = fuel_specs["wood chips"]
        synthetic_methane = fuel_specs["methane, synthetic"]
        recycled_methane = set(synthetic_methane["ecoinvent_aliases"]["fltr"])
        units = set(electricity_vars["fuel units"])
        electricity_datasets = electricity_vars["electricity datasets"]
        efficiencies = electricity_vars["efficiencies"]
        biogenic_fuels = {"biomass", "wood chips", "biomethane"}
        fuel_properties = {
            activity_key(ds): ds[PROPERTIES_KEY]
            for ds in self.database
            if PROPERTIES_KEY in ds
        }
        carbon_origins = ("fossil", "non-fossil")

        for ds in self.database:
            if (
                ds["unit"] == "kilowatt hour"
                and any(ds["name"].startswith(x) for x in electricity_datasets)
                and not any(x in ds["name"].lower() for x in exceptions)
            ):
                fuel_energy = 0.0
                gross = dict.fromkeys(carbon_origins, 0.0)
                direct = dict.fromkeys(carbon_origins, 0.0)
                captured = dict.fromkeys(carbon_origins, 0.0)
                unclassified_capture = 0.0
                balance_errors = []

                for e in ds["exchanges"]:
                    name = e["name"].lower()
                    amount = float(e["amount"])
                    if (
                        e["type"] == "biosphere"
                        and (e.get("categories") or (None,))[0] == "air"
                    ):
                        for origin in carbon_origins:
                            if name == f"carbon dioxide, {origin}":
                                direct[origin] += amount
                        if name == "carbon dioxide" and amount:
                            balance_errors.append(
                                "Direct CO2 has no fossil or non-fossil origin."
                            )
                        continue
                    if e["type"] != "technosphere":
                        continue
                    if name.startswith("carbon dioxide, captured"):
                        origin = next(
                            (
                                origin
                                for origin in reversed(carbon_origins)
                                if f", {origin}" in name
                            ),
                            None,
                        )
                        if (
                            e.get("unit") != "kilogram"
                            or not math.isfinite(amount)
                            or amount < 0
                        ):
                            balance_errors.append(
                                f"Invalid capture input: {amount} {e.get('unit')}."
                            )
                        elif origin:
                            captured[origin] += amount
                        else:
                            unclassified_capture += amount
                        continue

                    if not amount:
                        continue
                    keys = [key for key in LHV if key in name]
                    if (
                        e["unit"] not in units
                        and e["unit"] != "megajoule"
                        or any(
                            word in name
                            for word in ("plant", "flue gas", "carbon dioxide")
                        )
                    ):
                        continue

                    properties = (
                        fuel_properties.get(activity_key(e))
                        if "location" in e
                        else None
                    )
                    if properties:
                        fuel_energy += amount * (
                            1.0
                            if e["unit"] == "megajoule"
                            else properties["reference energy MJ per unit"]
                        )
                        for origin in carbon_origins:
                            gross[origin] += (
                                amount * properties[f"{origin} CO2 kg per unit"]
                            )
                        if amount < 0 or properties["unresolved CO2 kg per unit"]:
                            balance_errors.append(
                                "The supplier's fuel carbon origin or quantity is incomplete."
                            )
                    elif keys:
                        key = max(keys, key=len)
                        dry_wood_basis = key == "wood chips" and "dry mass" in name
                        lhv = dry_wood["lhv"]["value"] if dry_wood_basis else LHV[key]
                        energy = amount * (1.0 if e["unit"] == "megajoule" else lhv)
                        fuel_energy += energy
                        origin = "non-fossil" if key in biogenic_fuels else "fossil"
                        factor = (
                            dry_wood["co2"] if dry_wood_basis else fuel_CO2.get(key)
                        )
                        if name in recycled_methane:
                            origin = "non-fossil"
                        if factor is None or not math.isfinite(energy) or energy < 0:
                            balance_errors.append(
                                "The fuel carbon factor or quantity is incomplete."
                            )
                        else:
                            gross[origin] += energy * factor

                if unclassified_capture:
                    origins = [
                        origin for origin in carbon_origins if gross[origin] > 1e-12
                    ]
                    if len(origins) == 1:
                        captured[origins[0]] += unclassified_capture
                    elif origins:
                        balance_errors.append(
                            "Captured CO2 cannot be assigned to a single fuel carbon origin."
                        )

                eff = next(
                    (
                        bounds
                        for fuel, bounds in efficiencies.items()
                        if fuel in ds["name"].lower()
                    ),
                    None,
                )
                if math.isfinite(fuel_energy) and fuel_energy > 0 and eff is not None:
                    efficiency = 3.6 / fuel_energy

                    # Float32 inventory amounts can put a boundary value
                    # slightly outside the range after conversion to efficiency.
                    within_bounds = eff["min"] <= efficiency <= eff["max"]
                    at_boundary = any(
                        math.isclose(efficiency, bound, rel_tol=1e-7)
                        for bound in (eff["min"], eff["max"])
                    )
                    self._record_electricity_quality_check(
                        checks,
                        ds,
                        "electricity efficiency possibly incorrect",
                        f"Current eff.: {efficiency}. Min: {eff['min']}. Max: {eff['max']}.",
                        {
                            "basis": "fuel-to-electricity efficiency",
                            "unit": "fraction",
                            "observed": efficiency,
                            "expected": {"min": eff["min"], "max": eff["max"]},
                            "deviation": max(
                                eff["min"] - efficiency, efficiency - eff["max"], 0.0
                            ),
                            "quality_errors": (),
                            "failed": not (within_bounds or at_boundary),
                        },
                        capture_only,
                    )

                fuelled = fuel_energy > 0
                actual_co2 = sum(direct.values())
                captured_co2 = sum(captured.values()) + (
                    unclassified_capture if not fuelled else 0
                )
                if any(not math.isfinite(value) for value in direct.values()):
                    balance_errors.append("Invalid direct CO2 amount.")
                if fuelled:
                    co2 = sum(gross.values())
                    gross_co2 = actual_co2 + captured_co2
                    deviations = []
                    for origin in carbon_origins:
                        observed = direct[origin] + captured[origin]
                        scale = max(abs(observed), abs(gross[origin]))
                        if scale:
                            deviations.append(abs(observed - gross[origin]) / scale)
                    deviation = max(deviations, default=0.0)
                    if any(amount < 0 for amount in direct.values()):
                        balance_errors.append("Negative direct residual CO2.")
                    balanced = deviation <= 0.2
                    observed, expected = gross_co2, co2
                    message = (
                        f"Gross CO2 (air + captured): {gross_co2}. Expected from fuel: {co2}. "
                        + " ".join(
                            f"{origin}: direct {direct[origin]:.6g} kg, expected "
                            f"{gross[origin] - captured[origin]:.6g} kg."
                            for origin in carbon_origins
                        )
                    )
                else:
                    # Validate the adjustment of upstream generation separately
                    # from combustion. Its emissions occur in the linked plant.
                    observed, expected = actual_co2, -captured_co2
                    scale = max(abs(observed), abs(expected))
                    deviation = abs(observed - expected) / scale if scale else 0.0
                    balanced = math.isclose(observed, expected, rel_tol=0.2)
                    message = (
                        f"Current CO2 adjustment: {observed}. Expected: {expected}. "
                        "No recognized direct fuel input; retaining the capture-credit comparison."
                    )
                    if not captured_co2 and actual_co2:
                        balance_errors.append(
                            "No direct fuel or capture input was identified."
                        )
                if balance_errors:
                    message = (
                        "CO2 balance could not be verified. "
                        + " ".join(balance_errors)
                        + " "
                        + message
                    )
                self._record_electricity_quality_check(
                    checks,
                    ds,
                    "CO2 emissions possibly incorrect",
                    message,
                    {
                        "basis": (
                            "gross combustion CO2"
                            if fuelled
                            else "upstream capture-credit adjustment"
                        ),
                        "unit": "kilogram per kilowatt hour",
                        "observed": observed,
                        "expected": expected,
                        "air_co2": actual_co2,
                        "captured_co2": captured_co2,
                        "fuel_energy_MJ": fuel_energy,
                        "deviation": deviation,
                        "quality_errors": tuple(balance_errors),
                        "failed": bool(balance_errors) or not balanced,
                    },
                    capture_only,
                )
        return checks

    def run_supplier_vector_checks(self):
        self.check_complete_electricity_supplier_vectors()
        return self._finalize_logs(phase_id="sector:electricity:supplier-vector")

    def run_electricity_checks(self, *, check_supplier_vectors=True):
        if check_supplier_vectors:
            self.check_complete_electricity_supplier_vectors()
        self.check_electricity_market_composition()
        self.check_old_datasets()
        self.check_electricity_mix()
        self.check_efficiency()
        return self._finalize_logs()


class FuelsValidation(BaseDatasetValidator):
    def __init__(
        self,
        model,
        scenario,
        year,
        regions,
        database,
        iam_data,
        technology_map=None,
        system_model="cutoff",
    ):
        super().__init__(
            model,
            scenario,
            year,
            regions,
            database,
            system_model=system_model,
        )
        self.iam_data = iam_data
        self.technology_map = technology_map or {}

    def check_consequential_fuel_supplier_vectors(self):
        """Reject average or incomplete energy vectors in consequential markets."""
        from ..fuels.properties import PROPERTIES_KEY, energy_per_unit
        from ..core.utils import get_fuel_properties

        specifications = get_fuel_properties()

        if self.system_model != "consequential":
            return
        families = (
            ("market for petrol", "petrol_blend"),
            ("market for diesel", "diesel_blend"),
            ("market group for diesel", "diesel_blend"),
            ("market for kerosene", "kerosene_blend"),
            ("market for liquefied petroleum gas", "lpg_blend"),
        )
        checked = 0
        for market_prefix, attribute in families:
            sector = {
                "petrol_blend": "petrol",
                "diesel_blend": "diesel",
                "kerosene_blend": "kerosene",
                "lpg_blend": "lpg",
            }[attribute]
            blend = independent_consequential_mix(self.iam_data, sector, self.year)
            if blend is None:
                continue
            variables = [
                str(variable)
                for variable in blend.coords["variables"].values
                if str(variable) in self.technology_map
            ]
            if not variables:
                continue
            provider_to_technology = {}
            for technology in variables:
                for provider in self.technology_map[technology]:
                    provider_to_technology.setdefault(
                        (
                            provider.get("name"),
                            provider.get("reference product"),
                            provider.get("location"),
                        ),
                        technology,
                    )
            markets = [
                dataset
                for dataset in self.database
                if dataset.get("name", "").startswith(market_prefix)
                and dataset.get("location") in self.regions
                and dataset.get("location") != "World"
                and dataset.get("regionalized", False)
            ]
            if not markets:
                self.log_issue(
                    {},
                    "missing consequential fuel market targets",
                    f"No regional {market_prefix} market was found for consequential validation.",
                    issue_type="major",
                )
                continue
            for market in markets:
                checked += 1
                target = blend.sel(region=market["location"], variables=variables)
                if "year" in target.dims:
                    if self.year in target.coords["year"].values:
                        target = target.sel(year=self.year)
                    else:
                        target = target.interp(year=self.year)
                expected = {
                    technology: max(float(value), 0.0)
                    for technology, value in zip(variables, target.values)
                }
                total = sum(expected.values())
                if not np.isfinite(total) or total <= 0:
                    self.log_issue(
                        market,
                        "invalid consequential fuel target vector",
                        f"Consequential target vector for {market['name']} is empty or non-finite.",
                        issue_type="major",
                    )
                    continue
                expected = {
                    technology: amount / total
                    for technology, amount in expected.items()
                }
                actual = {technology: 0.0 for technology in variables}
                unmatched = []
                for exchange in market["exchanges"]:
                    if exchange.get("type") != "technosphere" or exchange.get(
                        "unit"
                    ) != market.get("unit"):
                        continue
                    key = (
                        exchange.get("name"),
                        exchange.get("product"),
                        exchange.get("location"),
                    )
                    technology = exchange.get(
                        "premise market technology"
                    ) or provider_to_technology.get(key)
                    if technology is None:
                        unmatched.append(key)
                    else:
                        amount = float(exchange["amount"])
                        if PROPERTIES_KEY in market:
                            amount *= energy_per_unit(
                                technology, exchange["unit"], specifications
                            )
                            amount /= market[PROPERTIES_KEY][
                                "reference energy MJ per unit"
                            ]
                        actual[technology] += amount
                for technology, expected_share in expected.items():
                    if not math.isclose(
                        actual.get(technology, 0.0),
                        expected_share,
                        rel_tol=1e-5,
                        abs_tol=1e-8,
                    ):
                        self.log_issue(
                            market,
                            "incorrect consequential fuel supplier vector",
                            f"Fuel technology {technology} has share {actual.get(technology, 0.0)}; expected marginal share {expected_share}.",
                            issue_type="major",
                        )
                if unmatched:
                    self.log_issue(
                        market,
                        "unmapped consequential fuel suppliers",
                        f"Consequential fuel market contains {len(unmatched)} unmapped supplier(s).",
                        issue_type="major",
                    )
        if checked == 0:
            self.log_issue(
                {},
                "zero consequential fuel targets",
                "No consequential fuel supplier vector was checked.",
                issue_type="major",
            )

    def check_fuel_market_composition(self):
        from ..fuels.properties import PROPERTIES_KEY, supplied_energy

        for ds in self.database:
            if PROPERTIES_KEY not in ds:
                continue
            if ds[PROPERTIES_KEY]["unresolved CO2 kg per unit"] > 1e-12:
                self.log_issue(
                    ds,
                    "fuel carbon origin unresolved",
                    "Fuel properties retain oxidation carbon with unknown origin; inspect component provenance.",
                    issue_type="minor",
                )
            expected = ds[PROPERTIES_KEY].get(
                "upstream fuel energy MJ per unit",
                ds[PROPERTIES_KEY]["reference energy MJ per unit"],
            )
            actual = supplied_energy(ds)
            if not math.isfinite(actual) or not math.isclose(
                actual, expected, rel_tol=1e-6
            ):
                self.log_issue(
                    ds,
                    "fuel market energy does not match reference",
                    f"Fuel inputs supply {actual} MJ; reference output requires {expected} MJ.",
                    issue_type="major",
                )
        # Legacy, unannotated markets retain their previous composition check.

        fuel_market_names = [
            "market for petrol, low-sulfur",
            "market for diesel, low-sulfur",
            "market for natural gas, high pressure",
            "market for hydrogen, gaseous",
            "market for kerosene",
            "market for liquefied petroleum gas",
        ]

        for ds in self.database:
            if (
                PROPERTIES_KEY not in ds
                and any(ds["name"].startswith(x) for x in fuel_market_names)
                and ds["location"] in self.regions
                and ds["location"] != "World"
            ):
                if ds["unit"] == "cubic meter":

                    total = sum(
                        [
                            (
                                x["amount"]
                                if x["unit"] == "cubic meter"
                                else x["amount"] / 0.716
                            )
                            for x in ds["exchanges"]
                            if x["type"] == "technosphere"
                            and x["unit"] in ("kilogram", "cubic meter")
                        ]
                    )

                else:
                    total = sum(
                        [
                            x["amount"]
                            for x in ds["exchanges"]
                            if x["type"] == "technosphere"
                            and x["unit"] in ("kilogram", "cubic meter")
                        ]
                    )
                if total < 0.99 or total > 2:
                    message = f"Fuel market inputs sum to {total}."
                    self.log_issue(
                        ds,
                        "fuel market inputs do not sum to 1",
                        message,
                        issue_type="major",
                    )

    def check_empty_fuel_markets(self):

        fuel_market_names = [
            "market for petrol, low-sulfur",
            "market for diesel, low-sulfur",
            "market for hydrogen, gaseous, low pressure",
        ]

        for fuel in fuel_market_names:

            regionalized_markets = [
                d
                for d in self.database
                if d["name"] == fuel and d["location"] in self.regions
            ]

            if len(regionalized_markets) > 0:

                for ds in self.database:
                    if (
                        ds["name"].startswith(fuel)
                        and ds["location"] not in self.regions
                    ):
                        if not all(
                            e["location"] in self.regions
                            for e in ds["exchanges"]
                            if e["type"] == "technosphere"
                        ):
                            if (
                                len(
                                    [
                                        d
                                        for d in self.database
                                        if d["name"] == ds["name"]
                                        and d["location"] in self.regions
                                    ]
                                )
                                > 0
                            ):

                                message = f"Inputs may have incorrect location."
                                self.log_issue(
                                    ds,
                                    "Non-regionalized inputs",
                                    message,
                                    issue_type="major",
                                )

    def check_electrolysis_electricity_input(self):
        # check that the input of electricity for hydrogen production
        # is within the expected range

        for ds in self.database:
            if (
                ds["name"].startswith("hydrogen production")
                and "electrolysis" in ds["name"]
                and ds["location"] in self.regions
            ):
                electricity = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["type"] == "technosphere" and x["unit"] == "kilowatt hour"
                    ]
                )
                if electricity < 40 or electricity > 60:
                    message = (
                        f"Electricity use for hydrogen production is {electricity}."
                    )
                    self.log_issue(
                        ds,
                        "electricity use for hydrogen production",
                        message,
                        issue_type="major",
                    )

    def checking_linking(self):

        fuel_market_names = [
            "market for petrol, low-sulfur",
            "market group for petrol, low-sulfur",
            "market for diesel, low-sulfur",
            "market group for diesel, low-sulfur",
        ]

        regions_with_fuel_markets = set()
        for market_name in [
            "market for petrol, low-sulfur",
            "market for diesel, low-sulfur",
        ]:
            for ds in self.database:
                if ds["name"] == market_name and ds["location"] in self.regions:
                    regions_with_fuel_markets.add(ds["location"])

        for ds in self.database:
            if ds["location"] not in ["RoW", "GLO", "World"]:
                for e in ds["exchanges"]:
                    if e["type"] == "technosphere" and any(
                        e["name"].startswith(x) for x in fuel_market_names
                    ):
                        # check that the location of the input
                        # matches the location of the dataset
                        # according to the geo-linking rules
                        if ds["location"] in regions_with_fuel_markets:
                            if ds["location"] in self.regions and ds["location"]:
                                if e["location"] != ds["location"]:
                                    if e["location"] != "World":
                                        message = f"Fuel market input {e['name']} in {e['location']} has incorrect location for dataset {ds['name']} in {ds['location']}."
                                        self.log_issue(
                                            ds,
                                            "incorrect fuel market input location",
                                            message,
                                            issue_type="major",
                                        )
                            else:
                                # check that the location of the input
                                if e["location"] != self.expected_iam_location(
                                    ds["location"]
                                ):
                                    message = f"Fuel market input {e['name']} in {e['location']} has incorrect location for dataset {ds['name']} in {ds['location']}."
                                    self.log_issue(
                                        ds,
                                        "incorrect fuel market input location",
                                        message,
                                        issue_type="major",
                                    )

    def run_consequential_supplier_vector_checks(self):
        self.check_consequential_fuel_supplier_vectors()
        return self._finalize_logs(phase_id="sector:fuels:supplier-vector")

    def run_fuel_checks(self, *, check_supplier_vectors=True):
        if check_supplier_vectors:
            self.check_consequential_fuel_supplier_vectors()
        self.check_fuel_market_composition()
        self.check_empty_fuel_markets()
        self.check_electrolysis_electricity_input()
        self.checking_linking()
        return self._finalize_logs()


class SteelValidation(BaseDatasetValidator):
    def __init__(
        self, model, scenario, year, regions, database, iam_data, system_model
    ):
        super().__init__(model, scenario, year, regions, database, system_model)
        self.iam_data = iam_data
        self.system_model = system_model

    def check_steel_markets(self):
        # check that the steel markets inputs
        # equal to 1

        for ds in self.database:
            if (
                ds["name"].startswith("market for steel, ")
                and ds["location"] in self.regions
                and ds["location"] != "World"
            ):
                total = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["type"] == "technosphere" and x["unit"] == "kilogram"
                    ]
                )
                if total < 0.99 or total > 1.1:
                    message = f"Steel market inputs sum to {total}."
                    self.log_issue(
                        ds,
                        "steel market inputs do not sum to 1",
                        message,
                        issue_type="major",
                    )

            # check that the inputs of EAF steel matches the IAM projections
            if (
                ds["name"].startswith("market for steel")
                and any(x in ds["name"] for x in ["low-alloyed", "unalloyed"])
                and ds["location"] in self.regions
            ):
                if ds["location"] == "World":
                    continue

                eaf_steel = 0
                if "steel - secondary" in self.iam_data.steel_technology_mix.variables:
                    steel_variables = [
                        v
                        for v in self.iam_data.production_volumes.variables.values
                        if str(v).lower().startswith("steel")
                    ]
                    if steel_variables:
                        steel_prod = self.iam_data.production_volumes.sel(
                            variables=steel_variables,
                            region=ds["location"],
                        )

                        if (
                            self.year
                            in self.iam_data.steel_technology_mix.coords["year"].values
                        ):
                            steel_prod = steel_prod.sel(year=self.year)
                        else:
                            steel_prod = steel_prod.interp(year=self.year)

                        # Production volumes can occasionally be negative in IAM inputs.
                        # For a market share check, use non-negative steel volumes.
                        steel_prod = steel_prod.clip(min=0)
                        total_steel_prod = steel_prod.sum(dim="variables")

                        if float(total_steel_prod.values.item(0)) > 0:
                            eaf_steel = (
                                steel_prod.sel(variables="steel - secondary")
                                / total_steel_prod
                            ).values.item(0)

                total = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["type"] == "technosphere"
                        and x["unit"] == "kilogram"
                        and x["name"].startswith("steel production, electric")
                    ]
                )

                if eaf_steel > 0:
                    if self.system_model != "consequential":
                        # check that the total is roughly equal to the IAM projection
                        if math.isclose(total, eaf_steel, rel_tol=0.02) is False:
                            message = f"Input of secondary steel incorrect: {total} instead of {eaf_steel}."
                            self.log_issue(
                                ds,
                                "incorrect secondary steel market input",
                                message,
                                issue_type="major",
                            )
                    else:
                        # make sure the amount of secondary steel is 0
                        if total > 0.01:
                            message = f"Input of secondary steel is {total}."
                            self.log_issue(
                                ds,
                                "incorrect secondary steel market input. Should be zero.",
                                message,
                                issue_type="major",
                            )

    def check_empty_markets(self):

        market_names = [
            "market for steel, low-alloyed",
            "market for steel, unalloyed",
        ]

        regionalized_market_names = {
            ds["name"]
            for ds in self.database
            if ds.get("regionalized", False)
            and any(ds["name"].startswith(name) for name in market_names)
        }

        for ds in self.database:
            if (
                ds["name"] in regionalized_market_names
                and ds["location"] not in self.regions
            ):
                if not all(
                    e["location"] in self.regions
                    for e in ds["exchanges"]
                    if e["type"] == "technosphere"
                ):
                    self.log_issue(
                        ds,
                        "steel market supplier outside IAM regions",
                        f"Steel market {ds['name']} in {ds['location']} has exchanges with locations outside the IAM regions list.",
                        issue_type="major",
                    )

    def checking_linking(self):

        fuel_market_names = [
            "market for steel, low-alloyed",
            "market for steel, unalloyed",
        ]

        regionalized_market_names = {
            ds["name"]
            for ds in self.database
            if ds.get("regionalized", False)
            and any(ds["name"].startswith(name) for name in fuel_market_names)
        }

        for ds in self.database:
            if ds["name"] in regionalized_market_names:
                continue
            for e in ds["exchanges"]:
                if e["type"] == "technosphere" and any(
                    e["name"] == name for name in regionalized_market_names
                ):
                    # check that the location of the input
                    # matches the location of the dataset
                    # according to the geo-linking rules
                    if e["location"] != self.expected_iam_location(ds["location"]):
                        self.log_issue(
                            ds,
                            "incorrect steel market input location",
                            f"Steel market input {e['name']} in {e['location']} has incorrect location for dataset {ds['name']} in {ds['location']}.",
                            issue_type="major",
                        )

    def check_pig_iron_input(self):
        """
        Check that the input of "market for pig iron" in "steel production, converter, low-alloyed"
        has the correct location.
        """

        for ds in self.database:
            if (
                ds["name"].startswith(
                    "steel production, blast furnace-basic oxygen furnace"
                )
                and ds["location"] in self.regions
            ):
                pig_iron = [
                    x
                    for x in ds["exchanges"]
                    if "pig iron production" in x["name"]
                    and x["type"] == "technosphere"
                    and x["amount"] > 0
                ]
                if not pig_iron:
                    message = "No input of pig iron found."
                    self.log_issue(
                        ds,
                        "no input of pig iron",
                        message,
                        issue_type="major",
                    )
                else:
                    if pig_iron[0]["location"] != ds["location"]:
                        message = f"Input of pig iron has incorrect location: {pig_iron[0]['location']}."
                        self.log_issue(
                            ds,
                            "incorrect pig iron input location",
                            message,
                            issue_type="major",
                        )

    def check_steel_energy_use(self):
        # check that low-alloyed steel produced by EAF
        # use at least 0.4 MWh electricity per kg of steel

        for ds in self.database:
            if (
                ds["name"].startswith("steel production, electric")
                and "steel" in ds["reference product"]
                and ds["location"] in self.regions
            ):
                electricity = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["type"] == "technosphere" and x["unit"] == "kilowatt hour"
                    ]
                )
                # if electricity use is inferior to 0.39 MWh/kg
                # or superior to 0.8 MWh/kg, log a warning

                if electricity < 0.39:
                    message = f"Electricity use for steel production is too low: {electricity}."
                    self.log_issue(
                        ds,
                        "electricity use for EAF steel production too low",
                        message,
                        issue_type="major",
                    )

                if electricity > 0.8:
                    message = f"Electricity use for EAF steel production is too high: {electricity}."
                    self.log_issue(
                        ds,
                        "electricity use for steel production too high",
                        message,
                        issue_type="major",
                    )
        # check pig iron production datasets
        # against expected values

        for ds in self.database:
            if (
                ds["name"].startswith("pig iron production")
                and ds["location"] in self.regions
            ):
                energy = sum(
                    [
                        exc["amount"]
                        for exc in ds["exchanges"]
                        if exc["unit"] == "megajoule" and exc["type"] == "technosphere"
                    ]
                )
                # add input of coal
                energy += sum(
                    [
                        exc["amount"] * 26.4
                        for exc in ds["exchanges"]
                        if "hard coal" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "kilogram"
                    ]
                )

                # add input of natural gas
                energy += sum(
                    [
                        exc["amount"] * 36
                        for exc in ds["exchanges"]
                        if "natural gas" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "cubic meter"
                    ]
                )

                # add electricity inputs
                energy += sum(
                    [
                        exc["amount"] * 3.6
                        for exc in ds["exchanges"]
                        if exc["type"] == "technosphere"
                        and exc["unit"] == "kilowatt hour"
                    ]
                )

                # add hydrogen inputs
                energy += sum(
                    [
                        exc["amount"] * 120
                        for exc in ds["exchanges"]
                        if "hydrogen" in exc["name"]
                        and exc["type"] == "technosphere"
                        and exc["unit"] == "kilogram"
                    ]
                )

                if energy < 8.0:
                    message = (
                        f"Energy use for pig iron production is too low: {energy}."
                    )
                    self.log_issue(
                        ds,
                        "energy use for pig iron production too low",
                        message,
                        issue_type="major",
                    )

    def run_steel_checks(self):
        self.check_steel_markets()
        self.check_empty_markets()
        self.checking_linking()
        self.check_steel_energy_use()
        self.check_pig_iron_input()
        return self._finalize_logs()


class CementValidation(BaseDatasetValidator):
    def __init__(self, model, scenario, year, regions, database, iam_data):
        super().__init__(model, scenario, year, regions, database)
        self.iam_data = iam_data

    def check_cement_markets(self):
        # check that the cement markets inputs
        # equal to 1

        for ds in self.database:
            if (
                ds["name"].startswith("market for cement, ")
                and ds["location"] in self.regions
                and ds["location"] != "World"
            ):
                total = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["type"] == "technosphere"
                        and x["unit"] == "kilogram"
                        and "cement" in x["name"].lower()
                    ]
                )
                if total < 0.99 or total > 1.1:
                    message = f"Cement market inputs sum to {total}."
                    self.log_issue(
                        ds,
                        "cement market inputs do not sum to 1",
                        message,
                        issue_type="major",
                    )

        for ds in self.database:
            if (
                ds["name"].startswith("market for clinker, ")
                and ds["location"] in self.regions
                and ds["location"] != "World"
            ):
                total = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["type"] == "technosphere"
                        and x["unit"] == "kilogram"
                        and "clinker" in x["name"].lower()
                    ]
                )
                if total < 0.99 or total > 1.1:
                    message = f"Clinker market inputs sum to {total}."
                    self.log_issue(
                        ds,
                        "clinker market inputs do not sum to 1",
                        message,
                        issue_type="major",
                    )

    def check_empty_markets(self):

        market_names = [
            "market for clinker",
        ]

        for ds in self.database:
            if (
                any(ds["name"].startswith(x) for x in market_names)
                and ds["location"] not in self.regions
            ):
                if not all(
                    e["location"] in self.regions
                    for e in ds["exchanges"]
                    if e["type"] == "technosphere"
                ):
                    self.log_issue(
                        ds,
                        "clinker market supplier outside IAM regions",
                        f"Clinker market {ds['name']} in {ds['location']} has exchanges with locations outside the IAM regions list.",
                        issue_type="major",
                    )

    def checking_linking(self):

        fuel_market_names = [
            "market for clinker",
        ]

        for ds in self.database:
            # Non-IAM market datasets deliberately contain a vector of IAM-region
            # clinker suppliers. Their coverage is validated by
            # ``check_empty_markets``; this rule applies only to activities which
            # consume a clinker market and therefore expect one geographic match.
            if ds["name"].startswith("market for clinker"):
                continue
            for e in ds["exchanges"]:
                if e["type"] == "technosphere" and any(
                    e["name"].startswith(x) for x in fuel_market_names
                ):
                    # check that the location of the input
                    # matches the location of the dataset
                    # according to the geo-linking rules
                    if e["location"] != self.expected_iam_location(ds["location"]):
                        self.log_issue(
                            ds,
                            "incorrect clinker market input location",
                            f"Clinker market input {e['name']} in {e['location']} has incorrect location for dataset {ds['name']} in {ds['location']}.",
                            issue_type="major",
                        )

    def check_clinker_energy_use(self):
        # Check that accounted clinker fuel energy respects the practical
        # lower bound for efficient kiln technologies.

        for ds in self.database:
            if (
                ds["name"].startswith("clinker production")
                and ds["location"] in self.regions
                and "clinker" in ds["reference product"]
            ):
                energy = ds.get("log parameters", {}).get(
                    "new accounted fuel energy per kg clinker"
                )

                if energy is None:
                    energy = sum(
                        [
                            exc["amount"]
                            for exc in ds["exchanges"]
                            if exc["unit"] == "megajoule"
                            and exc["type"] == "technosphere"
                        ]
                    )

                    # add input of coal
                    energy += sum(
                        [
                            exc["amount"] * 26.4
                            for exc in ds["exchanges"]
                            if "hard coal" in exc["name"]
                            and exc["type"] == "technosphere"
                            and exc["unit"] == "kilogram"
                            and exc["amount"] > 0
                        ]
                    )

                    # add input of heavy and light fuel oil
                    energy += sum(
                        [
                            exc["amount"] * 41.9
                            for exc in ds["exchanges"]
                            if "fuel oil" in exc["name"]
                            and exc["type"] == "technosphere"
                            and exc["unit"] == "kilogram"
                            and exc["amount"] > 0
                        ]
                    )

                    # add lignite
                    energy += sum(
                        [
                            exc["amount"] * 10.5
                            for exc in ds["exchanges"]
                            if "lignite" in exc["name"]
                            and exc["type"] == "technosphere"
                            and exc["unit"] == "kilogram"
                            and exc["amount"] > 0
                        ]
                    )

                    # add petcoke
                    energy += sum(
                        [
                            exc["amount"] * 35.2
                            for exc in ds["exchanges"]
                            if "petroleum coke" in exc["name"]
                            and exc["type"] == "technosphere"
                            and exc["unit"] == "kilogram"
                            and exc["amount"] > 0
                        ]
                    )

                    # add input of natural gas
                    energy += sum(
                        [
                            exc["amount"] * 36
                            for exc in ds["exchanges"]
                            if "natural gas" in exc["name"]
                            and exc["type"] == "technosphere"
                            and exc["unit"] == "cubic meter"
                            and exc["amount"] > 0
                        ]
                    )

                    # add input of waste plastic, mixture
                    energy += sum(
                        [
                            exc["amount"] * 17 * -1
                            for exc in ds["exchanges"]
                            if exc.get("product") == "waste plastic, mixture"
                            and exc["type"] == "technosphere"
                            and exc["unit"] == "kilogram"
                            and exc["amount"] < 0
                        ]
                    )

                    energy += ds.get("log parameters", {}).get(
                        "hidden secondary fuel energy per kg clinker", 0
                    )

                if energy < 2.99:
                    message = f"Energy use for clinker production is too low: {energy}."
                    self.log_issue(
                        ds,
                        "energy use for clinker production too low",
                        message,
                        issue_type="minor",
                    )

    def run_cement_checks(self):
        self.check_cement_markets()
        self.check_empty_markets()
        self.checking_linking()
        self.check_clinker_energy_use()
        return self._finalize_logs()


class BiomassValidation(BaseDatasetValidator):
    def __init__(
        self, model, scenario, year, regions, database, iam_data, system_model
    ):
        super().__init__(model, scenario, year, regions, database, system_model)
        self.iam_data = iam_data
        self.system_model = system_model

    def check_biomass_markets(self):
        # check that the biomass markets inputs
        # equal to 1

        for ds in self.database:
            if (
                ds["name"].startswith(
                    "market for lignocellulosic biomass, used as fuel"
                )
                and ds["location"] in self.regions
                and ds["location"] != "World"
            ):
                total = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["type"] == "technosphere" and x["unit"] == "kilogram"
                    ]
                )
                if total < 0.99 or total > 1.1:
                    message = f"Biomass market inputs sum to {total}."
                    self.log_issue(
                        ds,
                        "biomass market inputs do not sum to 1",
                        message,
                        issue_type="major",
                    )

    def checking_linking(self):

        regions = self.iam_data.biomass_mix.coords["region"].values

        for dataset in ws.get_many(
            self.database,
            ws.either(*[ws.equals("unit", u) for u in ["kilowatt hour", "megajoule"]]),
            ws.either(
                *[ws.contains("name", n) for n in ["electricity", "heat", "power"]]
            ),
            ws.either(
                *[
                    ws.contains("name", n)
                    for n in [
                        "biomass",
                        "wood",
                    ]
                ]
            ),
            ws.exclude(
                ws.either(
                    *[
                        ws.contains("name", n)
                        for n in [
                            "treatment",
                            "untreated",
                            "logs",
                            "solar",
                            "storage",
                            "methanol",
                            "hydrogen",
                            " residual ",
                            "light fuel oil",
                        ]
                    ]
                )
            ),
        ):

            if (
                dataset["location"] in regions
                or self.geo.ecoinvent_to_iam_location(dataset["location"]) in regions
            ):
                loc = (
                    dataset["location"]
                    if dataset["location"] in regions
                    else self.geo.ecoinvent_to_iam_location(dataset["location"])
                )
                if self.iam_data.biomass_mix.sel(region=loc).sum() > 0:
                    links = [
                        exchange
                        for exchange in dataset["exchanges"]
                        if exchange["type"] == "technosphere"
                        and exchange["name"]
                        == "market for lignocellulosic biomass, used as fuel"
                    ]
                    if not links:
                        self.log_issue(
                            dataset,
                            "missing biomass market link",
                            f"Dataset {dataset['name']} in {dataset['location']} has no link to the lignocellulosic biomass fuel market.",
                            issue_type="major",
                        )

    def check_residual_biomass_share(self):
        # check that the share of residual biomass
        # in the biomass market is equal to the IAM projections

        is_consequential = self.system_model == "consequential"

        for ds in self.database:
            if (
                ds["name"] == "market for lignocellulosic biomass, used as fuel"
                and ds["location"] in self.regions
                and ds["location"] != "World"
            ):
                if self.year in self.iam_data.biomass_mix.coords["year"].values:
                    if not is_consequential:
                        expected_share = self.iam_data.biomass_mix.sel(
                            variables="biomass - residual",
                            region=ds["location"],
                            year=self.year,
                        ).values.item(0)
                    else:
                        expected_share = 0.0
                else:
                    if not is_consequential:
                        expected_share = (
                            self.iam_data.biomass_mix.sel(
                                variables="biomass - residual",
                                region=ds["location"],
                            )
                            .interp(year=self.year)
                            .values.item(0)
                        )
                    else:
                        expected_share = 0.0

                residual_biomass = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["type"] == "technosphere"
                        and x["unit"] == "kilogram"
                        and "residue" in x["name"].lower()
                    ]
                )
                total = sum(
                    [
                        x["amount"]
                        for x in ds["exchanges"]
                        if x["type"] == "technosphere" and x["unit"] == "kilogram"
                    ]
                )
                # check that the total is roughly equal to the IAM projection
                if (
                    math.isclose(residual_biomass / total, expected_share, rel_tol=0.01)
                    is False
                ):
                    message = f"Residual biomass share incorrect: {residual_biomass / total} instead of {expected_share}."
                    self.log_issue(
                        ds,
                        "incorrect residual biomass share",
                        message,
                        issue_type="major",
                    )

    def run_biomass_checks(self):
        self.check_biomass_markets()
        self.checking_linking()
        self.check_residual_biomass_share()
        return self._finalize_logs()


class MetalsValidation(BaseDatasetValidator):
    def __init__(
        self, model, scenario, year, regions, database, iam_data, system_model, version
    ):
        super().__init__(
            model=model,
            scenario=scenario,
            year=year,
            regions=regions,
            database=database,
            version=version,
            system_model=system_model,
        )
        self.iam_data = iam_data
        self.system_model = system_model
        self.version = version

    def run_metals_checks(self):
        self.check_market_balance()
        self.check_excel_shares_preserved()
        self.check_material_rule_applications()
        report = self._finalize_logs()
        diagnostics = [
            d
            for d in getattr(self, "resource_diagnostics", ())
            if "preservation reason" in d
        ]
        if not diagnostics:
            return report
        counts = defaultdict(int)
        for diagnostic in diagnostics:
            counts[diagnostic["reason"]] += 1
        return report.with_phase(
            ValidationPhaseResult(
                phase_id="sector:metals:resource_scope",
                kind="sector",
                rule_results=(
                    ValidationRuleResult(
                        rule_id="METALS.RESOURCE_CORRECTION_SCOPE",
                        severity="warning",
                        applicability="applicable",
                        checked_object_count=len(diagnostics),
                        expected="Explicit applicability decisions; unresolved cases remain warnings",
                        actual=dict(counts),
                    ),
                ),
            )
        )

    def check_material_rule_applications(self):
        """Report missing providers and reject repeated dataset/rule decisions."""

        metrics = getattr(self, "material_update_metrics", {})
        if metrics.get("executed pairs") != metrics.get("compiled pairs"):
            self.log_issue(
                {"name": "metals material update"},
                "metal material execution incomplete",
                "The number of executed material-rule pairs differs from the "
                "compiled execution plan.",
                issue_type="major",
            )

        for diagnostic in getattr(self, "material_update_diagnostics", ()):
            self.log_issue(
                {
                    "name": diagnostic.get("activity name"),
                    "location": diagnostic.get("location"),
                },
                "metal material provider unavailable",
                diagnostic.get("error", "A configured metal provider is unavailable."),
                issue_type="minor",
            )

        decisions = getattr(self, "material_decisions", ())
        if len(decisions) != metrics.get("compiled pairs", len(decisions)):
            self.log_issue(
                {"name": "metals material update"},
                "metal material decisions incomplete",
                "Every compiled material rule must produce an applied or preserved decision.",
                issue_type="major",
            )
        counts = defaultdict(int)
        examples = {}
        for decision in decisions:
            activity = decision.get("activity", {})
            key = (
                activity.get("code")
                or (
                    activity.get("name"),
                    activity.get("reference product"),
                    activity.get("location"),
                    activity.get("unit"),
                ),
                decision.get("material rule id"),
            )
            counts[key] += 1
            examples[key] = decision
        for reason in (
            "metals.material_rule.component_scope_unverified",
            "metals.material_rule.year_outside_support",
        ):
            affected = [d for d in decisions if d.get("reason code") == reason]
            if affected:
                self.log_issue(
                    {"name": "metals material update"},
                    reason,
                    f"Preserved {len(affected)} material-rule applications. "
                    "See material decisions for the affected activities, source years and scope evidence.",
                    issue_type="minor",
                )
        for key, count in counts.items():
            if count <= 1:
                continue
            decision = examples[key]
            self.log_issue(
                decision.get("activity", {}),
                "metal material rule applied repeatedly",
                f"Rule {decision.get('material rule id')!r} produced {count} "
                "decisions for one activity.",
                issue_type="major",
            )

    def check_market_balance(self):
        """
        Check that the inputs of the metals markets sum to 1
        """
        for metal in self.metals_list:
            if any(
                d.get("reason", "").startswith("market_preserved_")
                and d.get("metal") == metal
                for d in getattr(self, "market_diagnostics", ())
            ):
                continue
            try:
                name = f"market for {metal}"
                ds = ws.get_one(
                    self.database,
                    ws.equals("name", name),
                    ws.equals("location", "World"),
                    ws.equals("unit", "kilogram"),
                )
            except (ws.NoResults, ws.MultipleResults) as error:
                self.log_issue(
                    {"name": f"market for {metal}", "location": "World"},
                    "metal market missing or ambiguous",
                    str(error),
                    issue_type="major",
                )
                continue

            total_kg_inputs = sum(
                e["amount"]
                for e in ds["exchanges"]
                if e["type"] == "technosphere" and e["unit"] == "kilogram"
            )
            if not np.isclose(total_kg_inputs, 1.0, rtol=1e-3):
                message = f"Metal market inputs sum to {total_kg_inputs}."
                self.log_issue(
                    ds,
                    "metal market inputs do not sum to 1",
                    message,
                    issue_type="major",
                )

    def check_excel_shares_preserved(self):
        """Check the final suppliers against the shares actually used in construction.

        Primary country/route shares come from the complete workbook; secondary
        shares come from the retained source market (zero for consequential).
        """
        from ..materials.metals_resource_coverage import (
            resource_diagnostic_is_informational,
        )

        for metal, applied in getattr(self, "applied_market_shares", {}).items():
            markets = list(
                ws.get_many(
                    self.database,
                    ws.equals("name", f"market for {metal}"),
                    ws.equals("reference product", metal),
                    ws.equals("location", "World"),
                )
            )
            if len(markets) != 1:
                continue  # check_market_balance reports missing/ambiguous markets.
            market = markets[0]
            expected = defaultdict(float)
            actual = defaultdict(float)
            for kind, share in (
                ("primary", applied["primary share"]),
                ("secondary", applied["secondary share"]),
            ):
                suppliers = applied[f"{kind} suppliers"]
                if not np.isclose(
                    sum(e["amount"] for e in suppliers), share, rtol=1e-9, atol=1e-12
                ):
                    self.log_issue(
                        market,
                        "metal applied split mismatch",
                        f"{kind} supplier amounts differ from the applied {share} fraction.",
                        issue_type="major",
                    )
                for exc in suppliers:
                    expected[(exc["name"], exc["product"], exc["location"])] += exc[
                        "amount"
                    ]
            for exc in market["exchanges"]:
                if exc["type"] == "technosphere" and exc.get("unit") == "kilogram":
                    actual[(exc["name"], exc["product"], exc["location"])] += exc[
                        "amount"
                    ]
            for key in expected.keys() | actual.keys():
                if not np.isclose(actual[key], expected[key], rtol=1e-9, atol=1e-12):
                    self.log_issue(
                        market,
                        "metal market share mismatch",
                        f"Supplier {key!r}: expected {expected[key]}, found {actual[key]}.",
                        issue_type="major",
                    )
            if self.system_model == "consequential" and applied["secondary share"] != 0:
                self.log_issue(
                    market,
                    "metal consequential secondary share",
                    "Consequential markets must not inherit an attributional recycling share.",
                    issue_type="major",
                )
        year_groups = defaultdict(list)
        year_fields = ("requested_year", "first_year", "last_year")
        for diagnostic in getattr(self, "market_diagnostics", ()):
            if diagnostic["reason"] == "market_preserved_year_outside_support" and all(
                field in diagnostic for field in year_fields
            ):
                year_groups[tuple(diagnostic[field] for field in year_fields)].append(
                    diagnostic
                )
                continue
            self.log_issue(
                {
                    "name": diagnostic.get(
                        "metal", diagnostic.get("name", "metals market")
                    ),
                    "location": diagnostic.get("country"),
                },
                f"metal {diagnostic['reason']}",
                str(diagnostic),
                issue_type="minor",
            )
        for (requested, first, last), diagnostics in year_groups.items():
            self.log_issue(
                {"name": "metals markets"},
                "metal market_preserved_year_outside_support",
                f"Preserved {len(diagnostics)} metal markets: requested year "
                f"{requested} is before mining-share support beginning in {first}. "
                f"After the final observation in {last}, mining shares hold at their "
                "last values. Source markets are retained before the first observation. "
                "See this issue's actual.market_decisions for all affected products.",
                checked_object_count=len(diagnostics),
                expected={"requested_year_at_least": first},
                actual={
                    "requested_year": requested,
                    "first_year": first,
                    "last_year": last,
                    "preserved_market_count": len(diagnostics),
                    "market_decisions": diagnostics,
                },
            )
        for diagnostic in getattr(self, "resource_diagnostics", ()):
            if diagnostic.get("reason") == "primary_feed_attribution":
                continue  # Successful attribution, not a preserved/unresolved input.
            if resource_diagnostic_is_informational(diagnostic):
                continue  # Scope evidence remains in mapping and structured provenance.
            if "preservation reason" in diagnostic:
                evidence = diagnostic.get("evidence", {})
                coverage = (
                    f"Unresolved activities: {len(evidence.get('unresolved activities', ()))}; "
                    f"links: {len(evidence.get('unresolved links', ()))}. "
                    if "all material branches accounted for" in evidence
                    else ""
                )
                self.log_issue(
                    {
                        "name": diagnostic.get("name"),
                        "reference product": diagnostic.get("product"),
                        "location": diagnostic.get("location"),
                    },
                    "metal resource correction preserved",
                    f"{diagnostic.get('product')!r}: {diagnostic['explanation']} "
                    f"{coverage}"
                    "See metals resource diagnostics/provenance for the boundary evidence.",
                    issue_type="minor",
                )
                continue
            self.log_issue(
                diagnostic,
                "metal resource correction preserved",
                str(diagnostic),
                issue_type="minor",
            )
