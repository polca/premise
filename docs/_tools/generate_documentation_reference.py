"""Generate drift-checked reference tables from source, without licensed inputs.

Use --check in CI. The inventory table describes retained-workbook candidates
for CLIC planning, not eager imports or successful availability in a build.
"""

import argparse
import ast
from pathlib import Path
from types import SimpleNamespace

import yaml
from packaging.version import Version
from packaging.version import Version

ROOT = Path(__file__).resolve().parents[2]


def table(headers, rows):
    lines = [".. list-table::", "   :header-rows: 1", ""]
    for row in [headers, *rows]:
        lines.append("   * - " + str(row[0]))
        lines.extend("     - " + str(value).replace("\n", " ") for value in row[1:])
    return "\n".join(lines) + "\n"


def commercial_mapping_reference():
    """Render every reviewed rule from the runtime registry, including fallbacks."""
    registry = yaml.safe_load(
        (ROOT / "premise/data/clic/commercial_replacements.yaml").read_text()
    )

    def literal(value):
        return f"``{value}``"

    def suppliers_table(suppliers, confidence):
        return table(
            [
                "Priority",
                "Native supplier identity",
                "Location preference",
                "Confidence",
                "Qualification",
            ],
            [
                [
                    index,
                    "; ".join(
                        literal(supplier[key]) for key in ("name", "product", "unit")
                    ),
                    " → ".join(literal(location) for location in supplier["locations"]),
                    supplier.get("confidence", confidence),
                    " ".join(
                        filter(
                            None, [supplier.get("notes"), *supplier.get("evidence", ())]
                        )
                    )
                    or "Inherits the rule's limitations and sources.",
                ]
                for index, supplier in enumerate(suppliers, 1)
            ],
        )

    lines = [
        ".. Generated from premise/data/clic/commercial_replacements.yaml; do not edit.",
        "",
        f"This registry contains {len(registry['rules'])} whole-activity rules and "
        f"{len(registry.get('background_proxies', ()))} background-supplier rules.",
        "",
    ]
    groups = (
        ("rules", "Whole-activity replacements"),
        ("background_proxies", "Background-supplier replacements"),
    )
    for group, title in groups:
        lines.extend([title, "-" * len(title), ""])
        for rule in registry.get(group, ()):
            name = rule["id"]
            lines.extend(
                [f".. _commercial-mapping-{name}:", "", name, "~" * len(name), ""]
            )
            if group == "rules":
                lines.extend(["**CLIC activity names**", ""])
                lines.extend("* " + literal(name) for name in rule["match"]["names"])
                lines.extend(["", ":Reference unit: " + literal(rule["match"]["unit"])])
                if rule["match"].get("products"):
                    lines.append(
                        ":Reference products: "
                        + ", ".join(literal(p) for p in rule["match"]["products"])
                    )
            else:
                lines.extend(["**Original background supplier identities**", ""])
                lines.append(
                    table(["Name", "Product", "Location", "Unit"], rule["identities"])
                )
            versions = rule.get("target_versions", registry["target_versions"])
            models = rule.get("system_models", registry["system_models"])
            lines.extend(
                [
                    ":Registry target versions: " + ", ".join(versions),
                    ":Registry system models: " + ", ".join(models),
                    f":Review status: {rule['review_status']}",
                    f":Confidence: {rule['confidence']}",
                    f":Used inventory license: {rule.get('inventory_license', 'ecoinvent (separate usage rights required)')}",
                    "",
                    "**Conversion and boundary**",
                    "",
                    rule["conversion"],
                    "",
                    rule["limitations"],
                    "",
                ]
            )
            if rule.get("exclude_inputs"):
                lines.extend(["**Native inputs excluded before scaling**", ""])
                lines.extend("* " + literal(name) for name in rule["exclude_inputs"])
                lines.append("")
            if rule.get("renormalize_excluded_mass"):
                lines.extend(
                    [
                        "Remaining native inputs are renormalized to a kilogram excluding the removed electronics.",
                        "",
                    ]
                )
            if rule.get("suppliers"):
                if group == "rules":
                    lines.extend(
                        [
                            f"Base native quantity: {rule.get('amount', 1)} native reference units per requested output, before electronics mass renormalization where listed.",
                            "",
                        ]
                    )
                lines.extend(
                    [
                        "**Native supplier candidates, in selection order**",
                        "",
                        suppliers_table(rule["suppliers"], rule["confidence"]),
                    ]
                )
            if rule.get("recipe"):
                for index, purchase in enumerate(rule["recipe"]["inputs"], 1):
                    unit = purchase["suppliers"][0]["unit"]
                    lines.extend(
                        [
                            f"**Independent purchase {index}: {purchase['amount']} {unit} per reference output**",
                            "",
                            suppliers_table(purchase["suppliers"], rule["confidence"]),
                        ]
                    )
                emissions = rule["recipe"].get("emissions", ())
                if emissions:
                    lines.extend(
                        [
                            "**Independent foreground emissions per reference output**",
                            "",
                            table(
                                ["Flow", "Compartment", "Unit", "Amount"],
                                [
                                    [
                                        e["name"],
                                        "/".join(e["categories"]),
                                        e["unit"],
                                        e["amount"],
                                    ]
                                    for e in emissions
                                ],
                            ),
                        ]
                    )
            if rule.get("metadata"):
                lines.extend(
                    [
                        "**Additional replacement metadata**",
                        "",
                        ".. code-block:: yaml",
                        "",
                    ]
                )
                lines.extend(
                    "   " + line
                    for line in yaml.safe_dump(
                        rule["metadata"], sort_keys=False, allow_unicode=True
                    ).splitlines()
                )
                lines.append("")
            if rule.get("citation"):
                lines.extend([rule["citation"], ""])
            if rule.get("doi"):
                lines.extend([f"Publication: https://doi.org/{rule['doi']}", ""])
            lines.extend(["**Sources and assumptions**", ""])
            lines.extend("* " + source for source in rule["evidence"])
            lines.append("")
    return "\n".join(lines)


def inventory_selection(tree, version, system_model):
    """Execute only the existing, isolated selection statements, never imports."""
    cls = next(
        n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "NewDatabase"
    )
    method = next(
        n
        for n in cls.body
        if isinstance(n, ast.FunctionDef) and n.name == "_default_inventory_sources"
    )
    statements = method.body
    start = next(
        i
        for i, n in enumerate(statements)
        if isinstance(n, ast.Assign)
        and any(
            isinstance(t, ast.Name) and t.id in {"source_version", "filepaths"}
            for t in n.targets
        )
    )
    end = next(i for i, n in enumerate(statements) if isinstance(n, ast.Return))
    import sys

    sys.path.insert(0, str(ROOT))
    from premise.inventory import profiles as inventory_profiles

    env = {
        "inventory_profiles": inventory_profiles,
        "self": SimpleNamespace(version=version, system_model=system_model),
        "Version": Version,
    }
    # Selection uses this shared literal without importing the Brightway stack.
    model_tree = ast.parse((ROOT / "premise/iam/system_models.py").read_text())
    assignment = next(
        n
        for n in model_tree.body
        if isinstance(n, ast.Assign)
        and any(
            isinstance(t, ast.Name) and t.id == "ATTRIBUTIONAL_SYSTEM_MODELS"
            for t in n.targets
        )
    )
    env["ATTRIBUTIONAL_SYSTEM_MODELS"] = ast.literal_eval(assignment.value)
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id.startswith("FILEPATH_")
            for t in node.targets
        ):
            for t in node.targets:
                if isinstance(t, ast.Name):
                    strings = [
                        v.value
                        for v in ast.walk(node.value)
                        if isinstance(v, ast.Constant)
                        and isinstance(v.value, str)
                        and v.value.endswith(".xlsx")
                    ]
                    if strings:
                        env[t.id] = strings[-1]
    exec(
        compile(
            ast.Module(body=statements[start:end], type_ignores=[]),
            "inventory-selection",
            "exec",
        ),
        env,
    )
    return env["selected_filepaths"]


def generate():
    constants = yaml.safe_load(
        (ROOT / "premise/iam_variables_mapping/constants.yaml").read_text()
    )
    tree = ast.parse((ROOT / "premise/database/new_database.py").read_text())
    cls = next(
        n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "NewDatabase"
    )
    init = next(
        n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "__init__"
    )
    defaults = dict(
        zip(
            [a.arg for a in init.args.args][-len(init.args.defaults) :],
            init.args.defaults,
        )
    )
    names = [
        "source_version",
        "system_model",
        "use_absolute_efficiency",
        "gains_scenario",
        "keep_source_db_uncertainty",
        "keep_imports_uncertainty",
        "generate_reports",
    ]
    result = {
        "defaults.inc": table(
            ["Argument", "Default"],
            [(f"``{n}``", f"``{ast.unparse(defaults[n])}``") for n in names],
        ),
        "supported.inc": table(
            ["Configuration", "Configured values"],
            [
                (name, ", ".join(f"``{v}``" for v in constants[key]))
                for name, key in [
                    ("Ecoinvent versions", "SUPPORTED_EI_VERSIONS"),
                    ("Model identifiers", "SUPPORTED_MODELS"),
                ]
            ],
        ),
    }
    densities = yaml.safe_load(
        (ROOT / "premise/data/battery/energy_density.yaml").read_text()
    )
    result["battery-density.inc"] = table(
        [
            "Chemistry",
            "2020 mean (kWh/kg reference)",
            "2050 mean (kWh/kg reference)",
            "2050 mass factor",
        ],
        [
            [
                name,
                entry["target"][2020]["mean"],
                entry["target"][2050]["mean"],
                f'{entry["target"][2020]["mean"] / entry["target"][2050]["mean"]:.4f}',
            ]
            for name, entry in densities.items()
        ],
    )
    configurations = []
    selections = {}
    for version in constants["SUPPORTED_EI_VERSIONS"]:
        # EN15804 native supplier contracts are currently verified for 3.12.
        models = ["cutoff", "consequential"] + (
            ["EN15804"] if version == "3.12" else []
        )
        for model in models:
            if model == "consequential" and Version(version) < Version("3.8"):
                continue
            key = f"{version} {model}"
            configurations.append(key)
            selections[key] = inventory_selection(tree, version, model)
    files = sorted({(f, v) for values in selections.values() for f, v in values})
    rows = []
    for filename, source_version in files:
        selected = [
            k for k in configurations if (filename, source_version) in selections[k]
        ]
        rows.append(
            (
                f"``{filename}``",
                source_version,
                (
                    "All supported configurations"
                    if len(selected) == len(configurations)
                    else "; ".join(selected)
                ),
            )
        )
    result["clic-commercial-mappings.inc"] = commercial_mapping_reference()
    result["inventory-selection.inc"] = table(
        ["Workbook", "Workbook source version", "Selected for"], rows
    )
    mappings = {
        "Electricity": "electricity",
        "Heat": "heat",
        "Steel": "steel",
        "Cement": "cement",
        "Fuels": "fuels",
        "Biomass": "biomass",
        "Road freight": "transport_road_freight",
        "Passenger cars": "transport_passenger_cars",
        "Buses": "transport_bus",
        "Two-wheelers": "transport_two_wheelers",
        "Rail freight": "transport_rail_freight",
        "Sea freight": "transport_sea_freight",
        "End-use heating": "final_energy",
        "CDR": "carbon_dioxide_removal",
    }
    rows = []
    for sector, filename in mappings.items():
        data = yaml.safe_load(
            (ROOT / f"premise/iam_variables_mapping/{filename}.yaml").read_text()
        )
        aliases = set()

        def collect(value):
            if isinstance(value, dict):
                if isinstance(value.get("iam_aliases"), dict):
                    aliases.update(
                        k for k, v in value["iam_aliases"].items() if v is not None
                    )
                for v in value.values():
                    collect(v)
            elif isinstance(value, list):
                for v in value:
                    collect(v)

        collect(data)
        rows.append(
            [
                sector,
                *[
                    "Yes" if m in aliases else "No"
                    for m in constants["SUPPORTED_MODELS"]
                ],
            ]
        )
    result["mapping-coverage.inc"] = table(
        ["Sector", *constants["SUPPORTED_MODELS"]], rows
    )
    register = yaml.safe_load(
        (ROOT / "docs/reference/source-register.yaml").read_text()
    )
    for record in register["sectors"]:
        rows = [
            ["Source/data years", record["data_years"]],
            ["Boundary", record["boundary"]],
            ["Applicability", record["applicability"]],
        ]
        result[f"source-{record['id']}.inc"] = (
            table(["Source information", "Details"], rows)
            + f"\nSource context: `publication or data provider <{record['source']}>`__.\n"
        )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    directory = ROOT / "docs/reference/generated"
    failures = []
    for name, content in generate().items():
        path = directory / name
        if args.check:
            if not path.exists() or path.read_text() != content:
                failures.append(str(path.relative_to(ROOT)))
        else:
            directory.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
    if failures:
        raise SystemExit(
            "Regenerate documentation reference tables: " + ", ".join(failures)
        )
    print("Reference tables checked." if args.check else "Reference tables generated.")


if __name__ == "__main__":
    main()
