"""Run in a configured Brightway environment with licensed source data."""

import os
from getpass import getpass
from pathlib import Path

import bw2data as bd

# Replace these names with the names in your Brightway installation.
PROJECT = "ecoinvent-3.12-cutoff"
SOURCE_DATABASE = "ecoinvent-3.12-cutoff"
BIOSPHERE_DATABASE = "ecoinvent-3.12-biosphere"
OUTPUT_DATABASE = "docs-example-remind-SSP2-NPi-2025"


def main():
    """Check local inputs, then build and register one scenario database."""
    project = os.environ.get("PREMISE_BW_PROJECT", PROJECT)
    source = os.environ.get("PREMISE_SOURCE_DB", SOURCE_DATABASE)
    biosphere = os.environ.get("PREMISE_BIOSPHERE", BIOSPHERE_DATABASE)
    output = os.environ.get("PREMISE_OUTPUT_DB", OUTPUT_DATABASE)

    projects = sorted(p.name for p in bd.projects)
    if project not in projects:
        raise SystemExit(f"PROJECT {project!r} was not found. Available: {projects}")
    bd.projects.set_current(project)
    databases = sorted(bd.databases)
    for setting, name in (
        ("SOURCE_DATABASE", source),
        ("BIOSPHERE_DATABASE", biosphere),
    ):
        if name not in databases:
            raise SystemExit(
                f"{setting} {name!r} was not found. Available: {databases}"
            )
    if not output.strip():
        raise SystemExit("Choose a non-empty OUTPUT_DATABASE name.")
    if output in bd.databases:
        raise SystemExit(
            f"OUTPUT_DATABASE {output!r} already exists. Choose a new name."
        )

    key = (
        os.environ.get("PREMISE_KEY", "").strip()
        or getpass("Paste your Premise IAM key (hidden), then press Enter: ")
    ).strip()
    if not key:
        raise SystemExit(
            "No IAM key was entered. Run the script again and paste the key."
        )

    from premise import NewDatabase

    scenario = {"model": "remind", "pathway": "SSP2-NPi", "year": 2025}
    if os.environ.get("PREMISE_IAM_DIR"):
        scenario["filepath"] = Path(os.environ["PREMISE_IAM_DIR"])
    ndb = NewDatabase(
        scenarios=[scenario],
        source_db=source,
        source_version="3.12",
        system_model="cutoff",
        biosphere_name=biosphere,
        key=key,
    )
    ndb.update()
    report = ndb.get_validation_report(scenario=0)
    report.raise_for_errors()
    print(f"Scenario inventory: {len(ndb.get_inventory_store(scenario=0))} activities")
    ndb.write_db_to_brightway(name=output)
    print(f"Created {output!r} in Brightway project {project!r}.")
    print(f"Project directory: {bd.projects.dir}")


if __name__ == "__main__":
    main()
