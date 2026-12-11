"""Execute self-contained documentation examples in isolated temporary storage."""

from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import runpy
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch


def check_first_scenario_examples(repo):
    """Run the script and notebook with stubbed Brightway and Premise builds.

    :param repo: Repository root containing the runnable examples.
    """
    notebook = repo / "examples/01_quickstart_brightway.ipynb"
    cells = [
        compile("".join(cell["source"]), f"{notebook}:cell {index}", "exec")
        for index, cell in enumerate(json.loads(notebook.read_text())["cells"], 1)
        if cell["cell_type"] == "code"
    ]

    def run_notebook():
        namespace = {}
        for cell in cells:
            exec(cell, namespace)

    def run_script():
        runpy.run_path(
            str(repo / "docs/examples/first_scenario.py"), run_name="__main__"
        )

    project = source = "ecoinvent-3.12-cutoff"
    biosphere = "ecoinvent-3.12-biosphere"
    output = "docs-example-remind-SSP2-NPi-2025"
    key = "synthetic-not-a-real-key="
    for run in (run_notebook, run_script):
        for failure, env in (
            (None, {}),
            (None, {"PREMISE_KEY": key}),
            ("PROJECT", {}),
            ("SOURCE_DATABASE", {}),
            ("BIOSPHERE_DATABASE", {}),
            ("OUTPUT_DATABASE", {}),
            ("IAM key", {}),
        ):
            projects = MagicMock()
            projects.__iter__.return_value = (
                [] if failure == "PROJECT" else [SimpleNamespace(name=project)]
            )
            projects.dir = Path("/test-brightway-project")

            def select(name):
                projects.current = name

            projects.set_current.side_effect = select
            databases = {source, biosphere}
            if failure == "SOURCE_DATABASE":
                databases.remove(source)
            if failure == "BIOSPHERE_DATABASE":
                databases.remove(biosphere)
            if failure == "OUTPUT_DATABASE":
                databases.add(output)
            build = Mock()
            ndb = build.return_value
            ndb.get_inventory_store.return_value = [object()]
            ndb.write_db_to_brightway.side_effect = lambda name: databases.add(name)
            modules = {
                "bw2data": SimpleNamespace(projects=projects, databases=databases),
                "premise": SimpleNamespace(NewDatabase=build),
            }
            stdout = StringIO()
            with (
                patch.dict(sys.modules, modules),
                patch.dict(os.environ, env, clear=True),
                patch(
                    "getpass.getpass",
                    return_value=" " if failure == "IAM key" else f" {key} ",
                ) as prompt,
                redirect_stdout(stdout),
            ):
                try:
                    run()
                except (SystemExit, ValueError) as error:
                    assert failure and failure in str(error), (run.__name__, error)
                    build.assert_not_called()
                    if failure == "PROJECT":
                        projects.set_current.assert_not_called()
                    if failure == "IAM key":
                        prompt.assert_called_once()
                    else:
                        prompt.assert_not_called()
                else:
                    assert failure is None, (run.__name__, failure)
                    projects.set_current.assert_called_once_with(project)
                    if env:
                        prompt.assert_not_called()
                    else:
                        prompt.assert_called_once()
                    assert build.call_args.kwargs["key"] == key
                    ndb.update.assert_called_once_with()
                    ndb.get_validation_report.return_value.raise_for_errors.assert_called_once_with()
                    ndb.write_db_to_brightway.assert_called_once_with(name=output)
                    assert (
                        output in databases and str(projects.dir) in stdout.getvalue()
                    )
                assert key not in stdout.getvalue()


def main():
    repo = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(repo))
    # Never switch or modify the reader's Brightway project for these examples.
    with tempfile.TemporaryDirectory(prefix="premise-doc-examples-") as directory:
        previous = os.environ.get("BRIGHTWAY2_DIR")
        os.environ["BRIGHTWAY2_DIR"] = directory
        try:
            for name in (
                "inspect_inventory",
                "interpret_changes",
                "validation_findings",
            ):
                runpy.run_path(
                    str(repo / f"docs/examples/{name}.py"), run_name="__main__"
                )
            preflight = runpy.run_path(str(repo / "docs/examples/preflight.py"))[
                "validate_inputs"
            ]
            settings = dict(
                PREMISE_BW_PROJECT="existing",
                PREMISE_SOURCE_DB="source",
                PREMISE_BIOSPHERE="biosphere",
                PREMISE_KEY="example-only",
            )
            assert preflight(settings, {"existing"}, {"source", "biosphere"})
            cases = [
                ({}, {"existing"}, {"source", "biosphere"}),
                (settings, set(), {"source", "biosphere"}),
                (settings, {"existing"}, {"source"}),
                (settings, {"existing"}, {"biosphere"}),
                (
                    settings,
                    {"existing"},
                    {"source", "biosphere", "docs-example-remind-SSP2-NPi-2025"},
                ),
            ]
            for args in cases:
                try:
                    preflight(*args)
                except ValueError:
                    pass
                else:
                    raise AssertionError("Invalid preflight configuration passed")
            # Exercise actual emissions implementation, including no-increase behaviour.
            import numpy as np
            from premise.emissions import Emissions

            for factor, expected in (
                (0.8, 8),
                (1, 10),
                (1.2, 10),
                (0, 10),
                (np.nan, 10),
            ):
                model = object.__new__(Emissions)
                model.ei_pollutants = {"Sulfur dioxide": "SO2"}
                model.find_gains_emissions_change = lambda **kw: factor
                dataset = {
                    "location": "CH",
                    "exchanges": [
                        {"type": "biosphere", "name": "Sulfur dioxide", "amount": 10}
                    ],
                }
                model.update_pollutant_emissions(dataset, "example", ["CH"])
                assert dataset["exchanges"][0]["amount"] == expected
            print("Preflight failure cases and emissions examples passed.")
            check_first_scenario_examples(repo)
            print("First-scenario script and notebook passed with stubbed builds.")
        finally:
            if previous is None:
                os.environ.pop("BRIGHTWAY2_DIR", None)
            else:
                os.environ["BRIGHTWAY2_DIR"] = previous


if __name__ == "__main__":
    main()
