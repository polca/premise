import pandas as pd
import pytest

from premise.database.new_database import check_scenarios
from premise.iam.data_collection import IAMDataCollection


def read_iam_file(tmp_path, extension, *, regions=("WEU", "CEU"), **labels):
    iam_data = object.__new__(IAMDataCollection)
    iam_data.model = "image"
    iam_data.pathway = "custom-filename"
    path = tmp_path / f"image_custom-filename.{extension}"
    data = pd.DataFrame(
        {
            **labels,
            "Region": regions,
            "Variable": "Test variable",
            "Unit": "EJ/yr",
            2020: [2, 6],
        }
    )
    if extension == "xlsx":
        data.to_excel(path, index=False)
    else:
        data.to_csv(path, index=False, sep=";" if extension == "mif" else ",")

    return iam_data._IAMDataCollection__get_iam_data(
        key=None, filedir=tmp_path, variables=["Test variable"]
    )


@pytest.mark.parametrize("extension", ["csv", "mif", "xlsx"])
@pytest.mark.parametrize(
    "labels",
    [
        {},
        {"MODEL": "IMAGE 3.4"},
        {"Scenario": "Reference run"},
        {"MODEL": "IMAGE 3.4", "Scenario": "Reference run"},
    ],
)
def test_iam_reader_accepts_optional_single_run_labels(tmp_path, extension, labels):
    data = read_iam_file(tmp_path, extension, **labels)
    assert data.sel(region="WEU", variables="Test variable", year=2020).item() == 2
    assert data.sel(region="CEU", variables="Test variable", year=2020).item() == 6


@pytest.mark.parametrize("extension", ["csv", "mif", "xlsx"])
@pytest.mark.parametrize(
    ("labels", "regions", "conflict"),
    [
        (
            {"Model": ["IMAGE 3.4", "IMAGE 3.3"]},
            ("WEU", "WEU"),
            "Model: 'IMAGE 3.3', 'IMAGE 3.4'",
        ),
        (
            {"Scenario": ["Reference", "Transition"]},
            ("WEU", "WEU"),
            "Scenario: 'Reference', 'Transition'",
        ),
        (
            {"Scenario": ["Reference", "Transition"]},
            ("WEU", "CEU"),
            "Scenario: 'Reference', 'Transition'",
        ),
    ],
)
def test_iam_reader_rejects_multiple_run_labels(
    tmp_path, extension, labels, regions, conflict
):
    with pytest.raises(
        ValueError, match="contains multiple models or scenarios"
    ) as error:
        read_iam_file(tmp_path, extension, regions=regions, **labels)
    message = str(error.value)
    assert f"image_custom-filename.{extension}" in message
    assert conflict in message


def test_open_prom_local_pathway_is_admitted(tmp_path):
    (tmp_path / "open-prom_reference.csv").touch()
    scenario = {
        "model": "OPEN-PROM",
        "pathway": "reference",
        "year": 2050,
        "filepath": tmp_path,
    }

    assert check_scenarios(scenario, key=None)["model"] == "open-prom"
