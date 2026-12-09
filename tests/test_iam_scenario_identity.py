from hashlib import sha256

import pandas as pd
import pytest
from cryptography.fernet import Fernet

from premise.database.new_database import check_scenarios
from premise.iam import data_collection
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


@pytest.mark.parametrize(
    ("archive_name", "reviewed_payload", "foreign_variable", "accepted"),
    [
        ("image_SSP2-VLHO.csv", True, "Emissions|Kyoto Gases", True),
        ("image_SSP2_VLHO.csv", True, "Emissions|Kyoto Gases", True),
        ("image_SSP2-VLHO.csv", False, "Emissions|Kyoto Gases", False),
        ("image_SSP2-VLHO.csv", True, "Test variable", False),
    ],
)
def test_image_vlho_archive_only_excludes_the_reviewed_foreign_series(
    tmp_path, monkeypatch, archive_name, reviewed_payload, foreign_variable, accepted
):
    iam_data = object.__new__(IAMDataCollection)
    iam_data.model = "image"
    iam_data.pathway = "SSP2-VLHO"
    key = Fernet.generate_key()
    csv = (
        "Model,Scenario,Region,Variable,Unit,2020\n"
        "IMAGE 3.4,SSP2_VLHO,WEU,Test variable,EJ/yr,2\n"
        "IMAGE 3.4,SSP2_VLHO,CEU,Emissions|Kyoto Gases,Mt/yr,6\n"
        f"IMAGE 3.4,SSP2_VLLO,WEU,{foreign_variable},Mt/yr,9\n"
    )
    payload = Fernet(key).encrypt(csv.encode())
    (tmp_path / archive_name).write_bytes(payload)
    if reviewed_payload:
        monkeypatch.setattr(
            data_collection, "_IMAGE_VLHO_ARCHIVE_SHA256", sha256(payload).hexdigest()
        )

    read = iam_data._IAMDataCollection__get_iam_data
    if not accepted:
        with pytest.raises(ValueError, match="contains multiple models or scenarios"):
            read(key=key, filedir=tmp_path, variables=["Test variable"])
        return

    data = read(key=key, filedir=tmp_path, variables=["Test variable"])
    assert data.sel(region="WEU", variables="Test variable", year=2020).item() == 2
    emissions = data.sel(variables="Emissions|Kyoto Gases", year=2020)
    assert emissions.sel(region="CEU").item() == 6
    assert emissions.sel(region="WEU").isnull().item()


def test_open_prom_local_pathway_is_admitted(tmp_path):
    (tmp_path / "open-prom_reference.csv").touch()
    scenario = {
        "model": "OPEN-PROM",
        "pathway": "reference",
        "year": 2050,
        "filepath": tmp_path,
    }

    assert check_scenarios(scenario, key=None)["model"] == "open-prom"
