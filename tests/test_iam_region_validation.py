import pandas as pd
import pytest

from premise.iam.data_collection import IAMDataCollection


def read_iam_file(tmp_path, model, extension, regions):
    iam_data = object.__new__(IAMDataCollection)
    iam_data.model = model
    iam_data.pathway = "region-test"
    scenario_file = tmp_path / f"{model}_{iam_data.pathway}.{extension}"
    data = pd.DataFrame(
        {"Region": regions, "Variable": "Test variable", "Unit": "EJ/yr", "2020": 1}
    )
    if extension == "xlsx":
        data.to_excel(scenario_file, index=False)
    else:
        data.to_csv(scenario_file, index=False, sep=";" if extension == "mif" else ",")

    return iam_data._IAMDataCollection__get_iam_data(
        key=None, filedir=tmp_path, variables=["Test variable"]
    )


@pytest.mark.parametrize("extension", ["csv", "mif", "xlsx"])
@pytest.mark.parametrize(
    ("model", "native_region"), [("image", "WEU"), ("message", "NAM")]
)
def test_iam_reader_accepts_native_region_and_world(
    tmp_path, model, native_region, extension
):
    data = read_iam_file(tmp_path, model, extension, [native_region, "World"])
    assert set(data.region.values) == {native_region, "World"}


@pytest.mark.parametrize("extension", ["csv", "mif", "xlsx"])
def test_iam_reader_reports_all_unknown_regions_before_loading(tmp_path, extension):
    # EUR is valid for REMIND but not for IMAGE. EU is not an IMAGE region either.
    with pytest.raises(ValueError, match="contains unknown regions") as error:
        read_iam_file(tmp_path, "image", extension, ["WEU", "EU", "EUR", "EU", None])

    message = str(error.value)
    assert f"image_region-test.{extension}" in message
    assert "'EU', 'EUR', <missing>" in message
    assert "image-topology.json" in message
