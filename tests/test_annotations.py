import datetime
import importlib.resources as pkg_resources
import json
from unittest import mock

from google.cloud.bigquery import Row

from public_data_report import USER_ACITVITY_COUNTRY_LIST
from public_data_report.annotations import static
from public_data_report.annotations.annotations import (
    get_fxhealth_annotations,
    get_usage_annotations,
)

# The charts on the hardware page, as named in ensemble-transposer's hardware.json
HARDWARE_CHARTS = [
    "browserArch",
    "cpuCores",
    "cpuSpeed",
    "cpuVendor",
    "gpuModel",
    "gpuVendor",
    "osArch",
    "osName",
    "ram",
    "resolution",
]


@mock.patch(
    "public_data_report.annotations.annotations.DEFAULT_USAGE_ANNOTATIONS",
    [{"annotation": "abc"}],
)
@mock.patch(
    "public_data_report.annotations.annotations.USER_ACITVITY_COUNTRY_LIST",
    ["Brazil", "Canada", "France"],
)
@mock.patch("public_data_report.annotations.annotations.json")
def test_default_annotations(mock_json):
    """Default annotations should be appended to each country in annotations_webusage.json."""
    mock_json.loads.return_value = {"Brazil": [{"annotation": "123"}]}
    mock_json.dumps = json.dumps

    actual = get_usage_annotations()

    expected = json.dumps(
        {
            "Brazil": [
                {"annotation": "123"},
                {"annotation": "abc"},
            ],
            "Canada": [
                {"annotation": "abc"},
            ],
            "France": [
                {"annotation": "abc"},
            ],
        },
        indent=2,
        sort_keys=True,
    )

    assert actual == expected


def test_usage_annotations_countries():
    """Countries in annotations_webusage should exactly match the USER_ACITVITY_COUNTRY_LIST."""
    actual = json.loads(get_usage_annotations()).keys()

    assert len(actual) == len(USER_ACITVITY_COUNTRY_LIST)
    assert set(actual) == set(USER_ACITVITY_COUNTRY_LIST)


@mock.patch(
    "public_data_report.annotations.annotations.USER_ACITVITY_COUNTRY_LIST",
    ["Worldwide", "Canada"],
)
@mock.patch("public_data_report.annotations.annotations.bigquery.Client")
def test_fxhealth_glean_switch_annotation(mock_client) -> None:
    """Every country's annotations_fxhealth.json list starts with the Glean switch note on
    MAU, followed by the version labels."""
    # Two versions, newest first as the query orders them, so each must get its own label.
    mock_client.return_value.query.return_value.result.return_value = [
        Row(("2026-12-14", "146"), {"day": 0, "version": 1}),
        Row(("2026-11-16", "145"), {"day": 0, "version": 1}),
    ]

    actual = json.loads(get_fxhealth_annotations(datetime.datetime(2026, 12, 14)))

    expected_country = [
        {"annotation": {"MAU": "Switched to Glean data"}, "date": "2027-02-01"},
        {"annotation": {"pct_latest_version": "FF146"}, "date": "2026-12-14"},
        {"annotation": {"pct_latest_version": "FF145"}, "date": "2026-11-16"},
    ]
    assert actual == {"Worldwide": expected_country, "Canada": expected_country}


def test_hardware_glean_switch_annotation() -> None:
    """annotations_hardware.json has the Glean switch note on every hardware chart, and the
    WOW64 change on osArch."""
    annotations = json.loads(
        pkg_resources.read_text(static, "annotations_hardware.json")
    )

    switch_notes = [a for a in annotations["default"] if a["date"] == "2027-02-01"]

    expected_annotation = {
        chart: "Firefox 140+: counted from Glean" for chart in HARDWARE_CHARTS
    }
    expected_annotation["osArch"] = (
        "Firefox 140+: counted from Glean; "
        "all versions: 32-bit Firefox on 64-bit Windows counted as 64-bit"
    )
    assert switch_notes == [{"annotation": expected_annotation, "date": "2027-02-01"}]
