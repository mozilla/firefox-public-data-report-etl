"""Unit tests for the user_activity export."""

import json
from typing import Any
from unittest import mock

from click.testing import CliRunner
from google.cloud.bigquery import Row

from public_data_report.cli import entry_point

MODULE = "public_data_report.user_activity.user_activity"

# Ratios are exact in binary, so the "* 100" results compare exactly.
WEEK_1 = {
    "date": "2026-11-23",
    "country_name": "Germany",
    "mau": 5000000,
    "avg_hours_usage_daily": 2.5,
    "intensity": 0.75,
    "new_profile_rate": 0.25,
    "latest_version_ratio": 0.5,
    "top_addons": [{"addon_name": "Example add-on", "ratio": 0.25}],
    "has_addon_ratio": 0.5,
    "top_locales": [
        {"locale": "de", "ratio": 0.75},
        {"locale": "en-US", "ratio": 0.125},
    ],
}
# Different locales from week 1, so each week must get its own row's locale.
WEEK_2 = {
    **WEEK_1,
    "date": "2026-11-30",
    "top_locales": [
        {"locale": "de", "ratio": 0.5},
        {"locale": "fr", "ratio": 0.25},
    ],
}
ROWS = [WEEK_1, WEEK_2]

FXHEALTH_METRICS = {
    "avg_intensity": 0.75,
    "MAU": 5000000,
    "avg_daily_usage(hours)": 2.5,
    "pct_new_user": 25.0,
    "pct_latest_version": 50.0,
}

# Without the flag, fxhealth.json must stay as the current site reads it.
EXPECTED_FXHEALTH = {
    "Germany": [
        {"date": "2026-11-23", "metrics": FXHEALTH_METRICS},
        {"date": "2026-11-30", "metrics": FXHEALTH_METRICS},
    ]
}

# webusage.json, the same with or without the flag.
EXPECTED_WEBUSAGE = {
    "Germany": [
        {
            "date": "2026-11-23",
            "metrics": {
                "locale": {"de": 75.0, "en-US": 12.5},
                "top10addons": {"Example add-on": 25.0},
                "pct_addon": 50.0,
            },
        },
        {
            "date": "2026-11-30",
            "metrics": {
                "locale": {"de": 50.0, "fr": 25.0},
                "top10addons": {"Example add-on": 25.0},
                "pct_addon": 50.0,
            },
        },
    ]
}


class FakeBlob:
    """Stands in for a GCS blob, keeping each upload's JSON by file name."""

    def __init__(self, uploads: dict[str, Any], name: str) -> None:
        """Set up the blob.

        Args:
            uploads (dict[str, Any]): Shared dict the upload is written into.
            name (str): Blob path, such as "public-data-report/user_activity/x.json".
        """
        self.uploads = uploads
        self.name = name
        # user_activity.py logs blob.size after each upload.
        self.size = 0

    def upload_from_string(self, data: str, content_type: str) -> None:
        """Keep the uploaded JSON under its file name.

        Args:
            data (str): JSON text the export uploads.
            content_type (str): Content type the export passes; unused.
        """
        self.uploads[self.name.split("/")[-1]] = json.loads(data)


def run_export(*flags: str) -> dict[str, Any]:
    """Run the user_activity command on two fake weeks, with fake BigQuery and GCS.

    Args:
        *flags (str): Extra command-line flags, such as "--locale_in_fxhealth".

    Returns:
        dict[str, Any]: Each uploaded file's JSON, keyed by file name.
    """
    rows = [
        Row(tuple(values.values()), {name: i for i, name in enumerate(values)})
        for values in ROWS
    ]
    bq_client = mock.MagicMock()
    bq_client.query.return_value.result.return_value = rows

    uploads: dict[str, Any] = {}
    bucket = mock.MagicMock()
    bucket.blob.side_effect = lambda name: FakeBlob(uploads, name)
    storage_client = mock.MagicMock()
    storage_client.bucket.return_value = bucket

    with mock.patch(f"{MODULE}.USER_ACITVITY_COUNTRY_LIST", ["Germany"]), mock.patch(
        f"{MODULE}.bigquery.Client", return_value=bq_client
    ), mock.patch(f"{MODULE}.storage.Client", return_value=storage_client):
        # catch_exceptions=False, so an error in the command fails with its traceback.
        result = CliRunner().invoke(
            entry_point,
            [
                "user_activity",
                "--bq_table",
                "project.dataset.table",
                "--gcs_bucket",
                "bucket",
                "--gcs_path",
                "public-data-report/user_activity",
                *flags,
            ],
            catch_exceptions=False,
        )
    assert result.exit_code == 0, result.output
    return uploads


def test_without_flag() -> None:
    """Without the flag, fxhealth.json is unchanged, as the current site reads it."""
    uploads_without_flag = run_export()

    assert uploads_without_flag["fxhealth.json"] == EXPECTED_FXHEALTH


def test_with_flag() -> None:
    """With the flag, fxhealth.json also gets webusage.json's locale, nothing else."""
    uploads_with_flag = run_export("--locale_in_fxhealth")

    # The command also writes webusage.json; the flag must not change it.
    assert uploads_with_flag["webusage.json"] == EXPECTED_WEBUSAGE

    fxhealth_weeks = uploads_with_flag["fxhealth.json"]["Germany"]
    webusage_weeks = EXPECTED_WEBUSAGE["Germany"]
    weeks = zip(fxhealth_weeks, webusage_weeks, strict=True)
    for fxhealth_week, webusage_week in weeks:
        assert fxhealth_week["metrics"]["locale"] == webusage_week["metrics"]["locale"]

    # The rest must match the no-flag file, so the flag only adds locale.
    for fxhealth_week in fxhealth_weeks:
        del fxhealth_week["metrics"]["locale"]
    assert uploads_with_flag["fxhealth.json"] == EXPECTED_FXHEALTH
