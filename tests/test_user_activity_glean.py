"""Unit tests for the user_activity_glean export."""

from collections.abc import Iterator
from decimal import Decimal
from typing import Any
from unittest import mock

import pytest
from click.testing import CliRunner

from public_data_report.cli import entry_point
from public_data_report.user_activity_glean.user_activity_glean import (
    build_files,
    find_errors,
    find_missing_countries,
    find_missing_glean_weeks,
    find_worldwide_errors,
    get_user_activity_metrics,
    get_web_usage_metrics,
)

COUNTRY_LIST = (
    "public_data_report.user_activity_glean.user_activity_glean"
    ".USER_ACITVITY_COUNTRY_LIST"
)
MAU_THRESHOLD = (
    "public_data_report.user_activity_glean.user_activity_glean"
    ".MAU_THRESHOLD"
)
LOCALE_SHARE_CUTOFF = (
    "public_data_report.user_activity_glean.user_activity_glean"
    ".LOCALE_SHARE_CUTOFF"
)

# Ratios are powers of two, so the * 100 in the export gives exact floats.
TOP_LOCALES = [
    {"locale": "en-US", "ratio": 0.5},
    {"locale": "fr", "ratio": 0.00390625},
]


def legacy_row(**overrides: Any) -> dict[str, Any]:
    """Build a legacy week's row, as the view returns it.

    Args:
        **overrides: Columns to change from the defaults.

    Returns:
        The row, keyed by column name.
    """
    row = {
        "date": "2026-09-28",
        "source": "legacy",
        "country_name": "Canada",
        "mau": 5000,
        "mau_desktop": 3000,
        "mau_mobile": 2000,
        "avg_hours_usage_daily": Decimal("4.5"),
        "intensity": 0.75,
        "new_profile_rate": 0.0625,
        "latest_version_ratio": 0.75,
        "top_addons": [{"addon_name": "uBlock Origin", "ratio": 0.125}],
        "has_addon_ratio": 0.25,
        "top_locales": TOP_LOCALES,
    }
    row.update(overrides)
    return row


def glean_row(**overrides: Any) -> dict[str, Any]:
    """Build a Glean week's row, as the view returns it.

    The six figures not computed from Glean are NULL, or empty for top_addons.

    Args:
        **overrides: Columns to change from the defaults.

    Returns:
        The row, keyed by column name.
    """
    row = {
        "date": "2026-10-05",
        "source": "glean",
        "country_name": "Canada",
        "mau": 5000,
        "mau_desktop": 3000,
        "mau_mobile": 2000,
        "avg_hours_usage_daily": None,
        "intensity": None,
        "new_profile_rate": None,
        "latest_version_ratio": None,
        "top_addons": [],
        "has_addon_ratio": None,
        "top_locales": TOP_LOCALES,
    }
    row.update(overrides)
    return row


def week_rows(weeks: list[str], source: str) -> list[dict[str, str]]:
    """Build one row per week, with only the keys the week check reads.

    Args:
        weeks: Mondays, as YYYY-MM-DD strings.
        source: The rows' source, "legacy" or "glean".

    Returns:
        The rows.
    """
    return [{"date": week, "source": source} for week in weeks]


def country_rows(week: str, countries: list[str]) -> list[dict[str, str]]:
    """Build one row per country, with only the keys the country check reads.

    Args:
        week: The Monday, as a YYYY-MM-DD string.
        countries: Country names.

    Returns:
        The rows.
    """
    return [{"date": week, "country_name": country} for country in countries]


@pytest.fixture
def suppression() -> Iterator[None]:
    """Turn on suppression, at a 1000 MAU and a 1% locale share, for the hiding tests.

    The real values are 0, so nothing is hidden; these tests check the hiding still
    works if the data.firefox.com owners ask for values.

    Yields:
        Nothing; the real values are restored after the test.
    """
    with mock.patch(MAU_THRESHOLD, 1000), mock.patch(LOCALE_SHARE_CUTOFF, 0.01):
        yield


def test_command_is_registered() -> None:
    """user_activity_glean runs through cli.py, as the Airflow task runs it."""
    result = CliRunner().invoke(entry_point, ["user_activity_glean", "--help"])

    assert result.exit_code == 0


def test_legacy_user_activity_metrics() -> None:
    """A legacy week writes the current figures, plus its published top locales."""
    assert get_user_activity_metrics(legacy_row()) == {
        "avg_intensity": 0.75,
        "MAU": 5000,
        "avg_daily_usage(hours)": 4.5,
        "pct_new_user": 6.25,
        "pct_latest_version": 75.0,
        "locale": {"en-US": 50.0, "fr": 0.390625},
    }


def test_glean_user_activity_metrics() -> None:
    """A Glean week writes only MAU and top locales, leaving out the NULL figures."""
    assert get_user_activity_metrics(glean_row()) == {
        "MAU": 5000,
        "locale": {"en-US": 50.0, "fr": 0.390625},
    }


def test_no_suppression_by_default() -> None:
    """With MAU_THRESHOLD and LOCALE_SHARE_CUTOFF at 0, a Glean week hides nothing, in
    both files."""
    row = glean_row(mau=1)
    expected_locale = {"en-US": 50.0, "fr": 0.390625}

    assert get_user_activity_metrics(row) == {"MAU": 1, "locale": expected_locale}
    assert get_web_usage_metrics(row)["locale"] == expected_locale


@pytest.mark.usefixtures("suppression")
def test_glean_mau_below_threshold_hidden() -> None:
    """A Glean mau below MAU_THRESHOLD is left out, and top locales are empty."""
    assert get_user_activity_metrics(glean_row(mau=999)) == {"locale": {}}


@pytest.mark.usefixtures("suppression")
def test_glean_mau_at_threshold_shown() -> None:
    """A Glean mau equal to MAU_THRESHOLD is written."""
    assert get_user_activity_metrics(glean_row(mau=1000)) == {
        "MAU": 1000,
        "locale": {"en-US": 50.0},
    }


@pytest.mark.usefixtures("suppression")
def test_legacy_mau_below_threshold_kept() -> None:
    """A legacy mau below MAU_THRESHOLD stays as published."""
    metrics = get_user_activity_metrics(legacy_row(mau=999))

    assert metrics["MAU"] == 999


@pytest.mark.usefixtures("suppression")
def test_legacy_web_usage_metrics() -> None:
    """A legacy week writes today's figures, keeping a locale under the cutoff."""
    assert get_web_usage_metrics(legacy_row()) == {
        "locale": {"en-US": 50.0, "fr": 0.390625},
        "top10addons": {"uBlock Origin": 12.5},
        "pct_addon": 25.0,
    }


@pytest.mark.usefixtures("suppression")
def test_glean_web_usage_metrics() -> None:
    """A Glean week leaves out a locale under the cutoff and pct_addon, and writes an
    empty top10addons, since ensemble-transposer reads a table metric on every week."""
    assert get_web_usage_metrics(glean_row()) == {
        "locale": {"en-US": 50.0},
        "top10addons": {},
    }


@pytest.mark.usefixtures("suppression")
def test_glean_locales_hidden_with_mau() -> None:
    """A Glean week whose mau is below MAU_THRESHOLD writes empty top locales in both
    files, so the hidden MAU can't be worked out from the shares."""
    assert get_web_usage_metrics(glean_row(mau=999))["locale"] == {}
    assert get_user_activity_metrics(glean_row(mau=999))["locale"] == {}


@pytest.mark.usefixtures("suppression")
def test_glean_locales_shown_at_threshold() -> None:
    """At MAU_THRESHOLD, a Glean week writes its top locales in both files."""
    expected = {"en-US": 50.0}

    assert get_web_usage_metrics(glean_row(mau=1000))["locale"] == expected
    assert get_user_activity_metrics(glean_row(mau=1000))["locale"] == expected


@pytest.mark.usefixtures("suppression")
def test_legacy_locales_kept_below_threshold() -> None:
    """A legacy week whose mau is below MAU_THRESHOLD keeps its published locales, in
    both files."""
    expected = {"en-US": 50.0, "fr": 0.390625}

    assert get_web_usage_metrics(legacy_row(mau=999))["locale"] == expected
    assert get_user_activity_metrics(legacy_row(mau=999))["locale"] == expected


def test_legacy_null_mau_keeps_locales() -> None:
    """A legacy week with no mau keeps its published locales, in both files."""
    expected = {"en-US": 50.0, "fr": 0.390625}

    assert get_web_usage_metrics(legacy_row(mau=None))["locale"] == expected
    assert get_user_activity_metrics(legacy_row(mau=None))["locale"] == expected


def test_glean_null_mau_hidden() -> None:
    """A Glean country with no mau writes no MAU and empty top locales."""
    assert get_user_activity_metrics(glean_row(mau=None)) == {"locale": {}}
    assert get_web_usage_metrics(glean_row(mau=None))["locale"] == {}


@pytest.mark.usefixtures("suppression")
@pytest.mark.parametrize(
    "row",
    [legacy_row(), glean_row(), glean_row(mau=999)],
    ids=["legacy", "glean", "glean_hidden_mau"],
)
def test_locale_same_in_both_files(row: dict[str, Any]) -> None:
    """fxhealth.json and webusage.json get the same top locales, hidden or not.

    Args:
        row: A legacy week, a Glean week, or a Glean week with a hidden MAU.
    """
    user_activity_locale = get_user_activity_metrics(row)["locale"]

    assert user_activity_locale == get_web_usage_metrics(row)["locale"]


def test_build_files_groups_by_country() -> None:
    """Each file is keyed by country name, with one entry per week in row order."""
    rows = [legacy_row(), glean_row()]

    user_activity, web_usage = build_files(rows)

    assert [entry["date"] for entry in user_activity["Canada"]] == [
        "2026-09-28",
        "2026-10-05",
    ]
    assert [entry["date"] for entry in web_usage["Canada"]] == [
        "2026-09-28",
        "2026-10-05",
    ]
    assert user_activity["Canada"][1]["metrics"] == {
        "MAU": 5000,
        "locale": {"en-US": 50.0, "fr": 0.390625},
    }


def test_complete_glean_worldwide_passes() -> None:
    """A complete Glean Worldwide row passes."""
    assert find_worldwide_errors([glean_row(country_name="Worldwide")]) == []


@pytest.mark.parametrize(
    "overrides, problem",
    [
        ({"top_locales": []}, "empty top_locales"),
        ({"mau": None}, "no mau"),
        ({"mau_desktop": 0}, "mau_desktop missing or 0"),
        ({"mau_mobile": 0}, "mau_mobile missing or 0"),
    ],
)
def test_incomplete_glean_worldwide_fails(
    overrides: dict[str, Any], problem: str
) -> None:
    """A Glean Worldwide row with a missing figure fails, naming the week.

    Args:
        overrides: The columns that make the row incomplete.
        problem: The message the check gives for them.
    """
    row = glean_row(country_name="Worldwide", **overrides)

    assert find_worldwide_errors([row]) == [f"Worldwide on 2026-10-05: {problem}"]


def test_worldwide_check_reads_glean_worldwide_only() -> None:
    """This check reads only Glean Worldwide rows."""
    rows = [
        legacy_row(country_name="Worldwide", top_locales=[]),
        glean_row(top_locales=[]),
    ]

    assert find_worldwide_errors(rows) == []


def test_no_glean_weeks_pass() -> None:
    """A view with only legacy weeks passes the week check."""
    assert find_missing_glean_weeks(week_rows(["2026-09-28"], "legacy")) == []


def test_unbroken_glean_weeks_pass() -> None:
    """Glean weeks every Monday from the boundary pass."""
    rows = week_rows(["2026-09-21", "2026-09-28"], "legacy") + week_rows(
        ["2026-10-05", "2026-10-12", "2026-10-19"], "glean"
    )

    assert find_missing_glean_weeks(rows) == []


def test_missing_middle_glean_week_fails() -> None:
    """A Glean Monday missing between two written weeks fails."""
    rows = week_rows(["2026-09-28"], "legacy") + week_rows(
        ["2026-10-05", "2026-10-19"], "glean"
    )

    assert find_missing_glean_weeks(rows) == ["2026-10-12"]


def test_missing_boundary_glean_week_fails() -> None:
    """A missing first Glean week, right after the last legacy week, fails."""
    rows = week_rows(["2026-09-28"], "legacy") + week_rows(
        ["2026-10-12", "2026-10-19"], "glean"
    )

    assert find_missing_glean_weeks(rows) == ["2026-10-05"]


def test_missing_legacy_weeks_pass() -> None:
    """Legacy Mondays the legacy table skipped, such as 2025-04-14 and 2025-12-29,
    pass."""
    rows = week_rows(
        ["2025-04-07", "2025-04-21", "2025-12-22", "2026-01-05", "2026-09-28"],
        "legacy",
    ) + week_rows(["2026-10-05"], "glean")

    assert find_missing_glean_weeks(rows) == []


@mock.patch(COUNTRY_LIST, ["Worldwide", "Canada", "Bouvet Island"])
def test_week_missing_listed_country_fails() -> None:
    """A week missing an allowlisted country fails, naming the week and country."""
    rows = country_rows("2026-09-28", ["Worldwide"]) + country_rows(
        "2026-10-05", ["Worldwide", "Canada"]
    )

    assert find_missing_countries(rows) == ["2026-09-28 missing countries: ['Canada']"]


@mock.patch(COUNTRY_LIST, ["Worldwide", "Canada", "Bouvet Island"])
def test_week_missing_only_few_legacy_weeks_country_passes() -> None:
    """A week missing only one of COUNTRIES_IN_FEW_LEGACY_WEEKS passes."""
    rows = country_rows("2026-09-28", ["Worldwide", "Canada"])

    assert find_missing_countries(rows) == []


@mock.patch(COUNTRY_LIST, ["Worldwide", "Canada"])
def test_skipped_legacy_monday_passes_country_check() -> None:
    """A legacy Monday with no rows at all passes the country check."""
    rows = country_rows("2025-04-07", ["Worldwide", "Canada"]) + country_rows(
        "2025-04-21", ["Worldwide", "Canada"]
    )

    assert find_missing_countries(rows) == []


@mock.patch(COUNTRY_LIST, ["Worldwide", "Canada"])
def test_find_errors_names_every_problem() -> None:
    """One run reports every failed check together."""
    rows = [
        legacy_row(country_name="Worldwide"),
        legacy_row(),
        glean_row(date="2026-10-12", country_name="Worldwide", top_locales=[]),
        glean_row(date="2026-10-12"),
    ]

    assert find_errors(rows) == [
        "Worldwide on 2026-10-12: empty top_locales",
        "Glean weeks missing: ['2026-10-05']",
    ]
