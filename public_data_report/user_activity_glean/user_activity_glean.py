"""Export the user activity view, with legacy and Glean weeks, to GCS."""

import json
import logging
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from typing import Any

import click
from google.cloud import bigquery, storage

from public_data_report import USER_ACITVITY_COUNTRY_LIST

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# A BigQuery row from the view, or a dict with the same keys in tests.
Row = Mapping[str, Any]

GLEAN = "glean"

# Small-count suppression on Glean weeks; both are 0, so none, as on the legacy site.
# On Glean weeks, a MAU below this is left out of the files, and the country's top
# locales are written empty.
MAU_THRESHOLD = 0
# On Glean weeks, a locale whose share is below this is left out of top languages.
LOCALE_SHARE_CUTOFF = 0

# Allowlisted names with a row in only a few legacy weeks.
COUNTRIES_IN_FEW_LEGACY_WEEKS = {
    "Bouvet Island",
    "French Southern Territories",
    "United States Minor Outlying Islands",
}

QUERY = """
    SELECT
      FORMAT_DATE('%Y-%m-%d', submission_date) AS date,
      source,
      country_name,
      mau,
      mau_desktop,
      mau_mobile,
      avg_hours_usage_daily,
      intensity,
      new_profile_rate,
      latest_version_ratio,
      top_addons,
      has_addon_ratio,
      top_locales
    FROM
      `{bq_table}`
    WHERE
      country_name IN UNNEST(@country_list)
    ORDER BY
      submission_date,
      country_name
"""


def find_worldwide_errors(rows: Sequence[Row]) -> list[str]:
    """Find Glean weeks whose Worldwide row is incomplete.

    An empty top_locales means the Sunday source wasn't written yet, and a missing
    figure or a half of 0 means a Monday aggregate was incomplete.

    Args:
        rows: Rows from the view.

    Returns:
        One message per incomplete Worldwide row.
    """
    errors: list[str] = []
    for row in rows:
        if row["source"] != GLEAN or row["country_name"] != "Worldwide":
            continue
        problems: list[str] = []
        if not row["top_locales"]:
            problems.append("empty top_locales")
        if row["mau"] is None:
            problems.append("no mau")
        if not row["mau_desktop"]:
            problems.append("mau_desktop missing or 0")
        if not row["mau_mobile"]:
            problems.append("mau_mobile missing or 0")
        if problems:
            errors.append(f"Worldwide on {row['date']}: {', '.join(problems)}")
    return errors


def find_missing_glean_weeks(rows: Sequence[Row]) -> list[str]:
    """Find Mondays with no Glean row.

    The range runs from the week after the last legacy week to the latest Glean week.
    The export task runs only after the Glean table's task succeeds, so a failed week
    shows here as a gap once a later week is written.

    Args:
        rows: Rows from the view.

    Returns:
        The missing Mondays, as YYYY-MM-DD strings.
    """
    legacy_weeks = {date.fromisoformat(r["date"]) for r in rows if r["source"] != GLEAN}
    glean_weeks = {date.fromisoformat(r["date"]) for r in rows if r["source"] == GLEAN}
    if not glean_weeks:
        return []
    week = max(legacy_weeks) + timedelta(days=7) if legacy_weeks else min(glean_weeks)
    missing_weeks: list[str] = []
    while week <= max(glean_weeks):
        if week not in glean_weeks:
            missing_weeks.append(week.isoformat())
        week += timedelta(days=7)
    return missing_weeks


def find_missing_countries(rows: Sequence[Row]) -> list[str]:
    """Find weeks missing an allowlisted country.

    COUNTRIES_IN_FEW_LEGACY_WEEKS are skipped. Only weeks with rows are checked, so a
    Monday the legacy table skipped passes.

    Args:
        rows: Rows from the view.

    Returns:
        One message per week with missing countries.
    """
    countries_by_week: defaultdict[str, set[str]] = defaultdict(set)
    for row in rows:
        countries_by_week[row["date"]].add(row["country_name"])
    expected_countries = set(USER_ACITVITY_COUNTRY_LIST) - COUNTRIES_IN_FEW_LEGACY_WEEKS
    errors: list[str] = []
    for week, countries in sorted(countries_by_week.items()):
        missing_countries = expected_countries - countries
        if missing_countries:
            errors.append(f"{week} missing countries: {sorted(missing_countries)}")
    return errors


def find_errors(rows: Sequence[Row]) -> list[str]:
    """Run every check, so one failed run names every problem.

    Args:
        rows: Rows from the view.

    Returns:
        Every check's messages; empty when all pass.
    """
    errors = find_worldwide_errors(rows)
    missing_weeks = find_missing_glean_weeks(rows)
    if missing_weeks:
        errors.append(f"Glean weeks missing: {missing_weeks}")
    return errors + find_missing_countries(rows)


def is_mau_shown(row: Row) -> bool:
    """Say whether a week's MAU is written, so the figures that could reveal it go too.

    Legacy weeks keep their published figures. On Glean weeks, a mau below
    MAU_THRESHOLD is hidden.

    Args:
        row: A row from the view.

    Returns:
        True if the row's mau is written.
    """
    return row["mau"] is not None and (
        row["source"] != GLEAN or row["mau"] >= MAU_THRESHOLD
    )


def get_locale_metric(row: Row) -> dict[str, float]:
    """Build one week's top locales, shared by both files so they always match.

    On Glean weeks, a locale below LOCALE_SHARE_CUTOFF is left out, and top locales
    are written empty with a hidden MAU, so the MAU can't be worked out from the
    shares; legacy lists stay as published.

    Args:
        row: A row from the view.

    Returns:
        Each locale's share as a percent, keyed by locale code.
    """
    is_legacy = row["source"] != GLEAN
    locales: dict[str, float] = {}
    if is_legacy or is_mau_shown(row):
        for locale in row["top_locales"]:
            if is_legacy or locale["ratio"] >= LOCALE_SHARE_CUTOFF:
                locales[locale["locale"]] = locale["ratio"] * 100
    return locales


def get_user_activity_metrics(row: Row) -> dict[str, Any]:
    """Build one week's fxhealth.json metrics for one country.

    The four figures with no Glean source are written on legacy weeks only. Top
    locales are written on every week, for the User Activity page's Top Languages
    chart, the same as in webusage.json.

    Args:
        row: A row from the view.

    Returns:
        The week's metrics, keyed by their fxhealth.json names.
    """
    is_legacy = row["source"] != GLEAN
    metrics: dict[str, Any] = {}
    if is_legacy:
        metrics["avg_intensity"] = float(row["intensity"])
    if is_mau_shown(row):
        metrics["MAU"] = row["mau"]
    if is_legacy:
        metrics["avg_daily_usage(hours)"] = float(row["avg_hours_usage_daily"])
        metrics["pct_new_user"] = float(row["new_profile_rate"]) * 100
        metrics["pct_latest_version"] = float(row["latest_version_ratio"]) * 100
    metrics["locale"] = get_locale_metric(row)
    return metrics


def get_web_usage_metrics(row: Row) -> dict[str, Any]:
    """Build one week's webusage.json metrics for one country.

    top10addons is written on every week, empty on Glean weeks: ensemble-transposer
    reads a table metric on every week and fails on a missing one. pct_addon is
    written on legacy weeks only. Top locales come from get_locale_metric.

    Args:
        row: A row from the view.

    Returns:
        The week's metrics, keyed by their webusage.json names.
    """
    is_legacy = row["source"] != GLEAN
    metrics: dict[str, Any] = {
        "locale": get_locale_metric(row),
        "top10addons": {
            addon["addon_name"]: addon["ratio"] * 100 for addon in row["top_addons"]
        },
    }
    if is_legacy:
        metrics["pct_addon"] = row["has_addon_ratio"] * 100
    return metrics


def build_files(
    rows: Sequence[Row],
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]]]:
    """Build the contents of fxhealth.json and webusage.json.

    Args:
        rows: Rows from the view, ordered by week.

    Returns:
        The two files' contents, each keyed by country name, with one entry per week.
    """
    user_activity: defaultdict[str, list[dict[str, Any]]] = defaultdict(list)
    web_usage: defaultdict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        user_activity[row["country_name"]].append(
            {"date": row["date"], "metrics": get_user_activity_metrics(row)}
        )
        web_usage[row["country_name"]].append(
            {"date": row["date"], "metrics": get_web_usage_metrics(row)}
        )
    return dict(user_activity), dict(web_usage)


@click.command()
@click.option(
    "--bq_table",
    required=True,
    help="Input BigQuery view with legacy and Glean weeks",
)
@click.option("--gcs_bucket", required=True, help="GCS bucket for exporting data")
@click.option("--gcs_path", required=True, help="GCS path for exporting data")
def main(bq_table: str, gcs_bucket: str, gcs_path: str) -> None:
    """Export the user activity view to GCS, checking every week before writing."""
    logger.info(f"Starting export from {bq_table} to {gcs_bucket}/{gcs_path}")

    client = bigquery.Client()
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ArrayQueryParameter(
                "country_list", "STRING", USER_ACITVITY_COUNTRY_LIST
            )
        ]
    )
    query = QUERY.format(bq_table=bq_table)
    rows = list(client.query(query, job_config=job_config).result())

    errors = find_errors(rows)
    if errors:
        raise RuntimeError(f"Checks failed: {'; '.join(errors)}")

    user_activity, web_usage = build_files(rows)

    bucket = storage.Client().bucket(gcs_bucket)
    for json_data, filename in [
        (user_activity, "fxhealth.json"),
        (web_usage, "webusage.json"),
    ]:
        blob = bucket.blob(f"{gcs_path}/{filename}")
        blob.upload_from_string(
            json.dumps(json_data, indent=4), content_type="application/json"
        )
        logger.info(f"Uploaded {blob.size} bytes to {bucket.name}/{blob.name}")


if __name__ == "__main__":
    main()
