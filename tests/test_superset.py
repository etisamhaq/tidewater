"""Superset end to end: dashboards deployed from Git, data decided by Trino.

The same query through Superset returns raw identifiers to `admin` and keyed
pseudonyms to `analyst`, because the Trino connection impersonates the
logged-in user. Runs after the integration tests and the dbt build, so gold
has rows (CI starts the `bi` profile for it).
"""

from __future__ import annotations

import json
import os
import re
import urllib.request

import pytest

pytestmark = pytest.mark.bi

BASE = os.environ.get("SUPERSET_URL", "http://localhost:8088")
DASHBOARDS = {"network-activity", "engagement", "governance", "daily-exact-figures"}


def _call(path: str, token: str | None = None, body: dict | None = None) -> dict:
    req = urllib.request.Request(
        BASE + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"}
        | ({"Authorization": f"Bearer {token}"} if token else {}),
    )
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read())


def _login(user: str) -> str:
    password = os.environ.get(f"SUPERSET_{user.upper()}_PASSWORD", user)
    body = {"username": user, "password": password, "provider": "db", "refresh": False}
    return _call("/api/v1/security/login", body=body)["access_token"]


@pytest.fixture(scope="module")
def tokens() -> dict[str, str]:
    return {u: _login(u) for u in ("admin", "analyst")}


@pytest.fixture(scope="module")
def datasets(tokens) -> dict[str, int]:
    rows = _call("/api/v1/dataset/?q=(page_size:100)", tokens["admin"])["result"]
    return {r["table_name"]: r["id"] for r in rows}


def _query(token: str, dataset_id: int, query: dict) -> list[dict]:
    body = {
        "datasource": {"id": dataset_id, "type": "table"},
        "queries": [query],
        "result_format": "json",
        "result_type": "full",
    }
    return _call("/api/v1/chart/data", token, body)["result"][0]["data"]


def test_dashboards_are_deployed_from_git(tokens):
    rows = _call("/api/v1/dashboard/?q=(page_size:100)", tokens["admin"])["result"]
    assert {r["slug"] for r in rows} >= DASHBOARDS


def test_cache_never_serves_one_users_results_to_another(tokens, datasets):
    # A query no other test sends, so its first result is fresh, then cached.
    query = {"columns": ["subject_uri"], "orderby": [["subject_uri", False]], "row_limit": 7}
    raw = _query(tokens["admin"], datasets["fct_engagement"], query)
    after = _query(tokens["analyst"], datasets["fct_engagement"], query)
    assert raw, "fct_engagement is empty: nothing was checked"
    assert all(r["subject_uri"].startswith("at://") for r in raw if r["subject_uri"])
    assert not any((r["subject_uri"] or "").startswith("at://") for r in after)


def test_same_chart_is_masked_for_analyst_only(tokens, datasets):
    query = {
        "columns": ["post_uri", "interactions"],
        "orderby": [["interactions", False]],
        "row_limit": 20,
    }
    # admin first, so a cached result would be there for the analyst to get.
    raw = _query(tokens["admin"], datasets["post_engagement_7d"], query)
    masked = _query(tokens["analyst"], datasets["post_engagement_7d"], query)
    assert raw, "post_engagement_7d is empty: nothing was checked"
    assert len(raw) == len(masked)
    assert all(r["post_uri"].startswith("at://") for r in raw)
    assert all(re.fullmatch(r"[0-9A-F]{64}", r["post_uri"]) for r in masked)


@pytest.mark.parametrize(
    "dataset",
    [
        "activity_hourly",
        "language_daily",
        "collections_seen",
        "post_engagement_7d",
        "fct_engagement",
        "erasure_sla_daily",
        "daily_rollup",
    ],
)
def test_analyst_can_read_every_dashboard_dataset(tokens, datasets, dataset):
    count = {"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "n"}
    rows = _query(tokens["analyst"], datasets[dataset], {"metrics": [count], "row_limit": 1})
    assert rows and rows[0]["n"] >= 0
