"""Generates the Superset dashboards-as-code bundle. Edit here, not the YAML.

Writes infra/superset/assets/ (Superset's v1 import format: one database, its
datasets, charts and dashboards), which the Superset image bakes in and
bootstrap.sh imports. CI fails if the committed YAML differs from this output.

Dataset columns come from the dbt contracts (dbt/models/gold/schema.yml), so a
dashboard cannot reference a column the model does not have. UUIDs are derived
from names, so re-generating is stable and re-importing overwrites in place.

    uv run python infra/superset/build_assets.py
"""

from __future__ import annotations

import shutil
import uuid
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "infra/superset/assets"
NS = uuid.UUID("6b1f3c9e-2f4e-4d0b-9a59-3f0c1a7e5d21")
VERSION = "1.0.0"
DATABASE = "Lake (Trino)"
TS = "timestamp(6) with time zone"


def uid(kind: str, name: str) -> str:
    return str(uuid.uuid5(NS, f"{kind}:{name}"))


def gold_contracts() -> dict[str, dict[str, str]]:
    doc = yaml.safe_load((ROOT / "dbt/models/gold/schema.yml").read_text())
    return {m["name"]: {c["name"]: c["data_type"] for c in m["columns"]} for m in doc["models"]}


# gold.daily_rollup is written by Spark (spark/jobs/daily_rollup.py), not dbt.
DAILY_ROLLUP = {
    "day": "date",
    "collection": "varchar",
    "operation": "varchar",
    "events": "bigint",
    "distinct_actors": "bigint",
    "source_snapshot_id": "bigint",
    "computed_at": TS,
}

# dataset -> its time column (None: no time axis)
DATASETS = {
    "activity_hourly": "hour",
    "language_daily": "day",
    "collections_seen": "first_seen",
    "post_engagement_7d": None,
    "fct_engagement": "event_ts",
    "erasure_sla_daily": "day",
    "daily_rollup": "day",
}


def metric(column: str, aggregate: str = "SUM") -> dict:
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": column},
        "aggregate": aggregate,
        "label": f"{aggregate}({column})",
    }


COUNT = {"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "count"}


def time_range(column: str, since: str) -> list[dict]:
    return [
        {
            "clause": "WHERE",
            "expressionType": "SIMPLE",
            "subject": column,
            "operator": "TEMPORAL_RANGE",
            "comparator": since,
        }
    ]


def equals(column: str, value: str) -> dict:
    return {
        "clause": "WHERE",
        "expressionType": "SIMPLE",
        "subject": column,
        "operator": "==",
        "comparator": value,
    }


def timeseries(viz, x, grain, metrics, groupby=(), since="Last week", limit=10, filters=()):
    return {
        "viz_type": viz,
        "x_axis": x,
        "time_grain_sqla": grain,
        "metrics": list(metrics),
        "groupby": list(groupby),
        "adhoc_filters": time_range(x, since) + list(filters),
        "series_limit": limit,
        "row_limit": 10000,
        "show_legend": True,
        "rich_tooltip": True,
    }


def table(columns, order_by, limit=50, filters=()):
    return {
        "viz_type": "table",
        "query_mode": "raw",
        "all_columns": list(columns),
        "order_by_cols": [f'["{order_by}", false]'],
        "row_limit": limit,
        "adhoc_filters": list(filters),
        "server_pagination": False,
    }


# dashboard -> [(chart title, dataset, params, width out of 12)]
DASHBOARDS = {
    "Network activity": [
        (
            "Events per hour by record type",
            "activity_hourly",
            timeseries(
                "echarts_timeseries_line",
                "hour",
                "PT1H",
                [metric("events")],
                ["collection"],
                limit=8,
            ),
            12,
        ),
        (
            "Posts per day by language",
            "language_daily",
            timeseries(
                "echarts_timeseries_bar",
                "day",
                "P1D",
                [metric("posts")],
                ["primary_lang"],
                since="Last month",
            ),
            6,
        ),
        (
            "Record types seen",
            "collections_seen",
            table(["collection", "namespace", "first_seen", "events"], "events", limit=100),
            6,
        ),
    ],
    "Engagement": [
        (
            "Likes and reposts per day",
            "fct_engagement",
            timeseries(
                "echarts_timeseries_bar",
                "event_ts",
                "P1D",
                [COUNT],
                ["engagement_type"],
                since="Last month",
            ),
            12,
        ),
        (
            "Most engaged posts, last 7 days",
            "post_engagement_7d",
            table(["post_uri", "likes", "reposts", "interactions"], "interactions"),
            12,
        ),
    ],
    "Governance": [
        (
            "Erasure latency, p95 seconds per day",
            "erasure_sla_daily",
            timeseries(
                "echarts_timeseries_line",
                "day",
                "P1D",
                [metric("p95_seconds", "MAX")],
                ["scope"],
                since="Last quarter",
            ),
            8,
        ),
        (
            "Erasure SLO breaches (over 15 minutes), last 30 days",
            "erasure_sla_daily",
            {
                "viz_type": "big_number_total",
                "metric": metric("breaches_15m"),
                "adhoc_filters": time_range("day", "Last month"),
                "subheader": "requests applied later than the 15-minute target",
            },
            4,
        ),
    ],
    "Daily exact figures": [
        (
            "Distinct actors per day (exact, Spark)",
            "daily_rollup",
            timeseries(
                "echarts_timeseries_line",
                "day",
                "P1D",
                [metric("distinct_actors", "MAX")],
                since="Last quarter",
                filters=[equals("collection", "*")],
            ),
            12,
        ),
        (
            "Exact daily totals, reconciled with Trino",
            "daily_rollup",
            table(
                ["day", "events", "distinct_actors", "source_snapshot_id", "computed_at"],
                "day",
                limit=90,
                filters=[equals("collection", "*")],
            ),
            12,
        ),
    ],
}


def database() -> dict:
    return {
        "database_name": DATABASE,
        # The user here is only a placeholder: with impersonate_user, every
        # query runs as the Superset user who asked (Trino user = username).
        "sqlalchemy_uri": "trino://superset@trino:8080/lake",
        "cache_timeout": None,
        "expose_in_sqllab": True,
        "allow_run_async": False,
        "allow_ctas": False,
        "allow_cvas": False,
        "allow_dml": False,
        "allow_file_upload": False,
        "impersonate_user": True,
        "extra": {
            "allows_virtual_table_explore": True,
            # Cache per user: masked and unmasked results never share a key.
            "per_user_caching": True,
            "engine_params": {"connect_args": {"source": "superset"}},
            "schemas_allowed_for_file_upload": [],
        },
        "uuid": uid("database", DATABASE),
        "version": VERSION,
    }


def dataset(name: str, columns: dict[str, str], dttm: str | None) -> dict:
    return {
        "table_name": name,
        "main_dttm_col": dttm,
        "description": None,
        "default_endpoint": None,
        "offset": 0,
        "cache_timeout": None,
        "schema": "gold",
        "catalog": None,
        "sql": None,
        "params": None,
        "template_params": None,
        "filter_select_enabled": True,
        "fetch_values_predicate": None,
        "extra": None,
        "normalize_columns": False,
        "always_filter_main_dttm": False,
        "uuid": uid("dataset", name),
        "metrics": [
            {
                "metric_name": "count",
                "verbose_name": "COUNT(*)",
                "metric_type": "count",
                "expression": "COUNT(*)",
                "description": None,
                "d3format": None,
                "currency": None,
                "extra": None,
                "warning_text": None,
            }
        ],
        "columns": [
            {
                "column_name": col,
                "verbose_name": None,
                "is_dttm": typ in ("date", TS),
                "is_active": True,
                "type": typ.upper(),
                "advanced_data_type": None,
                "groupby": True,
                "filterable": True,
                "expression": None,
                "description": None,
                "python_date_format": None,
                "extra": None,
            }
            for col, typ in columns.items()
        ],
        "version": VERSION,
        "database_uuid": uid("database", DATABASE),
    }


def chart(title: str, ds: str, params: dict) -> dict:
    return {
        "slice_name": title,
        "description": None,
        "certified_by": None,
        "certification_details": None,
        "viz_type": params["viz_type"],
        "params": params | {"datasource": f"{uid('dataset', ds)}__table"},
        "query_context": None,
        "cache_timeout": None,
        "uuid": uid("chart", title),
        "version": VERSION,
        "dataset_uuid": uid("dataset", ds),
    }


def dashboard(title: str, charts: list) -> dict:
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}},
    }
    rows, width = [], 12
    for i, (name, _, _, w) in enumerate(charts):
        if width + w > 12:
            rows.append([])
            width = 0
        rows[-1].append((i, name, w))
        width += w
    for r, row in enumerate(rows):
        row_id = f"ROW-{r}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for i, name, w in row:
            chart_id = f"CHART-{i}"
            position[row_id]["children"].append(chart_id)
            position[chart_id] = {
                "type": "CHART",
                "id": chart_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                # chartId is a placeholder: the importer replaces it with the
                # real id of the chart whose uuid this is.
                "meta": {
                    "width": w,
                    "height": 50,
                    "chartId": i + 1,
                    "uuid": uid("chart", name),
                    "sliceName": name,
                },
            }
    return {
        "dashboard_title": title,
        "description": None,
        "css": "",
        "slug": title.lower().replace(" ", "-"),
        "certified_by": "",
        "certification_details": "",
        "published": True,
        "uuid": uid("dashboard", title),
        "position": position,
        "metadata": {
            "color_scheme": "",
            # Gold refreshes every 5 minutes; so do the dashboards.
            "refresh_frequency": 300,
            "expanded_slices": {},
            "label_colors": {},
            "timed_refresh_immune_slices": [],
            "cross_filters_enabled": True,
            "default_filters": "{}",
            "chart_configuration": {},
            "native_filter_configuration": [],
        },
        "version": VERSION,
    }


def files() -> dict[str, dict]:
    contracts = gold_contracts() | {"daily_rollup": DAILY_ROLLUP}
    out = {
        "metadata.yaml": {
            "version": VERSION,
            "type": "Dashboard",
            "timestamp": "2026-12-25T00:00:00+00:00",
        },
        "databases/lake_trino.yaml": database(),
    }
    for name, dttm in DATASETS.items():
        out[f"datasets/lake_trino/{name}.yaml"] = dataset(name, contracts[name], dttm)
    for title, charts in DASHBOARDS.items():
        slug = title.lower().replace(" ", "_")
        out[f"dashboards/{slug}.yaml"] = dashboard(title, charts)
        for name, ds, params, _ in charts:
            if ds not in DATASETS:
                raise SystemExit(f"chart {name!r} uses unknown dataset {ds!r}")
            for col in params.get("all_columns", []) + params.get("groupby", []):
                if col not in contracts[ds]:
                    raise SystemExit(f"chart {name!r}: {ds} has no column {col!r}")
            fname = "".join(c if c.isalnum() else "_" for c in name.lower()).strip("_")
            out[f"charts/{fname}.yaml"] = chart(name, ds, params)
    return out


def main() -> None:
    if OUT.exists():
        shutil.rmtree(OUT)
    for rel, doc in files().items():
        path = OUT / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(doc, sort_keys=False, width=100))
    print(f"wrote {len(files())} files to {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
