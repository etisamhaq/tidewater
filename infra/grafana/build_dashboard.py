"""Generates dashboards/firehose.json. Edit here, not in the JSON."""

import json
from pathlib import Path

PANELS = [
    # (title, type, unit, [(expr, legend)], width)
    ("Row: Ingest", None, None, [], 24),
    (
        "Events received / s",
        "timeseries",
        "ops",
        [("sum by (kind) (rate(firehose_ingest_events_total[1m]))", "{{kind}}")],
        12,
    ),
    (
        "Behind Jetstream",
        "timeseries",
        "s",
        [("firehose_ingest_source_lag_seconds", "source lag")],
        6,
    ),
    ("Socket connected", "stat", "none", [("firehose_ingest_connected", "")], 3),
    (
        "Reconnects (1h)",
        "stat",
        "none",
        [("sum(increase(firehose_ingest_reconnects_total[1h]))", "")],
        3,
    ),
    ("Row: Bronze writer", None, None, [], 24),
    (
        "Rows committed / s",
        "timeseries",
        "ops",
        [("rate(firehose_writer_rows_total[5m])", "rows/s")],
        8,
    ),
    (
        "Messages not yet in bronze",
        "timeseries",
        "short",
        [("sum(firehose_writer_consumer_lag)", "lag")],
        8,
    ),
    (
        "Commit latency p95",
        "timeseries",
        "s",
        [("histogram_quantile(0.95, rate(firehose_writer_commit_seconds_bucket[15m]))", "p95")],
        4,
    ),
    ("Dead-lettered (1h)", "stat", "none", [("increase(firehose_writer_dlq_total[1h])", "")], 2),
    (
        "Fenced batches (24h)",
        "stat",
        "none",
        [("increase(firehose_writer_fenced_total[24h])", "")],
        2,
    ),
    ("Row: Lake health", None, None, [], 24),
    (
        "Freshness by table",
        "timeseries",
        "s",
        [("firehose_lake_freshness_seconds", "{{table}}")],
        8,
    ),
    ("Data files", "timeseries", "short", [("firehose_lake_data_files", "{{table}}")], 8),
    (
        "Average file size",
        "timeseries",
        "decmbytes",
        [("firehose_lake_avg_file_mb", "{{table}}")],
        8,
    ),
    ("Row: Erasure", None, None, [], 24),
    ("Deletes waiting", "timeseries", "short", [("firehose_erasure_pending", "pending")], 12),
    (
        "Oldest waiting delete (SLO 15m)",
        "timeseries",
        "s",
        [("firehose_erasure_oldest_pending_seconds", "oldest")],
        12,
    ),
]


def build() -> dict:
    panels, x, y, pid = [], 0, 0, 1
    for title, kind, unit, targets, w in PANELS:
        if kind is None:
            if x:
                x, y = 0, y + 8
            panels.append(
                {
                    "id": pid,
                    "type": "row",
                    "title": title.removeprefix("Row: "),
                    "gridPos": {"x": 0, "y": y, "w": 24, "h": 1},
                    "collapsed": False,
                }
            )
            y, pid = y + 1, pid + 1
            continue
        if x + w > 24:
            x, y = 0, y + 8
        panel = {
            "id": pid,
            "type": kind,
            "title": title,
            "datasource": {"type": "prometheus", "uid": "prom"},
            "gridPos": {"x": x, "y": y, "w": w, "h": 8},
            "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
            "targets": [
                {"refId": chr(65 + i), "expr": e, "legendFormat": lg}
                for i, (e, lg) in enumerate(targets)
            ],
        }
        if title.startswith("Oldest waiting"):
            panel["fieldConfig"]["defaults"]["thresholds"] = {
                "mode": "absolute",
                "steps": [{"color": "green", "value": None}, {"color": "red", "value": 900}],
            }
            panel["fieldConfig"]["defaults"]["custom"] = {"thresholdsStyle": {"mode": "line"}}
        panels.append(panel)
        x, pid = x + w, pid + 1
    return {
        "uid": "firehose",
        "title": "Firehose lakehouse",
        "schemaVersion": 39,
        "refresh": "30s",
        "time": {"from": "now-3h", "to": "now"},
        "tags": ["firehose"],
        "panels": panels,
    }


if __name__ == "__main__":
    out = Path(__file__).parent / "dashboards" / "firehose.json"
    out.write_text(json.dumps(build(), indent=2) + "\n")
    print(f"wrote {out}")
