"""Game days: break one thing on the Compose stack and check the right alert fires.

    uv run python scripts/gameday.py --list
    uv run python scripts/gameday.py writer-down          # one scenario
    uv run python scripts/gameday.py all                  # every scenario, in turn

Each scenario stops a service, waits for the expected alert to reach
Alertmanager (which proves rule, scrape and routing end to end), then restores
the service and waits for the alert to resolve. The roadmap's exit criterion is
that every paging alert has fired in a drill and reached a human: run this with
a real receiver configured in infra/alertmanager/alertmanager.yml.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.request
from dataclasses import dataclass

ALERTMANAGER = "http://localhost:9093"


@dataclass
class Scenario:
    service: str
    alert: str
    labels: dict[str, str]
    timeout_s: int
    runbook: str
    expected: str


SCENARIOS = {
    "writer-down": Scenario(
        "writer",
        "ServiceDown",
        {"job": "writer"},
        300,
        "docs/runbooks/service-down.md",
        "Kafka keeps the backlog; on restart the writer resumes from the offsets in bronze.",
    ),
    "ingest-down": Scenario(
        "ingest",
        "ServiceDown",
        {"job": "ingest"},
        300,
        "docs/runbooks/service-down.md",
        "Jetstream keeps ~36 h; on restart ingest resumes from its cursor.",
    ),
    "kafka-down": Scenario(
        "kafka",
        "WriterStalled",
        {},
        720,
        "docs/runbooks/platform.md#kafka",
        "Ingest backpressures, the writer commits nothing; both resume without loss.",
    ),
    "trino-down": Scenario(
        "trino",
        "ServiceDown",
        {"job": "trino"},
        300,
        "docs/runbooks/platform.md",
        "Transforms and lake metrics fail; the writer is unaffected (it commits via the catalog).",
    ),
    "catalog-db-down": Scenario(
        "catalog-db",
        "CatalogDatabaseDown",
        {},
        300,
        "docs/runbooks/platform.md#catalog-database",
        "Every lake commit fails and retries; nothing partial is committed.",
    ),
    "transform-stopped": Scenario(
        "dagster-daemon",
        "SilverStale",
        {},
        1500,
        "docs/runbooks/transform.md#stale",
        "Silver ages past 15 min; the freshness SLO starts burning.",
    ),
}


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


def active(alert: str, labels: dict[str, str]) -> bool:
    with urllib.request.urlopen(f"{ALERTMANAGER}/api/v2/alerts?active=true", timeout=10) as r:
        alerts = json.load(r)
    return any(
        a["labels"].get("alertname") == alert
        and all(a["labels"].get(k) == v for k, v in labels.items())
        for a in alerts
    )


def wait(alert: str, labels: dict[str, str], want: bool, timeout_s: int) -> float | None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        if active(alert, labels) == want:
            return time.monotonic() - t0
        time.sleep(10)
    return None


def run(name: str, sc: Scenario) -> bool:
    print(f"\n== {name}: stop {sc.service}; expect {sc.alert} {sc.labels or ''}")
    print(f"   expected behaviour: {sc.expected}")
    print(f"   runbook: {sc.runbook}")
    compose("stop", sc.service)
    try:
        fired = wait(sc.alert, sc.labels, True, sc.timeout_s)
    finally:
        compose("start", sc.service)
    if fired is None:
        print(f"   FAIL: {sc.alert} did not reach Alertmanager within {sc.timeout_s}s")
        return False
    print(f"   fired after {fired:.0f}s; {sc.service} restarted")
    resolved = wait(sc.alert, sc.labels, False, 900)
    print(f"   resolved after {resolved:.0f}s" if resolved else "   WARN: not resolved in 15 min")
    return resolved is not None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", nargs="?", choices=[*SCENARIOS, "all"])
    ap.add_argument("--list", action="store_true")
    a = ap.parse_args()
    if a.list or not a.scenario:
        for name, sc in SCENARIOS.items():
            print(f"{name:18} stop {sc.service:15} expect {sc.alert}")
        return
    names = list(SCENARIOS) if a.scenario == "all" else [a.scenario]
    results = {n: run(n, SCENARIOS[n]) for n in names}
    print("\n" + "\n".join(f"{'PASS' if ok else 'FAIL'}  {n}" for n, ok in results.items()))
    sys.exit(0 if all(results.values()) else 1)


if __name__ == "__main__":
    main()
