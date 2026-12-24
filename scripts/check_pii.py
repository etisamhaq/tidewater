"""Fail on data that is not classified, or classified as personal and readable.

    python scripts/check_pii.py                        after `dbt parse` (CI, every PR)
    python scripts/check_pii.py --catalog              after `dbt docs generate` (integration)

1. Every column documented on every dbt model carries meta.pii, one of
   identifier, content or none.
2. With --catalog, every column the built tables actually have is documented:
   a new column added to a model's SQL without a classification fails.
3. Every identifier or content column of a table the analyst role can read is
   masked for the analyst in the Trino rules (infra/trino/etc/rules.json).
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / "dbt" / "target"
RULES = ROOT / "infra" / "trino" / "etc" / "rules.json"
CLASSES = {"identifier", "content", "none"}
PERSONAL = {"identifier", "content"}


def analyst_access(rules: dict, schema: str, table: str) -> tuple[bool, set[str]]:
    """(can read, masked columns) for the analysts group, by Trino's first-match rule."""
    for rule in rules["tables"]:
        if not re.fullmatch(rule.get("user", ".*"), "analyst"):
            continue
        if not re.fullmatch(rule.get("group", ".*"), "analysts"):
            continue
        if not re.fullmatch(rule.get("catalog", ".*"), "lake"):
            continue
        if not re.fullmatch(rule.get("schema", ".*"), schema):
            continue
        if not re.fullmatch(rule.get("table", ".*"), table):
            continue
        readable = "SELECT" in rule.get("privileges", [])
        masked = {
            c["name"] for c in rule.get("columns", []) if "mask" in c or c.get("allow") is False
        }
        return readable, masked
    return False, set()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog", action="store_true", help="also compare with target/catalog.json")
    a = ap.parse_args()
    manifest = json.loads((TARGET / "manifest.json").read_text())
    catalog = json.loads((TARGET / "catalog.json").read_text())["nodes"] if a.catalog else {}
    rules = json.loads(RULES.read_text())
    errors = []
    for uid, node in manifest["nodes"].items():
        if node["resource_type"] not in ("model", "snapshot"):
            continue
        schema, name = node["schema"], node["name"]
        fq = f"{schema}.{name}"
        documented = {c.lower(): col for c, col in node["columns"].items()}
        for col, spec in documented.items():
            pii = (spec.get("meta") or {}).get("pii") or (
                spec.get("config", {}).get("meta") or {}
            ).get("pii")
            if pii not in CLASSES:
                errors.append(f"{fq}.{col}: meta.pii must be one of {sorted(CLASSES)}, not {pii!r}")
        if not documented:
            errors.append(f"{fq}: no columns documented (each needs meta.pii)")
        if uid in catalog:
            actual = {c.lower() for c in catalog[uid]["columns"]}
            for col in sorted(actual - set(documented)):
                errors.append(f"{fq}.{col}: column exists but is not documented/classified")
        readable, masked = analyst_access(rules, schema, name)
        if readable:
            for col, spec in documented.items():
                pii = (spec.get("meta") or {}).get("pii")
                if pii in PERSONAL and col not in masked:
                    errors.append(
                        f"{fq}.{col}: {pii} column readable by analyst without a mask "
                        "(infra/trino/build_rules.py)"
                    )
    for e in errors:
        print(f"::error::{e}")
    print(f"PII check: {len(errors)} problem(s)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
