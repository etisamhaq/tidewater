"""Disaster-recovery drills on the Compose stack, each timed (docs/runbooks/disaster-recovery.md).

    uv run python scripts/dr_drill.py --list
    uv run python scripts/dr_drill.py lost-files          # one drill
    uv run python scripts/dr_drill.py all --out drills.jsonl

Each drill breaks something for real, recovers it with the runbook's command,
checks the table reads the same row count as before, and reports the recovery
time (RTO) and data lost (RPO). Run with the writer stopped (docker compose
stop writer) so row counts are stable; the drills do not need it.

  lost-files     every object of silver.posts deleted   -> firehose dr restore
  lost-catalog   catalog entries of a whole layer gone  -> firehose dr register
  lost-gold      gold.fct_engagement dropped            -> dbt rebuild from silver
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from firehose import dr, erasure
from firehose.config import get_settings
from firehose.lake import catalog

ROOT = Path(__file__).resolve().parent.parent


def _count(conn, table: str) -> int:
    return erasure.execute(conn, f"SELECT count(*) FROM lake.{table}")[0][0]


def lost_files(s) -> dict:
    table = "silver.posts"
    conn = erasure.connect(s)
    cat = catalog(s)
    before = _count(conn, table)
    prefix = cat.load_table(table).location().split(f"{s.bucket}/", 1)[1].rstrip("/") + "/"
    time.sleep(1.5)  # S3 LastModified has one-second precision
    as_of = datetime.now(UTC)
    time.sleep(1.5)
    keys = list(dr.history(s, prefix))
    client = dr.s3(s)
    for key in keys:
        client.delete_object(Bucket=s.bucket, Key=key)
    broken = _probe(conn, table)
    t0 = time.monotonic()
    result = dr.restore_table(s, table, as_of)
    rto = time.monotonic() - t0
    after = _count(conn, table)
    return {"objects_deleted": len(keys), "broken": broken, "rows_before": before,
            "rows_after": after, "rto_s": round(rto, 1), "rpo": "0 (to the moment of loss)",
            "objects_restored": result["restored"]}  # fmt: skip


def lost_catalog(s) -> dict:
    ns = "silver"
    conn = erasure.connect(s)
    cat = catalog(s)
    tables = sorted(t[-1] for t in cat.list_tables(ns))
    before = {t: _count(conn, f"{ns}.{t}") for t in tables}
    # Record where each table's metadata is, so a failed recovery can be finished by hand.
    locations = {t: cat.load_table((ns, t)).metadata_location for t in tables}
    print(json.dumps(locations), file=sys.stderr)
    for t in tables:
        cat.drop_table((ns, t))  # catalog entry only: the files stay
    broken = _probe(conn, f"{ns}.{tables[0]}")
    t0 = time.monotonic()
    result = dr.register_all(s, [ns])
    rto = time.monotonic() - t0
    after = {t: _count(conn, f"{ns}.{t}") for t in tables}
    return {"tables": len(tables), "broken": broken, "registered": len(result["registered"]),
            "failed": result["failed"],
            "rows_match": before == after, "rto_s": round(rto, 1),
            "rpo": "0 (newest metadata file of each table)"}  # fmt: skip


def lost_gold(s) -> dict:
    table = "gold.fct_engagement"
    conn = erasure.connect(s)
    _dbt_run("fct_engagement")  # caught up with silver, so before and after compare
    before = _count(conn, table)
    erasure.execute(conn, f"DROP TABLE lake.{table}")
    broken = _probe(conn, table)
    t0 = time.monotonic()
    _dbt_run("fct_engagement")
    rto = time.monotonic() - t0
    after = _count(conn, table)
    return {"broken": broken, "rows_before": before, "rows_after": after,
            "rto_s": round(rto, 1), "rpo": "0 (derived from silver)"}  # fmt: skip


def _dbt_run(model: str) -> None:
    subprocess.run(
        ["dbt", "run", "--select", model, "--profiles-dir", "."],
        cwd=ROOT / "dbt",
        check=True,
        stdout=subprocess.DEVNULL,
    )


def _probe(conn, table: str) -> str:
    """Show the failure is real before recovering from it."""
    try:
        _count(conn, table)
        return "still readable"
    except Exception as e:  # noqa: BLE001
        return type(e).__name__ + ": " + str(e).splitlines()[0][:120]


DRILLS = {"lost-files": lost_files, "lost-catalog": lost_catalog, "lost-gold": lost_gold}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("drill", nargs="?", choices=[*DRILLS, "all"])
    p.add_argument("--list", action="store_true")
    p.add_argument("--out", help="append one JSON line per drill")
    args = p.parse_args()
    if args.list or not args.drill:
        print("\n".join(DRILLS))
        return
    s = get_settings()
    ok = True
    for name in DRILLS if args.drill == "all" else [args.drill]:
        result = {"drill": name, "at": datetime.now(UTC).isoformat(timespec="seconds")}
        result |= DRILLS[name](s)
        passed = result.get("rows_match", result.get("rows_before") == result.get("rows_after"))
        result["passed"] = bool(passed)
        ok &= result["passed"]
        print(json.dumps(result))
        if args.out:
            with open(args.out, "a") as f:
                f.write(json.dumps(result) + "\n")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
