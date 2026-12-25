"""Disaster recovery for the lake (docs/adr/0011-disaster-recovery.md).

The lake bucket is versioned. Every delete or overwrite leaves the previous
bytes as a *noncurrent version* for a restore window, then they are purged:

* `purge_noncurrent()` (run by maintenance every hour) deletes versions that
  have been noncurrent for longer than the window. With a 20 h window and
  hourly maintenance, erased bytes are still gone within the 24 h
  physical-erasure SLO (ADR 0005): erasure, compaction and orphan removal take
  the bytes out of the current state within about 3 h, and the window starts
  then. On AWS a lifecycle rule expires noncurrent versions after 1 day as a
  backstop.
* `restore_table()` puts a table back as it was at a point inside the window:
  every object under the table's location returns to the version that was
  current then, the catalog entry is re-registered at that time's metadata
  file, and every erasure request applied since then is applied again, so a
  restore never brings back data that was erased after the restore point.
* `register_all()` rebuilds the catalog after it is lost (catalog database or
  Glue), from the newest metadata file of every table in the bucket.
"""

from __future__ import annotations

import contextlib
import logging
import os
import re
from collections import defaultdict
from datetime import UTC, datetime, timedelta

import boto3

from firehose.config import Settings

log = logging.getLogger(__name__)

RESTORE_WINDOW = timedelta(hours=float(os.environ.get("LAKE_RESTORE_WINDOW_HOURS", "20")))
WAREHOUSE = "warehouse/"
# Restoring this one to the past would forget erasure requests made since.
NEVER_RESTORE = {"governance.erasure_requests"}
# dbt's staging tables; a failed run leaves their directories behind.
DBT_TEMP_SUFFIX = "__dbt_tmp"

_METADATA = re.compile(r"(?:^|/)(?:v?(\d+)[-.]).*\.metadata\.json$")
_TABLE_DIR = re.compile(r"^(?P<name>[A-Za-z0-9_]+?)(?:-[0-9a-f]{32})?$")


def s3(s: Settings):
    if s.s3_endpoint:
        return boto3.client(
            "s3",
            endpoint_url=s.s3_endpoint,
            aws_access_key_id=s.s3_access_key,
            aws_secret_access_key=s.s3_secret_key,
            region_name=s.s3_region,
        )
    return boto3.client("s3", region_name=s.s3_region)  # IRSA credentials


def ensure_versioning(s: Settings) -> None:
    """Locally `firehose init` turns versioning on; on AWS Terraform does."""
    if not s.s3_endpoint:
        return
    s3(s).put_bucket_versioning(Bucket=s.bucket, VersioningConfiguration={"Status": "Enabled"})


def versioning_status(s: Settings) -> str:
    return s3(s).get_bucket_versioning(Bucket=s.bucket).get("Status", "Disabled")


# ---- version history --------------------------------------------------------


def history(s: Settings, prefix: str) -> dict[str, list[dict]]:
    """Every version and delete marker under `prefix`, per key, newest first."""
    client = s3(s)
    out: dict[str, list[dict]] = defaultdict(list)
    pages = client.get_paginator("list_object_versions").paginate(Bucket=s.bucket, Prefix=prefix)
    for page in pages:
        for v in page.get("Versions", []):
            out[v["Key"]].append(
                {
                    "key": v["Key"],
                    "version_id": v["VersionId"],
                    "at": v["LastModified"],
                    "latest": v["IsLatest"],
                    "marker": False,
                    "size": v.get("Size", 0),
                }  # fmt: skip
            )
        for d in page.get("DeleteMarkers", []):
            out[d["Key"]].append(
                {
                    "key": d["Key"],
                    "version_id": d["VersionId"],
                    "at": d["LastModified"],
                    "latest": d["IsLatest"],
                    "marker": True,
                    "size": 0,
                }  # fmt: skip
            )
    for entries in out.values():
        # LastModified has second precision: the latest entry breaks ties.
        entries.sort(key=lambda e: (e["at"], e["latest"]), reverse=True)
    return out


def _delete_versions(s: Settings, entries: list[dict]) -> None:
    client = s3(s)
    for i in range(0, len(entries), 500):
        chunk = entries[i : i + 500]
        try:
            resp = client.delete_objects(
                Bucket=s.bucket,
                Delete={
                    "Objects": [{"Key": e["key"], "VersionId": e["version_id"]} for e in chunk],
                    "Quiet": True,
                },
            )
            if resp.get("Errors"):
                raise RuntimeError(resp["Errors"][:3])
        except Exception:  # noqa: BLE001 - stores without multi-delete of versions
            for e in chunk:
                client.delete_object(Bucket=s.bucket, Key=e["key"], VersionId=e["version_id"])


def purge_noncurrent(
    s: Settings, older_than: timedelta = RESTORE_WINDOW, prefix: str = WAREHOUSE
) -> dict:
    """Delete versions noncurrent for longer than `older_than`, then the delete
    markers left with nothing behind them. Returns counts."""
    now = datetime.now(UTC)
    doomed: list[dict] = []
    markers: list[dict] = []
    freed = 0
    for entries in history(s, prefix).values():
        kept_older = False
        for i in range(1, len(entries)):
            # An entry stopped being current when the next newer one appeared.
            if now - entries[i - 1]["at"] >= older_than:
                doomed.append(entries[i])
                freed += entries[i]["size"]
            else:
                kept_older = True
        if entries[0]["marker"] and not kept_older:
            markers.append(entries[0])
    _delete_versions(s, doomed)
    _delete_versions(s, markers)
    result = {"versions": len(doomed), "markers": len(markers), "bytes": freed}
    log.info("purged noncurrent versions older than %s: %s", older_than, result)
    return result


# ---- restore ----------------------------------------------------------------


def _metadata_number(key: str) -> int | None:
    m = _METADATA.search(key)
    return int(m.group(1)) if m else None


def metadata_as_of(hist: dict[str, list[dict]], as_of: datetime) -> str | None:
    """The metadata file that was the table's newest at `as_of`."""
    best: tuple[int, datetime, str] | None = None
    for key, entries in hist.items():
        n = _metadata_number(key)
        if n is None:
            continue
        at = next((e for e in entries if e["at"] <= as_of), None)
        if at is None or at["marker"]:
            continue
        cand = (n, at["at"], key)
        if best is None or cand > best:
            best = cand
    return best[2] if best else None


def restore_prefix(s: Settings, hist: dict[str, list[dict]], as_of: datetime) -> dict:
    """Make every key's current version the one that was current at `as_of`."""
    client = s3(s)
    restored = unchanged = newer = 0
    for key, entries in hist.items():
        at = next((e for e in entries if e["at"] <= as_of), None)
        if at is None or at["marker"]:
            newer += 1  # did not exist then: left for orphan removal
            continue
        if entries[0]["version_id"] == at["version_id"]:
            unchanged += 1
            continue
        client.copy_object(
            Bucket=s.bucket,
            Key=key,
            CopySource={"Bucket": s.bucket, "Key": key, "VersionId": at["version_id"]},
        )
        restored += 1
    return {"restored": restored, "unchanged": unchanged, "newer": newer}


def table_locations(s: Settings, namespace: str) -> dict[str, list[str]]:
    """Table name -> location prefixes under the warehouse (Trino adds a
    random suffix to each table's directory, so one name can have several)."""
    client = s3(s)
    out: dict[str, list[str]] = defaultdict(list)
    for ns_dir in (f"{WAREHOUSE}{namespace}/", f"{WAREHOUSE}{namespace}.db/"):
        pages = client.get_paginator("list_object_versions").paginate(
            Bucket=s.bucket, Prefix=ns_dir, Delimiter="/"
        )
        for page in pages:
            for p in page.get("CommonPrefixes", []):
                name = p["Prefix"][len(ns_dir) :].rstrip("/")
                m = _TABLE_DIR.match(name)
                if m:
                    out[m.group("name")].append(p["Prefix"])
    return out


def _location_prefix(s: Settings, cat, table: str) -> str:
    try:
        loc = cat.load_table(table).location()
    except Exception as e:  # noqa: BLE001 - dropped from the catalog: find it in the bucket
        ns, name = table.split(".")
        cands = table_locations(s, ns).get(name, [])
        if len(cands) != 1:
            raise RuntimeError(f"{table}: {len(cands)} locations in the bucket {cands}") from e
        return cands[0]
    return loc.split(f"{s.bucket}/", 1)[1].rstrip("/") + "/"


def _register(cat, table: str, metadata_location: str) -> None:
    from pyiceberg.exceptions import NoSuchTableError

    with contextlib.suppress(NoSuchTableError):
        cat.drop_table(table)  # catalog entry only: the files stay
    cat.register_table(tuple(table.split(".")), metadata_location)


def restore_table(
    s: Settings,
    table: str,
    as_of: datetime,
    *,
    location: str | None = None,
    erase_where: str | None = None,
) -> dict:
    """Put `table` (namespace.name) back as it was at `as_of`."""
    from firehose import erasure
    from firehose.lake import catalog

    if table in NEVER_RESTORE:
        raise ValueError(f"{table} is never restored to the past: it would forget erasure requests")
    if datetime.now(UTC) - as_of > RESTORE_WINDOW:
        log.warning("%s is outside the restore window (%s)", as_of, RESTORE_WINDOW)
    cat = catalog(s)
    prefix = location or _location_prefix(s, cat, table)
    hist = history(s, prefix)
    meta = metadata_as_of(hist, as_of)
    if meta is None:
        raise RuntimeError(f"{table}: no metadata file existed under {prefix} at {as_of}")
    result = {"table": table, "as_of": as_of.isoformat(), "location": prefix}
    result |= restore_prefix(s, hist, as_of)
    _register(cat, table, f"s3://{s.bucket}/{meta}")
    result["metadata"] = meta
    where = erase_where if erase_where is not None else dict(erasure.LAYERS).get(f"lake.{table}")
    result["reerased_rows"] = erasure.reapply(s, as_of, {f"lake.{table}": where}) if where else 0
    log.info("restored %s", result)
    return result


def register_all(s: Settings, namespaces: list[str]) -> dict:
    """After losing the catalog: register every table found in the bucket that
    the catalog does not know, at its newest metadata file. Leftovers of
    failed dbt runs (`*__dbt_tmp`) are skipped; a table that cannot be
    registered is reported and the rest carry on."""
    from firehose.lake import catalog

    cat = catalog(s)
    now = datetime.now(UTC)
    registered, present, skipped, failed = [], [], [], {}
    for ns in namespaces:
        cat.create_namespace_if_not_exists(ns)
        known = {t[-1] for t in cat.list_tables(ns)}
        for name, prefixes in sorted(table_locations(s, ns).items()):
            ident = f"{ns}.{name}"
            if name in known:
                present.append(ident)
                continue
            if name.endswith(DBT_TEMP_SUFFIX):
                skipped.append(ident)
                continue
            # Several directories (dropped and recreated): take the newest metadata.
            best = None
            for prefix in prefixes:
                meta = metadata_as_of(history(s, prefix + "metadata/"), now)
                if meta:
                    at = s3(s).head_object(Bucket=s.bucket, Key=meta)["LastModified"]
                    if best is None or at > best[0]:
                        best = (at, meta)
            if not best:
                continue  # dropped with purge: nothing current to register
            try:
                cat.register_table((ns, name), f"s3://{s.bucket}/{best[1]}")
                registered.append(ident)
            except Exception as e:  # noqa: BLE001 - report it, recover the others
                failed[ident] = f"{best[1]}: {e}"
    log.info(
        "registered %d tables (%d already present, %d skipped, %d failed)",
        len(registered), len(present), len(skipped), len(failed),
    )  # fmt: skip
    return {"registered": registered, "already_present": len(present),
            "skipped": skipped, "failed": failed}  # fmt: skip
