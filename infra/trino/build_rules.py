"""Generates Trino's access rules. Edit here, not in the JSON.

Writes the same rules.json for Compose (infra/trino/etc) and Kubernetes
(k8s/platform/trino); CI fails if either copy differs from this file's output.

Rules for people match groups, not user names: Trino's file group provider
(groups.txt, in Git, so access is granted by a reviewed PR) puts users in
`analysts`. Locally the `analyst` user is the only member; on AWS the members
are people's SSO identities. Service identities (pipeline, admin, monitoring)
are matched by user.

Policy for the `analysts` group (docs/design.md#access-control):
* bronze and governance: denied;
* identifiers (DIDs, at:// URIs): keyed HMAC-SHA256, hex. Keyed because DIDs
  are public: an unkeyed hash is reversed by hashing a list of known DIDs. The
  key is in lake.governance.pseudonym_key, read with the pipeline identity;
  the same value gets the same pseudonym in every table, so joins still work;
* post text and content ids: null;
* rows of deactivated or suspended accounts: hidden (ADR 0005). Deleted and
  taken-down accounts are erased instead.
"""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TARGETS = [ROOT / "infra/trino/etc/rules.json", ROOT / "k8s/platform/trino/rules.json"]

HIDDEN_STATUSES = ("deactivated", "suspended")
KEY = "(SELECT key_hex FROM lake.governance.pseudonym_key)"
AS_PIPELINE = {"user": "pipeline"}
ANALYSTS = "analysts"


def pseudonym(col: str) -> dict:
    return {
        "name": col,
        "mask": f"to_hex(hmac_sha256(to_utf8({col}), from_hex({KEY})))",
        "mask_environment": AS_PIPELINE,
    }


def null(col: str) -> dict:
    return {"name": col, "mask": "CAST(NULL AS varchar)"}


def hide_accounts(col: str = "did") -> dict:
    return {
        "filter": f"{col} NOT IN (SELECT did FROM lake.silver.accounts WHERE status IN ("
        + ", ".join(f"'{s}'" for s in HIDDEN_STATUSES)
        + ") AND did IS NOT NULL)",
        "filter_environment": AS_PIPELINE,
    }


# (schema, table) -> (row filter column or None, column masks). Every table
# analysts may read is listed: the rest of gold is not readable by default, so
# a new table with identifiers cannot leak before it has masks here.
ANALYST_TABLES = {
    ("gold", "post_engagement_7d"): (None, [pseudonym("post_uri")]),
    (
        "gold",
        "activity_hourly|collections_seen|language_daily|erasure_sla_daily|dim_date|daily_rollup",
    ): (
        None,
        [],
    ),
    ("gold", "fct_posts"): (
        "author_did",
        [pseudonym(c) for c in ("post_uri", "author_did", "reply_root_uri")],
    ),
    ("gold", "fct_engagement"): (
        "actor_did",
        [pseudonym(c) for c in ("engagement_uri", "actor_did", "subject_uri", "subject_did")],
    ),
    ("gold", "dim_account"): ("did", [pseudonym("did"), pseudonym("account_version_id")]),
    ("gold", "trending_windows"): (None, [pseudonym("post_uri")]),
    ("silver", "posts"): (
        "did",
        [null("text"), null("cid")]
        + [pseudonym(c) for c in ("did", "uri", "reply_parent_uri", "reply_root_uri")],
    ),
    ("silver", "likes|reposts"): (
        "did",
        [pseudonym(c) for c in ("did", "uri", "subject_uri", "subject_did")],
    ),
    ("silver", "follows"): ("did", [pseudonym(c) for c in ("did", "uri", "subject_did")]),
}


def rules() -> dict:
    tables = [
        {
            "user": "admin|pipeline",
            "privileges": ["SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP", "GRANT_SELECT"],
        }
    ]
    # First match wins. No schema-wide gold rule: a gold table is readable by
    # analysts only once it is listed in ANALYST_TABLES.
    for (schema, table), (hide_col, masks) in ANALYST_TABLES.items():
        rule = {
            "group": ANALYSTS,
            "catalog": "lake",
            "schema": schema,
            "table": table,
            "privileges": ["SELECT"],
        }
        if hide_col:
            rule |= hide_accounts(hide_col)
        if masks:
            rule["columns"] = masks
        tables.append(rule)
    tables.append(
        {
            "group": ANALYSTS,
            "catalog": "lake",
            "schema": "information_schema",
            "privileges": ["SELECT"],
        }
    )
    return {
        "catalogs": [
            {"user": "admin|pipeline", "catalog": ".*", "allow": "all"},
            {"group": ANALYSTS, "catalog": "lake", "allow": "read-only"},
            {"catalog": "system", "allow": "read-only"},
            {"catalog": "lake|system", "allow": "none"},
        ],
        "schemas": [
            {"user": "admin|pipeline", "owner": True},
            {
                "group": ANALYSTS,
                "catalog": "lake",
                "schema": "gold|silver|information_schema",
                "owner": False,
            },
        ],
        "tables": tables,
        # /metrics (OpenMetrics) and the other management endpoints. Prometheus
        # scrapes as "monitoring", which can read no data at all.
        "system_information": [{"user": "admin|monitoring", "allow": ["read"]}],
        # Superset authenticates as itself and runs each query as the person
        # who asked (user impersonation), never as a service identity. Applies
        # where Trino authenticates (AWS); locally there is no principal.
        "impersonation": [
            {
                "original_user": "superset",
                "new_user": "(?!(admin|pipeline|monitoring|superset)$).+",
                "allow": True,
            },
        ],
    }


if __name__ == "__main__":
    text = json.dumps(rules(), indent=2) + "\n"
    for t in TARGETS:
        t.write_text(text)
        print(f"wrote {t.relative_to(ROOT)}")
