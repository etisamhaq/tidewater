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


HIDE_ACCOUNTS = {
    "filter": "did NOT IN (SELECT did FROM lake.silver.accounts WHERE status IN ("
    + ", ".join(f"'{s}'" for s in HIDDEN_STATUSES)
    + ") AND did IS NOT NULL)",
    "filter_environment": AS_PIPELINE,
}

# analyst-readable tables that hold identifiers: table -> (row filter?, masks)
ANALYST_TABLES = {
    ("gold", "post_engagement_7d"): (False, [pseudonym("post_uri")]),
    ("silver", "posts"): (
        True,
        [null("text"), null("cid")]
        + [pseudonym(c) for c in ("did", "uri", "reply_parent_uri", "reply_root_uri")],
    ),
    ("silver", "likes|reposts"): (
        True,
        [pseudonym(c) for c in ("did", "uri", "subject_uri", "subject_did")],
    ),
    ("silver", "follows"): (True, [pseudonym(c) for c in ("did", "uri", "subject_did")]),
}


def rules() -> dict:
    tables = [
        {
            "user": "admin|pipeline",
            "privileges": ["SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP", "GRANT_SELECT"],
        }
    ]
    # First match wins: specific gold tables before the gold-wide rule.
    for (schema, table), (hide, masks) in ANALYST_TABLES.items():
        rule = {
            "group": ANALYSTS,
            "catalog": "lake",
            "schema": schema,
            "table": table,
            "privileges": ["SELECT"],
        }
        if hide:
            rule |= HIDE_ACCOUNTS
        rule["columns"] = masks
        tables.append(rule)
        if schema == "gold" and table == "post_engagement_7d":
            # Other gold tables hold aggregates only.
            tables.append(
                {"group": ANALYSTS, "catalog": "lake", "schema": "gold", "privileges": ["SELECT"]}
            )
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
    }


if __name__ == "__main__":
    text = json.dumps(rules(), indent=2) + "\n"
    for t in TARGETS:
        t.write_text(text)
        print(f"wrote {t.relative_to(ROOT)}")
