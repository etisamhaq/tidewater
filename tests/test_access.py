"""Analyst access policy, enforced by Trino (infra/trino/etc/rules.json).

Checks against the real stack that, for the `analyst` user:
* bronze and governance (including the pseudonym key) are denied;
* no identifier is readable anywhere it can query: every value that would be a
  DID or an at:// URI comes back as a keyed HMAC, the same in every table (so
  joins still work) and not the plain SHA-256 that anyone could recompute;
* content of deactivated or suspended accounts is hidden (ADR 0005), while the
  pipeline user still sees it.
"""

from __future__ import annotations

import hashlib
import hmac
import time
import uuid

import pytest
import trino

from firehose import erasure
from firehose.config import get_settings
from tests import synthetic as syn
from tests.stack import dbt, produce, run_until, write_until

pytestmark = pytest.mark.integration

TABLES = ["silver.posts", "silver.likes", "silver.reposts", "silver.follows"]


def _rows(conn, sql: str) -> list[dict]:
    cur = conn.cursor()
    cur.execute(sql)
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


def _pseudonym(key_hex: str, value: str) -> str:
    return hmac.new(bytes.fromhex(key_hex), value.encode(), hashlib.sha256).hexdigest().upper()


@pytest.fixture(scope="module")
def world():
    s = get_settings()
    run = uuid.uuid4().hex[:10]
    base = 70_000 + int(run[:4], 16)
    author, hidden, fans = base, base + 1, [base + 2 + i for i in range(5)]
    post = syn.commit(0, author=author, rkey=f"p{run}")
    post_uri = f"at://{syn.did(author)}/app.bsky.feed.post/p{run}"
    reply = syn.commit(1, author=hidden, rkey=f"h{run}")
    reply["commit"]["record"]["reply"] = {"parent": {"uri": post_uri}, "root": {"uri": post_uri}}
    likes = [
        syn.commit(10 + i, author=f, collection="app.bsky.feed.like", rkey=f"l{i}{run}")
        for i, f in enumerate(fans)
    ]
    for lk in likes:
        lk["commit"]["record"]["subject"] = {"uri": post_uri, "cid": "x"}
    # A repost, so every masked table has a row to check even on an empty lake.
    repost = syn.commit(15, author=fans[0], collection="app.bsky.feed.repost", rkey=f"r{run}")
    repost["commit"]["record"]["subject"] = {"uri": post_uri, "cid": "x"}
    follow = syn.commit(20, author=author, collection="app.bsky.graph.follow", rkey=f"f{run}")
    follow["commit"]["record"]["subject"] = syn.did(hidden)
    gone = syn.account(30, author=hidden, active=False, status="deactivated")
    # The author's account is active: visible to analysts in gold.dim_account.
    here = syn.account(31, author=author, active=True, status="active")
    events = [post, reply, *likes, repost, follow, gone, here]
    now = int(time.time() * 1e6)
    for i, ev in enumerate(events):
        ev["time_us"] = now + i
        if ev["kind"] == "commit":
            ev["commit"]["rev"] = f"rev{run}{i:03d}"
        else:
            ev["account"]["seq"] = ev["time_us"]
    produce(s, events)
    pipeline = erasure.connect(s)
    write_until(
        s,
        lambda: _rows(
            pipeline,
            f"SELECT count(*) AS n FROM lake.bronze.events WHERE strpos(rev, '{run}') > 0 "
            f"OR did = '{syn.did(hidden)}' OR (kind = 'account' AND did = '{syn.did(author)}')",
        )[0]["n"]
        >= len(events),
    )
    dbt("run", "--select", "silver", "gold.post_engagement_7d", "fct_posts", "fct_engagement")
    dbt("run", "--select", "dim_date")
    dbt("snapshot", "--select", "dim_account")
    key = _rows(pipeline, "SELECT key_hex FROM lake.governance.pseudonym_key")[0]["key_hex"]
    return {
        "run": run,
        "pipeline": pipeline,
        "analyst": erasure.connect(s, user="analyst"),
        "key": key,
        "author": syn.did(author),
        "hidden": syn.did(hidden),
        "post_uri": post_uri,
    }


@pytest.mark.parametrize("table", ["bronze.events", "governance.pseudonym_key"])
def test_restricted_schemas_are_denied(world, table):
    with pytest.raises(trino.exceptions.TrinoUserError, match="Access Denied"):
        _rows(world["analyst"], f"SELECT * FROM lake.{table} LIMIT 1")


STAR = ["gold.fct_posts", "gold.fct_engagement", "gold.dim_account"]


@pytest.mark.parametrize("table", [*TABLES, "gold.post_engagement_7d", *STAR])
def test_no_identifier_is_readable(world, table):
    rows = _rows(world["analyst"], f"SELECT * FROM lake.{table} LIMIT 5000")
    assert rows, f"{table} is empty for the analyst: nothing was checked"
    for row in rows:
        for col, v in row.items():
            if isinstance(v, str):
                assert not v.startswith(("did:", "at://")), f"{table}.{col} leaks {v}"


def test_pseudonyms_are_keyed_and_consistent(world):
    a, run = world["analyst"], world["run"]
    post = _rows(a, f"SELECT did, uri, text, cid FROM lake.silver.posts WHERE rkey = 'p{run}'")[0]
    assert post["text"] is None and post["cid"] is None
    assert post["did"] == _pseudonym(world["key"], world["author"])
    assert post["did"] != hashlib.sha256(world["author"].encode()).hexdigest().upper()
    assert post["uri"] == _pseudonym(world["key"], world["post_uri"])
    # Joinable: the like's subject is the same pseudonym as the post's uri.
    liked = _rows(a, f"SELECT DISTINCT subject_uri FROM lake.silver.likes WHERE rkey LIKE '%{run}'")
    assert [r["subject_uri"] for r in liked] == [post["uri"]]
    gold = _rows(
        a, f"SELECT likes FROM lake.gold.post_engagement_7d WHERE post_uri = '{post['uri']}'"
    )
    assert gold == [{"likes": 5}]


def test_deactivated_account_is_hidden_from_analysts_only(world):
    run, hidden = world["run"], world["hidden"]
    sql = f"SELECT count(*) AS n FROM lake.silver.posts WHERE rkey = 'h{run}'"
    assert _rows(world["pipeline"], sql)[0]["n"] == 1
    assert _rows(world["analyst"], sql)[0]["n"] == 0
    # The follow *of* the hidden account is the author's own record: still visible.
    follows = f"SELECT count(*) AS n FROM lake.silver.follows WHERE rkey = 'f{run}'"
    assert _rows(world["analyst"], follows)[0]["n"] == 1
    status = f"SELECT status FROM lake.silver.accounts WHERE did = '{hidden}'"
    assert _rows(world["pipeline"], status) == [{"status": "deactivated"}]


def test_analyst_reads_are_audited(world):
    """Who read what: the analyst's query reaches governance.query_log with the
    tables it read, and without its text (which held a filter value)."""
    run = world["run"]
    sql = f"SELECT count(*) AS n FROM lake.silver.posts WHERE rkey = 'p{run}'"
    _rows(world["analyst"], sql)
    digest = hashlib.sha256(sql.encode()).hexdigest()
    audit = f"""SELECT "user", tables, columns FROM lake.governance.query_log
                WHERE query_sha256 = '{digest}'"""

    def landed():
        return bool(_rows(world["pipeline"], audit))

    run_until(["audit", "--batch-seconds", "2"], landed, timeout=180)
    row = _rows(world["pipeline"], audit)[0]
    assert row["user"] == "analyst"
    assert "lake.silver.posts" in row["tables"]
    assert "lake.silver.posts.rkey" in row["columns"]


def test_star_schema_is_masked_joinable_and_filtered(world):
    a = world["analyst"]
    author = _pseudonym(world["key"], world["author"])
    post = _pseudonym(world["key"], world["post_uri"])
    fact = _rows(
        a, f"SELECT author_did, is_reply FROM lake.gold.fct_posts WHERE post_uri = '{post}'"
    )
    assert fact == [{"author_did": author, "is_reply": False}]
    # Same pseudonyms as silver, so facts, dimensions and silver still join.
    likes = _rows(
        a,
        "SELECT count(*) AS n FROM lake.gold.fct_engagement e JOIN lake.gold.fct_posts p "
        f"ON e.subject_uri = p.post_uri WHERE p.post_uri = '{post}' AND e.engagement_type = 'like'",
    )
    assert likes == [{"n": 5}]
    dated = _rows(
        a,
        "SELECT d.year FROM lake.gold.fct_posts p JOIN lake.gold.dim_date d USING (date_day) "
        f"WHERE p.post_uri = '{post}'",
    )
    assert len(dated) == 1
    # The deactivated account's rows are hidden here as in silver.
    hidden = world["hidden"]
    for table, col in [("fct_posts", "author_did"), ("dim_account", "did")]:
        sql = f"SELECT count(*) AS n FROM lake.gold.{table} WHERE {col} = "
        assert _rows(world["pipeline"], sql + f"'{hidden}'")[0]["n"] >= 1
        assert _rows(a, sql + f"'{_pseudonym(world['key'], hidden)}'")[0]["n"] == 0
