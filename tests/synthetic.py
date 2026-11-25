"""Synthetic Jetstream events for tests. Fake DIDs, fake text: no real user data."""

from __future__ import annotations

import json
import random

BASE_US = 1_795_000_000_000_000


def did(i: int) -> str:
    return f"did:plc:test{i:020d}"


def commit(
    i: int,
    *,
    op: str = "create",
    collection: str = "app.bsky.feed.post",
    rkey: str | None = None,
    author: int | None = None,
) -> dict:
    ev = {
        "did": did(author if author is not None else i % 97),
        "time_us": BASE_US + i * 1000,
        "cursor": 1_000_000 + i,
        "kind": "commit",
        "commit": {
            "rev": f"rev{i:012d}",
            "operation": op,
            "collection": collection,
            "rkey": rkey or f"rk{i:010d}",
        },
    }
    if op != "delete":
        record = {"$type": collection, "createdAt": "2026-11-25T00:00:00.000Z"}
        if collection == "app.bsky.feed.post":
            record |= {"text": f"synthetic post {i}", "langs": ["en"]}
        elif collection in ("app.bsky.feed.like", "app.bsky.feed.repost"):
            record["subject"] = {
                "uri": f"at://{did(1)}/app.bsky.feed.post/rk{1:010d}",
                "cid": "bafytest",
            }
        elif collection == "app.bsky.graph.follow":
            record["subject"] = did((i + 1) % 97)
        ev["commit"]["record"] = record
        ev["commit"]["cid"] = f"bafy{i}"
    return ev


def account(i: int, *, author: int, active: bool, status: str | None) -> dict:
    body = {
        "active": active,
        "did": did(author),
        "seq": 5_000_000 + i,
        "time": "2026-11-25T00:00:00.000Z",
    }
    if status:
        body["status"] = status
    return {
        "did": did(author),
        "time_us": BASE_US + i * 1000,
        "cursor": 1_000_000 + i,
        "kind": "account",
        "account": body,
    }


def stream(n: int, seed: int = 7) -> list[bytes]:
    rng = random.Random(seed)
    colls = [
        "app.bsky.feed.post",
        "app.bsky.feed.like",
        "app.bsky.feed.repost",
        "app.bsky.graph.follow",
    ]
    out = []
    for i in range(n):
        r = rng.random()
        if r < 0.01:
            ev = {
                "did": did(i % 97),
                "time_us": BASE_US + i * 1000,
                "cursor": 1_000_000 + i,
                "kind": "identity",
                "identity": {"did": did(i % 97), "seq": 9_000_000 + i},
            }
        else:
            ev = commit(i, collection=rng.choice(colls))
        out.append(json.dumps(ev).encode())
    return out
