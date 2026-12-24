"""Move image tags between environments' Kustomize overlays.

    python scripts/promote.py --to dev --sha <git sha>      CI, after a green main build
    python scripts/promote.py --from dev --to staging       a promotion PR
    python scripts/promote.py --from staging --to prod      a promotion PR

Promoting from an environment first asks Argo CD whether that environment is
synced to exactly those tags and healthy, and refuses otherwise. Without a
reachable Argo CD (no `argocd` CLI or not logged in) it refuses too, unless
--skip-health-check is given, which a reviewer then sees in the PR.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ORDER = ["dev", "staging", "prod"]
IMAGES = ["firehose-app", "firehose-orchestration"]


def overlay(env: str) -> Path:
    return ROOT / "k8s" / "overlays" / f"aws-{env}" / "kustomization.yaml"


def read_tags(env: str) -> dict[str, str]:
    text = overlay(env).read_text()
    tags = {}
    for name in IMAGES:
        m = re.search(rf"- name: {name}\n\s+newName: \S+\n\s+newTag: (\S+)", text)
        if not m:
            sys.exit(f"{overlay(env)}: no newTag for {name}")
        tags[name] = m.group(1)
    return tags


def write_tags(env: str, tags: dict[str, str]) -> None:
    path = overlay(env)
    text = path.read_text()
    for name, tag in tags.items():
        text = re.sub(rf"(- name: {name}\n\s+newName: \S+\n\s+newTag: )\S+", rf"\g<1>{tag}", text)
    path.write_text(text)


def healthy(env: str, tags: dict[str, str]) -> tuple[bool, str]:
    if not shutil.which("argocd"):
        return False, "the argocd CLI is not installed"
    out = subprocess.run(
        ["argocd", "app", "get", f"firehose-{env}", "-o", "json"],
        capture_output=True,
        text=True,
    )
    if out.returncode != 0:
        return False, out.stderr.strip() or "argocd app get failed"
    app = json.loads(out.stdout)
    status = app.get("status", {})
    sync = status.get("sync", {}).get("status")
    health = status.get("health", {}).get("status")
    images = set(status.get("summary", {}).get("images", []))
    missing = [t for t in tags.values() if not any(i.endswith(f":{t}") for i in images)]
    if sync != "Synced" or health != "Healthy":
        return False, f"firehose-{env} is {sync}/{health}"
    if missing:
        return False, f"firehose-{env} is not running tags {missing}"
    return True, f"firehose-{env} is Synced/Healthy on {sorted(tags.values())}"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="src", choices=ORDER[:-1])
    ap.add_argument("--to", dest="dst", choices=ORDER, required=True)
    ap.add_argument("--sha", help="set this tag (only with --to dev)")
    ap.add_argument("--skip-health-check", action="store_true")
    a = ap.parse_args()

    if a.sha:
        if a.src or a.dst != "dev":
            sys.exit("--sha only sets dev; later environments are promoted from the previous one")
        tags = dict.fromkeys(IMAGES, a.sha)
    else:
        if not a.src or ORDER.index(a.dst) != ORDER.index(a.src) + 1:
            sys.exit("promote one step at a time: dev -> staging -> prod")
        tags = read_tags(a.src)
        if "GIT_SHA" in tags.values():
            sys.exit(f"{a.src} has never been deployed (tags are placeholders)")
        ok, why = healthy(a.src, tags)
        if not ok and not a.skip_health_check:
            sys.exit(f"refusing to promote: {why} (use --skip-health-check to override)")
        print(why if ok else f"health check skipped: {why}")

    if read_tags(a.dst) == tags:
        print(f"{a.dst} already has {tags}")
        return
    write_tags(a.dst, tags)
    print(f"{a.dst}: {tags}")


if __name__ == "__main__":
    main()
