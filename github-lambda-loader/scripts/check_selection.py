#!/usr/bin/env python3
"""
Dry run of repo selection: what org_core would hand the repo Map, using the
real App credentials and the same code path. Read-only (no Neo4j, no writes).

  PY=<cartography-venv>/bin/python
  # live SSM config, every configured org
  $PY scripts/check_selection.py
  # candidate config before put-parameter, one org, list the names
  $PY scripts/check_selection.py --org my-org --config repo-selection.json --list

Requires AWS credentials for the cartography account and AWS_REGION.
Optional GH_TOKEN (a member's token that sees the whole org): fails if the
App can't see every repo GH_TOKEN can.
"""

import argparse
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
if not os.environ.get("AWS_REGION"):
    sys.exit("set AWS_REGION")
os.environ.setdefault("AWS_DEFAULT_REGION", os.environ["AWS_REGION"])
os.environ.setdefault("NEO4J_URI", "bolt://unused:1")

import handler as h  # noqa: E402


def check(org: str, raw_selection: dict, tag: int, show: bool) -> bool:
    selection = h._validate_repo_selection(raw_selection, org)
    activity = h._list_repo_activity(h._get_credential(org), org)
    selected = h.select_repos(activity, selection, tag)
    names = {r["name"].lower() for r in activity}
    by_vis = Counter(r.get("visibility") for r in activity)
    sel_set = set(selected)
    sel_vis = Counter(r.get("visibility") for r in activity if r["name"] in sel_set)
    archived = sum(1 for r in activity if r.get("isArchived"))

    print(f"== {org}")
    print(f"  visible to App: {len(activity)}  {dict(by_vis)}  archived={archived}")
    print(f"  selected:       {len(selected)}  {dict(sel_vis)}")
    ok = True
    if os.environ.get("GH_TOKEN"):
        ref = {r["name"] for r in h._list_repo_activity(os.environ["GH_TOKEN"], org)}
        hidden = sorted(ref - {r["name"] for r in activity})
        print(f"  visible to GH_TOKEN: {len(ref)}  hidden from App: {len(hidden)}")
        if hidden:
            print(f"  FAIL: App can't see {len(hidden)} repos (not on All repositories?), e.g. {hidden[:5]}")
            ok = False
    for key in ("include", "exclude"):
        missing = sorted(n for n in selection[key] if n not in names)
        if missing:
            print(f"  WARN: {key} names not found in {org}: {missing}")
            ok = False
    if show:
        for n in selected:
            print(f"    {n}")
    return ok


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--org", help="default: every org in /cartography/github-lambda/orgs")
    ap.add_argument("--config", help="candidate selection JSON file (default: live SSM)")
    ap.add_argument("--tag", type=int, help="run start epoch (default: now)")
    ap.add_argument("--list", action="store_true", help="print selected repo names")
    args = ap.parse_args()

    raw = json.loads(Path(args.config).read_text()) if args.config else h._load_repo_selection()
    print(f"selection: {json.dumps(raw)}")
    tag = args.tag or int(time.time())
    orgs = [args.org] if args.org else sorted(h._load_orgs())
    results = [check(o, raw, tag, args.list) for o in orgs]
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
