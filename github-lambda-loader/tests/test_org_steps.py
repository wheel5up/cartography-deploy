"""
Offline tests for the org-level steps split out of org_core.

  <cartography-venv>/bin/python -m pytest tests -q
"""

import os
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
os.environ.setdefault("NEO4J_URI", "bolt://127.0.0.1:1")

import handler as h  # noqa: E402
from cartography.intel.github.repos import UserAffiliationAndRepoPermission  # noqa: E402


class FakeDriver:
    def session(self, **k):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def close(self):
        pass


def _run(monkeypatch, step, fn_name, fake):
    monkeypatch.setattr(h, "_get_neo4j_driver", lambda: FakeDriver())
    monkeypatch.setattr(h, "_get_credential", lambda org: "tok")
    monkeypatch.setitem(h._ORG_STEPS, step, fake)
    return h.handler({"step": step, "org": "o", "update_tag": 1}, None)


def test_org_steps_are_valid_steps():
    for step in h._ORG_STEPS:
        assert step in h.STEPS


def test_handler_dispatches_org_steps(monkeypatch):
    for step in h._ORG_STEPS:
        r = _run(monkeypatch, step, step, lambda *a: {"orgSafe": {step: True}})
        assert r["status"] == "SUCCEEDED" and r["orgSafe"] == {step: True}


def test_org_dependabot_safe_flag(monkeypatch):
    loaded = []
    monkeypatch.setattr(
        h.dependabot_alerts, "get", lambda *a: SimpleNamespace(cleanup_safe=False, alerts=[])
    )
    monkeypatch.setattr(h.dependabot_alerts, "load_alerts", lambda *a: loaded.append(a))
    assert h._org_dependabot(None, "tok", "o", 1) == {"orgSafe": {"dependabot": False}}
    assert loaded == []


def test_org_collaborators_loads_both_affiliations(monkeypatch):
    repos_listed = [
        {"name": "a", "url": "u/a", "directCollaborators": {"totalCount": 1},
         "outsideCollaborators": {"totalCount": 0}},
        None,
    ]
    monkeypatch.setattr(h, "_list_repo_collab_counts", lambda token, org: repos_listed)

    def fake_get(repo_data, affiliation, org, url, token):
        assert repo_data is repos_listed
        if affiliation == "DIRECT":
            return {"u/a": [UserAffiliationAndRepoPermission({"url": "user1"}, "WRITE", "DIRECT")]}
        return {"u/a": []}

    loads = []
    monkeypatch.setattr(h.repos, "_get_repo_collaborators_for_multiple_repos", fake_get)
    monkeypatch.setattr(
        h.repos, "load_collaborators", lambda s, tag, data, aff: loads.append((aff, data))
    )
    assert h._org_collaborators(None, "tok", "o", 1) == {"orgSafe": {}}
    direct = dict(loads)["DIRECT"]
    assert direct["WRITE"] == [{"url": "user1", "repo_url": "u/a", "affiliation": "DIRECT"}]
    assert all(v == [] for v in dict(loads)["OUTSIDE"].values())
