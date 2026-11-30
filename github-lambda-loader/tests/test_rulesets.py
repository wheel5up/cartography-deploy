"""
Plan-restricted ruleset 403s (one repo) must not fail the org's privileged fetch.

  <cartography-venv>/bin/python -m pytest tests -q
"""

import os
import sys
from pathlib import Path

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
os.environ.setdefault("NEO4J_URI", "bolt://127.0.0.1:1")

import handler as h  # noqa: E402

PLAN_MSG = (
    '{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature.",'
    '"status":"403"}'
)


def _http_error(status, text):
    resp = requests.Response()
    resp.status_code = status
    resp._content = text.encode()
    return requests.exceptions.HTTPError(f"{status} Client Error", response=resp)


@pytest.fixture
def fake_rest(monkeypatch):
    """repos.fetch_all_rest_api_pages raising per endpoint, as upstream does with raise_on_status=(403, 404)."""
    errors = {}

    def fetch(token, base_url, endpoint, *a, **k):
        if endpoint in errors:
            raise errors[endpoint]
        return [{"id": 1}]

    monkeypatch.setattr(h.repos, "fetch_all_rest_api_pages", fetch)
    return errors


def test_plan_restricted_403_is_empty_and_recorded(fake_rest):
    fake_rest["/repos/acme/old/rulesets"] = _http_error(403, PLAN_MSG)
    skipped = []
    with h._plan_restricted_rulesets_as_empty(skipped):
        assert h.repos.fetch_all_rest_api_pages("t", "u", "/repos/acme/old/rulesets", "rulesets") == []
        assert h.repos.fetch_all_rest_api_pages("t", "u", "/repos/acme/live/rulesets", "rulesets") == [{"id": 1}]
    assert skipped == ["old"]


@pytest.mark.parametrize(
    "endpoint,status,text",
    [
        ("/repos/acme/r/rulesets", 403, '{"message":"Resource not accessible by integration"}'),
        ("/repos/acme/r/rulesets", 404, PLAN_MSG),
        ("/repos/acme/r/environments", 403, PLAN_MSG),
    ],
)
def test_other_errors_still_raise(fake_rest, endpoint, status, text):
    fake_rest[endpoint] = _http_error(status, text)
    skipped = []
    with pytest.raises(requests.exceptions.HTTPError):
        with h._plan_restricted_rulesets_as_empty(skipped):
            h.repos.fetch_all_rest_api_pages("t", "u", endpoint, "rulesets")
    assert skipped == []


def test_patch_is_removed_after_use(fake_rest):
    before = h.repos.fetch_all_rest_api_pages
    with pytest.raises(RuntimeError):
        with h._plan_restricted_rulesets_as_empty([]):
            assert h.repos.fetch_all_rest_api_pages is not before
            raise RuntimeError
    assert h.repos.fetch_all_rest_api_pages is before


def test_privileged_fetch_survives_one_restricted_repo(fake_rest, monkeypatch):
    """Upstream's real get_repo_privileged_details_by_url, with GraphQL faked."""
    from types import SimpleNamespace

    nodes = [
        {"name": n, "url": f"https://github.com/acme/{n}", "branchProtectionRules": {"nodes": []}}
        for n in ("old", "live")
    ]
    monkeypatch.setattr(h.repos, "fetch_all", lambda *a, **k: (SimpleNamespace(nodes=nodes), None))
    monkeypatch.setattr(h.repos, "call_github_rest_api", lambda *a, **k: {"id": 1, "name": "x"})
    monkeypatch.setattr(h.repos, "_normalize_rest_ruleset", lambda d: d)
    fake_rest["/repos/acme/old/rulesets"] = _http_error(403, PLAN_MSG)

    with pytest.raises(requests.exceptions.HTTPError):
        h.repos.get_repo_privileged_details_by_url("t", h.GRAPHQL_URL, "acme")

    skipped = []
    with h._plan_restricted_rulesets_as_empty(skipped):
        out = h.repos.get_repo_privileged_details_by_url("t", h.GRAPHQL_URL, "acme")
    assert skipped == ["old"]
    assert out["https://github.com/acme/old"]["rulesets"]["totalCount"] == 0
    assert out["https://github.com/acme/live"]["rulesets"]["totalCount"] == 1
    assert out["https://github.com/acme/live"]["branchProtectionRules"] == {"nodes": []}
