"""
Manifest failure tracking against a real Neo4j (the Cypher is the logic).
Skipped unless NEO4J_TEST_URI is set; the database is WIPED.

  docker run -d --rm --name carto-test-neo4j -p 17687:7687 -e NEO4J_AUTH=none neo4j:5-community
  NEO4J_TEST_URI=bolt://localhost:17687 <cartography-venv>/bin/python -m pytest tests -q
"""

import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
os.environ.setdefault("NEO4J_URI", "bolt://127.0.0.1:1")

import handler as h  # noqa: E402

URI = os.environ.get("NEO4J_TEST_URI")
pytestmark = pytest.mark.skipif(not URI, reason="NEO4J_TEST_URI not set")

ORG = "o"
ORG_URL = "https://github.com/o"
REPO_URL = "https://github.com/o/r"
ROW = {"url": REPO_URL, "name": "r", "fullname": "o/r", "defaultbranch": "main", "owner_org_id": ORG_URL}
PATHS = [f"/o/r/blob/main/m{i}/package-lock.json" for i in range(3)]
R = [1000, 2000, 3000, 4000, 5000]


@pytest.fixture
def session():
    import neo4j

    driver = neo4j.GraphDatabase.driver(URI)
    with driver.session() as s:
        s.run("MATCH (n) DETACH DELETE n").consume()
        s.run(
            "CREATE (o:GitHubOrganization {id: $org_url})<-[:OWNER]-(:GitHubRepository {id: $repo_url, name: 'r'})",
            org_url=ORG_URL, repo_url=REPO_URL,
        ).consume()
        yield s
    driver.close()


def _run(monkeypatch, session, tag, failing):
    """One repo step under `tag`; manifests whose index is in `failing` fail (after retry)."""
    monkeypatch.setattr(h, "_list_manifest_paths", lambda *a: list(PATHS))
    monkeypatch.setattr(
        h, "_fetch_one_manifest",
        lambda t, o, r, pos, p: None if pos in failing else {"blobPath": p, "dependencies": {"nodes": []}},
    )
    monkeypatch.setattr(h.repos, "enrich_dependencies_with_lockfile_versions", lambda *a: None)
    _, safe, info = h._repo_deps(session, None, ORG, "r", ROW, tag)
    return safe, info


def _m(session, i):
    rec = session.run(
        "MATCH (:GitHubRepository {id: $r})-[:HAS_MANIFEST]->(m {id: $id})<-[:RESOURCE]-(:GitHubOrganization) "
        "RETURN m",
        r=REPO_URL, id=f"{REPO_URL}#{PATHS[i]}",
    ).single()
    return dict(rec["m"]) if rec else None


def _f(m):
    return (m["lastupdated"], m.get("g2_last_fetched"), m.get("g2_fail_streak"),
            m.get("g2_first_failed"), m.get("g2_fail_count"))


def _counts(session, tag):
    return h._manifest_run_counts(session, ORG_URL, tag)


def test_a_never_synced_keeps_failing_then_recovers(monkeypatch, session):
    # lastupdated, last_fetched, streak, first_failed, fail_count
    expect = [(R[0], None, 1, R[0], 1), (R[1], None, 2, R[0], 2), (R[2], None, 3, R[0], 3)]
    for tag, want in zip(R, expect):
        safe, info = _run(monkeypatch, session, tag, {0})
        assert safe is True and info["manifestsNeverSynced"] == 1 and info["manifestsCarriedForward"] == 0
        m = _m(session, 0)
        assert _f(m) == want and m.get("dependencies_count") is None
    assert _counts(session, R[2]) == {
        "fetched": 2, "carriedForward": 0, "neverSynced": 1, "failingRepeatedly": 1, "recovered": 0,
    }
    safe, info = _run(monkeypatch, session, R[3], set())
    assert _f(_m(session, 0)) == (R[3], R[3], 0, None, 3)
    assert _counts(session, R[3])["recovered"] == 1 and _counts(session, R[3])["neverSynced"] == 0


def test_b_synced_then_failing(monkeypatch, session):
    _run(monkeypatch, session, R[0], set())
    assert _f(_m(session, 1)) == (R[0], R[0], 0, None, 0)
    for n, tag in enumerate(R[1:4], start=1):
        safe, info = _run(monkeypatch, session, tag, {1})
        assert safe is True and info["manifestsCarriedForward"] == 1 and info["manifestsNeverSynced"] == 0
        assert _f(_m(session, 1)) == (tag, R[0], n, R[1], n)
    assert _counts(session, R[3]) == {
        "fetched": 2, "carriedForward": 1, "neverSynced": 0, "failingRepeatedly": 1, "recovered": 0,
    }


def test_c_flapping(monkeypatch, session):
    _run(monkeypatch, session, 500, set())
    plan = [{2}, set(), {2}, set(), {2}]
    expect = [(R[0], 500, 1, R[0], 1), (R[1], R[1], 0, None, 1), (R[2], R[1], 1, R[2], 2),
              (R[3], R[3], 0, None, 2), (R[4], R[3], 1, R[4], 3)]
    for tag, failing, want in zip(R, plan, expect):
        _run(monkeypatch, session, tag, failing)
        assert _f(_m(session, 2)) == want


def test_d_fails_once_recovers(monkeypatch, session):
    _run(monkeypatch, session, R[0], {0})
    assert _f(_m(session, 0)) == (R[0], None, 1, R[0], 1)
    _run(monkeypatch, session, R[1], set())
    assert _f(_m(session, 0)) == (R[1], R[1], 0, None, 1)
    assert _counts(session, R[1]) == {
        "fetched": 3, "carriedForward": 0, "neverSynced": 0, "failingRepeatedly": 0, "recovered": 1,
    }


def test_same_tag_rerun_counts_once(monkeypatch, session):
    # Repo step failed mid-way and Step Functions re-ran it under the same tag.
    _run(monkeypatch, session, R[0], {0})
    _run(monkeypatch, session, R[0], {0})
    assert _f(_m(session, 0)) == (R[0], None, 1, R[0], 1)
    # Re-run where it now fetches: fetched, not "recovered" (no earlier run failed).
    _run(monkeypatch, session, R[1], {0})
    _run(monkeypatch, session, R[1], set())
    m = _m(session, 0)
    assert _f(m) == (R[1], R[1], 0, None, 2)
    assert _counts(session, R[1])["recovered"] == 0 and _counts(session, R[1])["fetched"] == 3


def test_e_orphaned_manifest_is_unsafe(monkeypatch, session):
    _run(monkeypatch, session, R[0], set())
    session.run(
        "MATCH (:GitHubRepository)-[hm:HAS_MANIFEST]->(m {id: $id}) DELETE hm", id=f"{REPO_URL}#{PATHS[1]}"
    ).consume()
    safe, info = _run(monkeypatch, session, R[1], {1})
    assert safe is False
