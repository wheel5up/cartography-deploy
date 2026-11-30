"""
Uniqueness constraints for concurrent repo steps, against a real Neo4j.
Skipped unless NEO4J_TEST_URI is set; the database is WIPED (data and schema).
"""

import os
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
os.environ.setdefault("NEO4J_URI", "bolt://127.0.0.1:1")

import handler as h  # noqa: E402

URI = os.environ.get("NEO4J_TEST_URI")
pytestmark = pytest.mark.skipif(not URI, reason="NEO4J_TEST_URI not set")


def _wipe(s):
    s.run("MATCH (n) DETACH DELETE n").consume()
    for r in s.run("SHOW CONSTRAINTS YIELD name").data():
        s.run(f"DROP CONSTRAINT `{r['name']}`").consume()
    for r in s.run("SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP'").data():
        s.run(f"DROP INDEX `{r['name']}`").consume()


@pytest.fixture
def driver():
    import neo4j

    d = neo4j.GraphDatabase.driver(URI)
    with d.session() as s:
        _wipe(s)
    yield d
    with d.session() as s:
        _wipe(s)
    d.close()


def _id_indexes(s, label):
    return s.run(
        "SHOW INDEXES YIELD labelsOrTypes, properties, owningConstraint "
        "WHERE labelsOrTypes = [$l] AND properties = ['id'] RETURN owningConstraint",
        l=label,
    ).data()


def test_fresh_database(driver):
    with driver.session() as s:
        assert h._ensure_unique_constraints(s) == list(h.UNIQUE_ID_LABELS)
        assert h._missing_constraints(s) == []
        for label in h.UNIQUE_ID_LABELS:
            assert [r["owningConstraint"] for r in _id_indexes(s, label)] == [f"g2_unique_{label}_id"]


def test_replaces_cartography_plain_index_and_is_idempotent(driver):
    with driver.session() as s:
        for label in h.UNIQUE_ID_LABELS:
            s.run(f"CREATE INDEX IF NOT EXISTS FOR (n:{label}) ON (n.id)").consume()
        assert h._ensure_unique_constraints(s) == list(h.UNIQUE_ID_LABELS)
        assert h._ensure_unique_constraints(s) == []
        # cartography runs this before every load: must be a no-op now
        for label in h.UNIQUE_ID_LABELS:
            s.run(f"CREATE INDEX IF NOT EXISTS FOR (n:{label}) ON (n.id);").consume()
            assert len(_id_indexes(s, label)) == 1


def test_duplicates_restore_index_and_raise(driver):
    import neo4j

    with driver.session() as s:
        s.run("CREATE INDEX IF NOT EXISTS FOR (n:GitHubDependency) ON (n.id)").consume()
        s.run("CREATE (:GitHubDependency {id: 'x'}), (:GitHubDependency {id: 'x'})").consume()
        with pytest.raises(neo4j.exceptions.Neo4jError):
            h._ensure_unique_constraints(s)
        assert [r["owningConstraint"] for r in _id_indexes(s, "GitHubDependency")] == [None]
        assert "GitHubDependency" in h._missing_constraints(s)


def test_concurrent_merge_creates_one_node(driver):
    with driver.session() as s:
        h._ensure_unique_constraints(s)
    ids = [f"npm|pkg{i}" for i in range(200)]
    errors = []

    def load(order):
        try:
            with driver.session() as s:
                for _ in range(5):
                    s.execute_write(
                        lambda tx: tx.run(
                            "UNWIND $ids AS id MERGE (d:GitHubDependency {id: id}) SET d.lastupdated = 1",
                            ids=order,
                        ).consume()
                    )
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=load, args=(o,)) for o in (ids, ids[::-1], ids, ids[::-1])]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    with driver.session() as s:
        assert s.run("MATCH (d:GitHubDependency) RETURN count(d) AS n").single()["n"] == 200
