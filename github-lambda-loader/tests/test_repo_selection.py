"""
Offline tests for repo selection (which repos get the per-repo step).

  <cartography-venv>/bin/python -m pytest tests -q
"""

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
os.environ.setdefault("NEO4J_URI", "bolt://127.0.0.1:1")

import handler as h  # noqa: E402

START = datetime(2026, 11, 16, 4, 0, tzinfo=timezone.utc)
TAG = int(START.timestamp())


def _ts(days_before_start: float) -> str:
    return (START - timedelta(days=days_before_start)).isoformat().replace("+00:00", "Z")


def _repo(name, pushed_days_ago, archived=False, created_days_ago=1000):
    return {
        "name": name,
        "isArchived": archived,
        "pushedAt": _ts(pushed_days_ago) if pushed_days_ago is not None else None,
        "createdAt": _ts(created_days_ago),
    }


def _sel(cfg, org="o"):
    return h._validate_repo_selection(cfg, org)


ACTIVITY = [
    _repo("fresh", 10),
    _repo("edge", 180),
    _repo("stale", 181),
    _repo("archived", 5, archived=True),
    _repo("never", None),
]


# ── select_repos ───────────────────────────────────────────────────────────


def test_no_config_selects_everything():
    assert h.select_repos(ACTIVITY, _sel({}), TAG) == sorted(r["name"] for r in ACTIVITY)


def test_active_days_cutoff_and_archived():
    assert h.select_repos(ACTIVITY, _sel({"active_days": 180}), TAG) == ["edge", "fresh"]


def test_include_overrides_stale_and_archived():
    cfg = {"active_days": 180, "include": {"o": ["Stale", "archived"]}}
    assert h.select_repos(ACTIVITY, _sel(cfg), TAG) == ["archived", "edge", "fresh", "stale"]


def test_exclude_wins_over_active_and_include():
    cfg = {"active_days": 180, "include": {"o": ["stale"]}, "exclude": {"o": ["FRESH", "stale"]}}
    assert h.select_repos(ACTIVITY, _sel(cfg), TAG) == ["edge"]


def test_lists_are_per_org():
    cfg = {"active_days": 180, "include": {"other": ["stale"]}}
    assert h.select_repos(ACTIVITY, _sel(cfg), TAG) == ["edge", "fresh"]


def test_exclude_without_active_days():
    cfg = {"exclude": {"o": ["fresh"]}}
    assert "fresh" not in h.select_repos(ACTIVITY, _sel(cfg), TAG)


# ── validation ─────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "cfg",
    [
        [],
        {"active_days": 0},
        {"active_days": -1},
        {"active_days": "180"},
        {"active_days": True},
        {"include": ["a"]},
        {"include": {"o": "a"}},
        {"exclude": {"o": [1]}},
    ],
)
def test_invalid_selection(cfg):
    with pytest.raises(ValueError):
        _sel(cfg)


# ── _selected_at_finalize ──────────────────────────────────────────────────


def test_finalize_matches_core_when_nothing_changed():
    sel = _sel({"active_days": 180})
    ran = set(h.select_repos(ACTIVITY, sel, TAG))
    assert h._selected_at_finalize(ACTIVITY, sel, TAG, ran) == sorted(ran)


def test_finalize_ignores_push_during_run():
    sel = _sel({"active_days": 180})
    ran = set(h.select_repos(ACTIVITY, sel, TAG))
    now = [r if r["name"] != "stale" else _repo("stale", -0.01) for r in ACTIVITY]
    assert "stale" not in h._selected_at_finalize(now, sel, TAG, ran)


def test_finalize_expects_repo_created_during_run():
    sel = _sel({"active_days": 180})
    ran = set(h.select_repos(ACTIVITY, sel, TAG))
    now = ACTIVITY + [_repo("brand-new", -0.01, created_days_ago=-0.01)]
    assert "brand-new" in h._selected_at_finalize(now, sel, TAG, ran)


def test_finalize_tolerates_archive_during_run():
    sel = _sel({"active_days": 180})
    ran = set(h.select_repos(ACTIVITY, sel, TAG))
    now = [r if r["name"] != "fresh" else _repo("fresh", 10, archived=True) for r in ACTIVITY]
    assert "fresh" in h._selected_at_finalize(now, sel, TAG, ran)


def test_finalize_drops_repo_deleted_during_run():
    sel = _sel({"active_days": 180})
    ran = set(h.select_repos(ACTIVITY, sel, TAG))
    now = [r for r in ACTIVITY if r["name"] != "fresh"]
    assert "fresh" not in h._selected_at_finalize(now, sel, TAG, ran)
