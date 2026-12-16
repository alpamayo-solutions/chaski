"""The read contract's test cases against chaski's readers.

The shared core's cases ship with chaski (``chaski/graph/shared/``) and run
against the core reader; PREKIT's profile cases (``tests/vectors/``) run
against the profile reader of the extra, and, where they say so, against the
core reader with the core's expectation (forward rule).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from chaski.graph import CORE, FeedState, canonical, paths
from chaski.graph import nodeset as shared
from chaski.prekit import PrekitProfile

HERE = Path(__file__).parent
SHARED = Path(shared.__file__).parent / "shared"


def _load(folder: Path, fmt: str) -> list[tuple[str, dict[str, Any]]]:
    out = []
    for f in sorted(folder.glob("*.json")):
        v = json.loads(f.read_text(encoding="utf-8"))
        if v.get("format") == fmt:
            out.append((f.stem, v))
    return out


SHARED_FEED = _load(SHARED / "feed" / "vectors", "feed-vector/1")
PREKIT_FEED = _load(HERE / "vectors" / "prekit-feed", "feed-vector/1")
PATHS = _load(SHARED / "read" / "vectors", "path-vector/1")
RECORDS = _load(HERE / "vectors" / "prekit-record", "record-vector/1")


def _compare(want: dict[str, Any], got: dict[str, Any]) -> list[str]:
    return [
        f"{k}: expected {json.dumps(v, sort_keys=True)}, got {json.dumps(got.get(k), sort_keys=True)}"
        for k, v in want.items()
        if got.get(k) != v
    ]


def _run(vec: dict[str, Any], profile: Any) -> tuple[list[str], dict[str, Any]]:
    holds = vec.get("reader", {}).get("holds_state", True)
    state = FeedState(profile() if profile is not CORE else CORE, holds_state=holds)
    fails = []
    for n, step in enumerate(vec["steps"]):
        if "feed" in step:
            state.feed_page(step["feed"])
        elif "snapshot" in step:
            state.snapshot_page(step["snapshot"], step.get("request"))
        elif "error" in step:
            state.error(step["error"]["status"], step["error"]["body"], step.get("route", "feed"))
        elif "observe" in step:
            fails += [f"step {n}: {m}" for m in _compare(step["observe"], _observe(state))]
    return fails, _observe(state)


def _observe(state: FeedState) -> dict[str, Any]:
    """The reader's observation in format feed-vector/1: a core reader has no
    place rows and no owner changes, which the format shows as empty."""
    return {"placements": {}, "access_parents": {}, "owner_changes": {}, **state.observe()}


def test_there_are_cases_of_every_kind():
    assert len(SHARED_FEED) >= 15
    assert len(PREKIT_FEED) >= 7
    assert len(PATHS) >= 3
    assert len(RECORDS) >= 7


@pytest.mark.parametrize(("name", "vec"), SHARED_FEED, ids=[n for n, _ in SHARED_FEED])
def test_a_core_case_holds_for_the_core_reader(name, vec):
    assert vec["core"] is True
    fails, got = _run(vec, CORE)
    fails += _compare(vec.get("expect_core_reader", vec["expect"]), got)
    assert not fails, fails


@pytest.mark.parametrize(("name", "vec"), SHARED_FEED, ids=[n for n, _ in SHARED_FEED])
def test_a_core_case_holds_for_the_profile_reader_too(name, vec):
    fails, got = _run(vec, PrekitProfile)
    fails += _compare(vec["expect"], got)
    assert not fails, fails


@pytest.mark.parametrize(("name", "vec"), PREKIT_FEED, ids=[n for n, _ in PREKIT_FEED])
def test_a_profile_case_holds_for_the_profile_reader(name, vec):
    fails, got = _run(vec, PrekitProfile)
    fails += _compare(vec["expect"], got)
    assert not fails, fails


CORE_EXPECT = [(n, v) for n, v in PREKIT_FEED if "expect_core_reader" in v or v.get("core")]


@pytest.mark.parametrize(("name", "vec"), CORE_EXPECT, ids=[n for n, _ in CORE_EXPECT])
def test_a_profile_case_leads_the_core_reader_by_the_forward_rule(name, vec):
    fails, got = _run(vec, CORE)
    fails += _compare(vec.get("expect_core_reader", vec["expect"]), got)
    assert not fails, fails


@pytest.mark.parametrize(("name", "vec"), PATHS, ids=[n for n, _ in PATHS])
def test_path_answers(name, vec):
    assert paths(vec["graph"], vec["query"]) == vec["expect"]


@pytest.mark.parametrize(("name", "vec"), RECORDS, ids=[n for n, _ in RECORDS])
def test_canonical_record_bytes(name, vec):
    raw = vec["bytes"]
    assert json.loads(raw) == vec["value"]
    assert canonical(vec["value"]).decode() == raw
    assert canonical(json.loads(raw)).decode() == raw
    for ref in vec.get("refused", []):
        assert ref["bytes"] != raw
        try:
            again = canonical(json.loads(ref["bytes"])).decode()
        except ValueError:
            continue
        assert again != ref["bytes"], ref["why"]
    for nf in vec.get("no_canonical_form", []):
        with pytest.raises(ValueError):
            canonical(json.loads(nf["json"]))


@pytest.mark.parametrize(
    "value",
    [float("nan"), float("inf"), 2**53 + 1, "\ud800", {1: "x"}, object()],
)
def test_values_without_a_canonical_form_are_refused(value):
    with pytest.raises(ValueError):
        canonical(value)


def test_the_shared_package_is_whole():
    assert shared.verify() == []


def test_a_drifted_copy_is_found(monkeypatch):
    real = shared.read_bytes

    def drifted(path: str) -> bytes:
        data = real(path)
        if path == "feed/README.md":
            return data + b"\n"
        if path == "core.json":
            doc = json.loads(data)
            doc["node_types"] = doc["node_types"][1:]
            return json.dumps(doc).encode()
        return data

    monkeypatch.setattr(shared, "read_bytes", drifted)
    problems = shared.verify()
    assert any(p.startswith("feed/README.md: sha256") for p in problems)
    assert any(p.startswith("core.json: document hash") for p in problems)


def test_the_document_hash_ignores_defaults_and_order():
    doc = shared.nodeset("core")
    reordered = dict(reversed(list(doc.items())))
    reordered["node_types"] = list(reversed(doc["node_types"]))
    reordered["node_types"][0] = {**reordered["node_types"][0], "acyclic": False}
    assert shared.document_hash(reordered) == shared.document_hash(doc)


def test_shared_nodesets_name_no_product_type():
    for key in ("core", "isa95"):
        doc = shared.nodeset(key)
        text = json.dumps(doc)
        for prefix in ("prekit.", "acquisition.", "calculation.", "infrastructure."):
            assert f'"{prefix}' not in text, (key, prefix)
    with pytest.raises(KeyError):
        shared.nodeset("acquisition")
