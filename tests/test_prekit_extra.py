"""chaski.prekit: the binding guard (vectors shared with connector-go), the
catalogue as data points, and the place-row paths of the profile."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from colca_data_contracts.payload import DataTag, DataTags

from chaski.graph import FeedState
from chaski.prekit import PrekitProfile, bind, datapoints

VECTORS = json.loads((Path(__file__).parent / "vectors" / "prekit-bind" / "binding-guard.json").read_text("utf-8"))
CASES = VECTORS["cases"]


def _evaluate(case):
    d = VECTORS["defaults"]
    s = d["self"]
    return bind.evaluate(
        bind.Self(s["instance"], s["connector"], s["catalogue"]),
        data_points=case.get("data_points", d["data_points"]),
        signal_types=case.get("signal_types", d["signal_types"]),
        metric_root=case.get("metric_root", d["metric_root"]),
        edges=case["edges"],
        nodes=case["nodes"],
    )


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_binding_guard_vectors(case):
    got = _evaluate(case)
    bound = []
    for b in got.bound:
        row = {"edge": b.edge, "signal": b.signal, "data_point": b.data_point, "metric_topic": b.metric_topic}
        if b.precision is not None:
            row["precision"] = b.precision
        bound.append(row)
    want = case["expect"]
    assert [{k: r[k] for k in ("edge", "signal", "data_point", "metric_topic")} for r in want["bound"]] == [
        {k: r[k] for k in ("edge", "signal", "data_point", "metric_topic")} for r in bound
    ]
    for w, g in zip(want["bound"], bound, strict=True):
        assert w.get("precision") == g.get("precision"), w
    assert got.refused == want["refused"]


def test_every_outcome_code_has_a_case():
    seen = {code for c in CASES for code in c["expect"]["refused"].values()}
    if any(c["expect"]["bound"] for c in CASES):
        seen.add(bind.BOUND)
    assert seen == set(VECTORS["outcomes"])


def test_publish_guard_checks():
    pg = VECTORS["publish_guard"]
    guard = bind.Guard(bind.Binding(b["edge"], b["signal"], b["data_point"], b["metric_topic"]) for b in pg["bound"])
    for c in pg["checks"]:
        decision, topic = guard.check(c["signal"], c["fresh"])
        assert decision == c["expect"], c
        assert topic == c.get("send_topic", ""), c
    assert bind.Guard().check("SIG1", True) == (bind.DROP, "")


@pytest.mark.parametrize(
    ("revision", "authorized", "sealed"),
    [
        (3, 3, True),
        (3.0, 3, True),
        (3, 2, False),
        (True, 1, False),
        (-1, -1, False),
        (2.5, 2.5, False),
        ("3", 3, False),
    ],
)
def test_the_seal_needs_two_equal_non_negative_integers(revision, authorized, sealed):
    assert bind._sealed({"revision": revision, "authorized_revision": authorized}) is sealed


# -- catalogue as data points ---------------------------------------------------------


def _tag(i: str, **kw) -> DataTag:
    base = {
        "id": i,
        "name": f"n-{i}",
        "source": f"ns=1;s={i}",
        "is_writable": False,
        "is_readable": True,
        "data_type": "float",
        "is_stale": False,
        "meta": {"unit": "C"},
    }
    base.update(kw)
    return DataTag(**base)


def test_a_tag_becomes_the_data_point_the_migration_writes_and_back():
    t = _tag("01B")
    p = datapoints.point_of(t)
    assert p == {
        "id": "01B",
        "type": "acquisition.data_point",
        "unique_name": "n-01B",
        "display_name": "n-01B",
        "properties": {
            "address": "ns=1;s=01B",
            "is_readable": True,
            "is_writable": False,
            "data_type": "float",
            "hints": {"unit": "C"},
        },
        "is_stale": False,
    }
    back = datapoints.tag_of(p)
    assert DataTag(**back) == t


def test_the_catalogue_record_loses_its_tag_list_and_points_come_in_id_order():
    cat = DataTags(data_tags=[_tag("02"), _tag("01")], connector="opcua")
    assert [p["id"] for p in datapoints.points(cat)] == ["01", "02"]
    assert datapoints.record(cat) == {"connector": "opcua"}


def test_only_points_the_node_does_not_hold_as_they_are_are_due():
    pts = datapoints.points(DataTags(data_tags=[_tag("01"), _tag("02")], connector="c"))
    held = {"01": datapoints.digest(pts[0]), "02": "old"}
    assert [p["id"] for p in datapoints.due(pts, held)] == ["02"]


def test_the_fields_that_unseal_a_binding():
    old = datapoints.point_of(_tag("01"))
    assert datapoints.unsealing(old, datapoints.point_of(_tag("01", meta={"unit": "K"}))) == []
    assert datapoints.unsealing(old, datapoints.point_of(_tag("01", source="x", is_writable=True))) == [
        "address",
        "is_writable",
    ]


def test_the_data_point_topic():
    assert (
        datapoints.topic("prekit/v1/", "N1", ["plant", "opcua"], "01B")
        == "prekit/v1/_DataPoint/N1/plant/opcua/_points/01B"
    )


# -- place-row paths -----------------------------------------------------------------


def _placement(node: str, parent: str | None, name: str, placed: bool = True) -> dict:
    row = {"view": "namespace", "placed": placed, "unique_name": name, "kind": "node"}
    if parent is not None:
        row["parent"] = parent
    return {"kind": "prekit.placement", "id": node, "prekit.placement": row}


def test_a_path_from_the_place_rows():
    profile = PrekitProfile()
    state = FeedState(profile)
    state.snapshot_page(
        {
            "snapshot": "s",
            "done": True,
            "feed_cursor": "gf2.0",
            "records": [_placement("R", None, "plant"), _placement("L", "R", "line1"), _placement("M", "L", "m1")],
        }
    )
    assert profile.path(state, "M") == ["plant", "line1", "m1"]
    state.feed_page({"entries": [dict(_placement("L", "R", "line1", placed=False), op="prekit.placed", kind="node")]})
    assert profile.path(state, "M") is None
    assert profile.path(state, "unknown") is None


# -- review fixes (S2, S3, k10) -------------------------------------------------------


def _node_entry(node: str, seq: int, op: str = "created", **extra) -> dict:
    v = {"hn": 0, "gen": 1, "seq": seq}
    record = {"id": node, "type": "core.work_unit", "version": v, "properties": {}}
    return {"kind": "node", "op": op, "id": node, "version": v, "record": record, **extra}


def test_a_restamp_makes_no_history_even_when_it_carries_an_event():
    state = FeedState(PrekitProfile())
    state.feed_page({"entries": [_node_entry("A", 1, event={"ev": "E1"})]})
    state.feed_page({"entries": [_node_entry("A", 2, "prekit.restamped", event={"ev": "E2", "restamped_from": 1})]})
    assert state.events == ["E1"]
    assert state.held["node/A"].version == (0, 1, 2)


def test_a_core_reader_takes_the_event_of_an_unknown_op():
    state = FeedState()
    state.feed_page({"entries": [_node_entry("A", 2, "prekit.restamped", event={"ev": "E2"})]})
    assert state.events == ["E2"]


def test_rights_changed_drops_the_place_rows_of_the_lost_domain():
    profile = PrekitProfile()
    state = FeedState(profile)
    state.feed_page(
        {
            "entries": [
                _node_entry("A", 1, domain="d1"),
                _node_entry("B", 2, domain="d2"),
                dict(_placement("A", None, "a"), domain="d1"),
                dict(_placement("B", None, "b"), domain="d2"),
                _placement("C", "A", "c"),  # no domain of its own, but under a lost node
                dict(_placement("D", None, "d"), domain="d1"),  # a node the reader does not hold
            ]
        }
    )
    assert profile.path(state, "A") == ["a"]
    state.error(403, {"code": "rights_changed", "domains": ["d1"]})
    assert profile.path(state, "A") is None
    assert profile.path(state, "C") is None
    assert profile.path(state, "B") == ["b"]
    assert set(profile.placements(state)) == {"B", "C"}
    assert set(state.held) == {"node/B"}


def test_a_tag_without_name_or_source_gives_empty_strings_as_the_go_twin():
    p = datapoints.point_of({"id": "01A"})
    assert p["unique_name"] == "" and p["display_name"] == "" and p["properties"]["address"] == ""
