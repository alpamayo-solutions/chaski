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
