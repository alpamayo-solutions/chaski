"""chaski.graph.client and chaski.graph.follow: the door's graph routes and
following snapshot and stream into a reader."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from chaski.graph import CORE, FeedState, FeedStopped, Follower, GraphContractMismatch, GraphDoor, GraphError
from chaski.prekit import PrekitProfile

V = {"hn": 0, "gen": 1, "seq": 1}


def _node(i: str, seq: int = 1, **extra: Any) -> dict[str, Any]:
    return {
        "id": i,
        "type": "core.element",
        "owned_by": "I1",
        "version": {"hn": 0, "gen": 1, "seq": seq},
        "created_at": "2026-12-16T00:00:00.000Z",
        "updated_at": "2026-12-16T00:00:00.000Z",
        **extra,
    }


def _snap_item(i: str, seq: int = 1) -> dict[str, Any]:
    n = _node(i, seq)
    return {"kind": "node", "id": i, "type": n["type"], "version": n["version"], "record": n}


def _entry(pos: int, i: str, seq: int, op: str = "updated") -> dict[str, Any]:
    n = _node(i, seq)
    return {
        "pos": pos,
        "tx": pos,
        "kind": "node",
        "op": op,
        "id": i,
        "type": n["type"],
        "version": n["version"],
        "record": n,
    }


# -- the door client ----------------------------------------------------------


def _door(handler) -> tuple[GraphDoor, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def wrapped(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    client = httpx.Client(base_url="http://colca", transport=httpx.MockTransport(wrapped))
    return GraphDoor(client), seen


def test_probe_says_none_on_a_broker_without_graph_routes():
    door, _ = _door(lambda r: httpx.Response(404, text="404 page not found"))
    assert door.probe() is None


def test_probe_returns_the_register_of_contract_3():
    body = {"graph_contract": 3, "nodesets": [], "node_types": [], "edge_types": [], "hierarchies": []}
    door, seen = _door(lambda r: httpx.Response(200, json=body, headers={"Prekit-Graph-Contract": "3"}))
    assert door.probe() == body
    assert seen[0].url.path == "/graph/schema"


def test_probe_refuses_another_contract():
    door, _ = _door(lambda r: httpx.Response(200, json={"graph_contract": 2}))
    with pytest.raises(GraphContractMismatch):
        door.probe()


def test_an_error_keeps_the_contracts_body():
    body = {"code": "cursor_expired", "detail": "x", "resync": True}
    door, _ = _door(lambda r: httpx.Response(410, json=body))
    with pytest.raises(GraphError) as err:
        door.feed(cursor="gf2.a")
    assert err.value.status == 410 and err.value.code == "cursor_expired" and err.value.body == body


def test_a_404_with_a_code_is_an_error_not_a_missing_door():
    door, _ = _door(lambda r: httpx.Response(404, json={"code": "unknown_parameter", "detail": "x"}))
    with pytest.raises(GraphError):
        door.probe()


def test_feed_starts_at_the_head_without_cursor_and_caps_the_wait():
    door, seen = _door(lambda r: httpx.Response(200, json={"entries": [], "next_cursor": "gf2.b"}))
    door.feed(wait=90)
    q = dict(seen[0].url.params)
    assert q == {"from": "head", "wait": "30", "domains": "*"}
    door.feed(cursor="gf2.b", wait=5, kinds=["node", "edge"])
    q = dict(seen[1].url.params)
    assert q == {"cursor": "gf2.b", "wait": "5", "domains": "*", "kinds": "edge,node"}
    assert seen[1].extensions["timeout"]["read"] >= 15


def test_snapshot_passes_the_same_arguments_on_every_page():
    door, seen = _door(lambda r: httpx.Response(200, json={"records": [], "snapshot": "s", "done": True}))
    door.snapshot(replace=True, domains=["b", "a"])
    door.snapshot(from_="gf2.x", domains=["b", "a"], cursor="gs2.c")
    assert dict(seen[0].url.params) == {"domains": "a,b", "replace": "true"}
    assert dict(seen[1].url.params) == {"domains": "a,b", "from": "gf2.x", "cursor": "gs2.c"}


def test_edges_follow_the_cursor_and_name_the_edge_type_parameter():
    pages = iter(
        [
            {"nodes": [], "edges": [{"id": "E1"}], "next_cursor": "gc1.a"},
            {"nodes": [], "edges": [{"id": "E2"}]},
        ]
    )
    door, seen = _door(lambda r: httpx.Response(200, json=next(pages)))
    assert [e["id"] for e in door.edges(from_="N1", types=["core.contains"])] == ["E1", "E2"]
    assert dict(seen[0].url.params) == {"from": "N1", "edge": "core.contains"}
    assert dict(seen[1].url.params)["cursor"] == "gc1.a"


def test_events_only_on_the_two_streams():
    door, seen = _door(lambda r: httpx.Response(200, json={"entries": []}))
    door.events("structure", from_="ge1.a")
    assert dict(seen[0].url.params) == {"stream": "structure", "from": "ge1.a"}
    with pytest.raises(ValueError):
        door.events("metrics")


def test_nodes_batch_posts_the_ids():
    door, seen = _door(lambda r: httpx.Response(200, json={"nodes": [], "edges": [], "missing": ["X"]}))
    assert door.nodes_batch(["X"])["missing"] == ["X"]
    assert seen[0].method == "POST" and json.loads(seen[0].content) == {"ids": ["X"]}


# -- following ------------------------------------------------------------------


class ScriptedDoor:
    """Answers snapshot and stream calls from a script; an Exception in the
    script is raised."""

    def __init__(self, snapshots: list[Any], feeds: list[Any]) -> None:
        self.snapshots, self.feeds = list(snapshots), list(feeds)
        self.snapshot_calls: list[dict[str, Any]] = []
        self.feed_calls: list[dict[str, Any]] = []

    def snapshot(self, **kw: Any) -> dict[str, Any]:
        self.snapshot_calls.append(kw)
        return self._next(self.snapshots)

    def feed(self, **kw: Any) -> dict[str, Any]:
        self.feed_calls.append(kw)
        return self._next(self.feeds)

    @staticmethod
    def _next(script: list[Any]) -> dict[str, Any]:
        item = script.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


def _gone(code: str, **extra: Any) -> GraphError:
    return GraphError(410, {"code": code, "detail": "x", "resync": True, **extra})


def test_snapshot_then_stream_without_gap():
    door = ScriptedDoor(
        [
            {"records": [_snap_item("A")], "snapshot": "s1", "next_cursor": "gs2.1"},
            {"records": [_snap_item("B")], "snapshot": "s1", "done": True, "feed_cursor": "gf2.0"},
        ],
        [{"entries": [_entry(1, "A", 2)], "next_cursor": "gf2.1", "initial_sync": False}],
    )
    state = FeedState()
    f = Follower(door, state)
    f.step()
    assert door.snapshot_calls[1]["cursor"] == "gs2.1"
    assert state.feed_cursor == "gf2.0" and not f.caught_up
    f.step()
    assert door.feed_calls[0]["cursor"] == "gf2.0"
    assert state.held["node/A"].version == (0, 1, 2)
    assert set(state.held) == {"node/A", "node/B"}
    assert f.caught_up


@pytest.mark.parametrize(
    ("error", "expect"),
    [
        (_gone("store_changed"), {"replace": True, "from_": None}),
        (_gone("cursor_mismatch"), {"replace": True, "from_": None}),
        (_gone("cursor_expired"), {"replace": False, "from_": None}),
        (_gone("scope_widened", domains=["d2"]), {"replace": False, "from_": "gf2.0", "domains": ["d2"]}),
    ],
)
def test_a_410_is_followed_by_the_snapshot_rule_7_names(error, expect):
    done = {"records": [], "snapshot": "s", "done": True, "feed_cursor": "gf2.0"}
    door = ScriptedDoor([done, dict(done, snapshot="s2", feed_cursor="gf2.9")], [error])
    state = FeedState()
    f = Follower(door, state)
    f.step()  # snapshot
    f.step()  # stream -> 410
    f.step()  # the snapshot rule 7 asks for
    call = door.snapshot_calls[1]
    assert {k: call[k] for k in expect} == expect
    assert state.feed_cursor == "gf2.9"


def test_rights_changed_signs_in_again_and_a_core_reader_replaces_everything():
    done = {"records": [_snap_item("A")], "snapshot": "s", "done": True, "feed_cursor": "gf2.0"}
    signed: list[int] = []
    door = ScriptedDoor(
        [done, dict(done, snapshot="s2", replace=True)],
        [GraphError(403, {"code": "rights_changed", "detail": "x", "domains": ["d1"]})],
    )
    f = Follower(door, FeedState(CORE), reauthenticate=lambda: signed.append(1))
    f.step()
    f.step()
    assert signed == [1]
    f.step()
    assert door.snapshot_calls[1]["replace"] is True


def test_rights_changed_with_the_profile_drops_only_the_lost_domain():
    item = dict(_snap_item("A"), domain="d1")
    keep = dict(_snap_item("B"), domain="d2")
    door = ScriptedDoor(
        [{"records": [item, keep], "snapshot": "s", "done": True, "feed_cursor": "gf2.0"}],
        [GraphError(403, {"code": "rights_changed", "detail": "x", "domains": ["d1"]})],
    )
    state = FeedState(PrekitProfile())
    f = Follower(door, state)
    f.step()
    f.step()
    assert set(state.held) == {"node/B"}
    assert len(door.snapshot_calls) == 1  # no new snapshot needed


def test_feed_requires_instance_read_stops_for_good():
    door = ScriptedDoor([], [GraphError(403, {"code": "feed_requires_instance_read", "detail": "x"})])
    f = Follower(door, FeedState(holds_state=False))
    with pytest.raises(FeedStopped):
        f.step()


def test_a_pass_through_reader_starts_at_the_head_and_restarts_on_its_own_fault():
    door = ScriptedDoor(
        [],
        [
            {"entries": [], "next_cursor": "gf2.1"},
            GraphError(400, {"code": "cursor_mismatch", "detail": "x"}),
            {"entries": [], "next_cursor": "gf2.7"},
        ],
    )
    state = FeedState(holds_state=False)
    f = Follower(door, state)
    f.step()
    assert door.feed_calls[0]["cursor"] is None and not door.snapshot_calls
    f.step()
    assert state.feed_cursor is None
    f.step()
    assert door.feed_calls[2]["cursor"] is None and state.feed_cursor == "gf2.7"


def test_a_holding_reader_takes_the_replacing_snapshot_on_its_own_fault():
    done = {"records": [], "snapshot": "s", "done": True, "feed_cursor": "gf2.0"}
    door = ScriptedDoor([done, done], [GraphError(400, {"code": "cursor_mismatch", "detail": "x"})])
    state = FeedState()
    f = Follower(door, state)
    f.step()
    f.step()
    f.step()
    assert door.snapshot_calls[1]["replace"] is True
    assert state.findings == ["consumer_cursor_foreign"]


def test_a_server_error_and_an_unreachable_door_back_off_and_retry():
    slept: list[float] = []
    door = ScriptedDoor(
        [],
        [
            GraphError(503, {"code": "broker_unavailable", "detail": "x"}),
            httpx.ConnectError("refused"),
            {"entries": [], "next_cursor": "gf2.2"},
        ],
    )
    state = FeedState(holds_state=False)
    f = Follower(door, state, sleep=slept.append)
    f.step()
    f.step()
    f.step()
    assert len(slept) == 2 and all(s > 0 for s in slept)
    assert state.feed_cursor == "gf2.2"


def test_a_snapshot_page_without_progress_is_an_error():
    door = ScriptedDoor([{"records": [], "snapshot": "s", "next_cursor": None}], [])
    with pytest.raises(RuntimeError):
        Follower(door, FeedState()).step()


def test_on_page_sees_every_applied_page():
    seen: list[int] = []
    door = ScriptedDoor(
        [{"records": [_snap_item("A")], "snapshot": "s", "done": True, "feed_cursor": "gf2.0"}],
        [{"entries": [_entry(1, "B", 1, "created")], "next_cursor": "gf2.1"}],
    )
    f = Follower(door, FeedState(), on_page=lambda s: seen.append(len(s.held)))
    f.step()
    f.step()
    assert seen == [1, 2]


# -- review fixes (S1, k2, k3, k4, k5, k6) ---------------------------------------


def test_the_follower_clears_the_events_after_on_page():
    ev = dict(_entry(1, "B", 1, "created"), event={"ev": "E1", "actor": {"kind": "user"}})
    door = ScriptedDoor([], [{"entries": [ev], "next_cursor": "gf2.1"}, {"entries": [ev], "next_cursor": "gf2.2"}])
    seen: list[list[str]] = []
    state = FeedState(holds_state=False)
    f = Follower(door, state, on_page=lambda s: seen.append(list(s.events)))
    f.step()
    f.step()
    assert seen == [["E1"], []]  # the double stays known after the list was cleared
    assert state.taken == []


def test_on_event_gets_each_event_and_nothing_is_kept():
    got: list[str] = []
    state = FeedState(on_event=lambda ev: got.append(ev["ev"]))
    state.feed_page({"entries": [dict(_entry(1, "B", 1, "created"), event={"ev": "E1"})]})
    assert got == ["E1"] and state.taken == []


def test_take_events_returns_and_clears():
    state = FeedState()
    state.feed_page({"entries": [dict(_entry(1, "B", 1, "created"), event={"ev": "E1"})]})
    assert [e["ev"] for e in state.take_events()] == ["E1"]
    assert state.take_events() == []


def test_a_snapshot_cut_off_by_a_lost_connection_is_taken_again():
    door = ScriptedDoor(
        [
            {"records": [_snap_item("A")], "snapshot": "s1", "next_cursor": "gs2.1"},
            httpx.ConnectError("refused"),
            {"records": [_snap_item("A")], "snapshot": "s2", "done": True, "feed_cursor": "gf2.0"},
        ],
        [],
    )
    state = FeedState()
    f = Follower(door, state, sleep=lambda _s: None)
    f._pending = {"replace": True}
    state.feed_cursor = "gf2.old"
    f.step()  # cut off
    assert f._pending == {"replace": True}
    f.step()
    assert door.snapshot_calls[2]["replace"] is True and f._pending is None
    assert state.feed_cursor == "gf2.0"


def test_a_partial_snapshot_ends_its_bookkeeping_on_the_first_stream_page():
    state = FeedState()
    state.snapshot_page({"records": [_snap_item("A")], "snapshot": "s", "done": True, "feed_cursor": "gf2.0"})
    state.feed_page({"entries": [], "next_cursor": "gf2.0", "initial_sync": False})
    state.snapshot_page(
        {"records": [_snap_item("B")], "snapshot": "p", "done": True, "feed_cursor": "gf2.1"}, {"from": "gf2.0"}
    )
    state.feed_page({"entries": [_entry(2, "C", 1, "created")], "next_cursor": "gf2.2", "initial_sync": False})
    assert state._snap is None
    assert set(state.held) == {"node/A", "node/B", "node/C"}


def test_a_replacing_snapshot_forgets_the_removals():
    state = FeedState()
    tomb = {"kind": "node", "op": "ended", "id": "A", "version": {"hn": 0, "gen": 1, "seq": 5}, "tombstone": {}}
    state.feed_page({"entries": [tomb]})
    assert "node/A" in state.gone
    state.snapshot_page({"records": [], "snapshot": "r", "replace": True, "done": True, "feed_cursor": "gf3.0"})
    assert state.gone == {}


def test_a_401_signs_in_again_and_retries():
    signed: list[int] = []
    slept: list[float] = []
    door = ScriptedDoor([], [GraphError(401, {"code": "unauthorized", "detail": "x"}), {"entries": []}])
    f = Follower(door, FeedState(holds_state=False), reauthenticate=lambda: signed.append(1), sleep=slept.append)
    f.step()
    assert signed == [1] and len(slept) == 1


def test_a_2xx_without_json_is_a_graph_error():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="<html>proxy</html>")

    door = GraphDoor(httpx.Client(transport=httpx.MockTransport(handler), base_url="http://door"))
    with pytest.raises(GraphError) as exc:
        door.schema()
    assert exc.value.status == 502
