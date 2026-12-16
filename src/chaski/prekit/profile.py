"""The PREKIT profile of the stream (``shared/feed/profile-prekit.md``).

What PREKIT adds to the shared core, evaluated by a reader that knows it:

* ``prekit.restamped``: a higher version with the same content; replaced, no
  history, also when the entry carries an event (``takes_history``).
* ``prekit.swept``: removed without an event of the owner; the history end is
  unknown, at the latest ``applied_at``, never "now".
* ``prekit.handed_over``: no end, only the change of owner
  (``prekit.new_owner``).
* ``prekit.placed`` and the snapshot kind ``prekit.placement``: the place row
  of a node in the namespace view, applied without a version. The trash is
  derived over the place rows (rule 5 of the profile).
* ``403 rights_changed``: the data of a lost domain is found by the entry
  field ``domain``; place rows go with it (by their own ``domain``, or with
  the node they place).

Rule 8 of the profile: no seal verdict is drawn from ``revision``,
``authorized_revision`` or ``parts_hash``; only the instance's door says
whether a flow carrier acts.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from chaski.graph.feed import FeedState, Profile

PLACEMENT = "prekit.placement"
PLACED = "prekit.placed"
SWEPT = "prekit.swept"
HANDED_OVER = "prekit.handed_over"
RESTAMPED = "prekit.restamped"


class PrekitProfile(Profile):
    """The PREKIT extensions; its state lives in ``state.ext["prekit"]``
    (``placements``: node id -> place row, ``placement_domains``: node id ->
    the ``domain`` its place row came with, ``owner_changes``: key -> new
    owner)."""

    name = "prekit"
    ops = frozenset({RESTAMPED, SWEPT, HANDED_OVER, PLACED})

    def init(self, state: FeedState) -> None:
        state.ext[self.name] = {"placements": {}, "placement_domains": {}, "owner_changes": {}}

    def _ext(self, state: FeedState) -> dict[str, Any]:
        return state.ext[self.name]

    def placements(self, state: FeedState) -> dict[str, dict[str, Any]]:
        return self._ext(state)["placements"]

    def _place(self, state: FeedState, source: Mapping[str, Any]) -> None:
        node_id = source["id"]
        self.placements(state)[node_id] = dict(source[PLACEMENT])
        domains = self._ext(state)["placement_domains"]
        if "domain" in source:
            domains[node_id] = source["domain"]
        else:
            domains.pop(node_id, None)

    def snapshot_item(self, state: FeedState, item: Mapping[str, Any]) -> bool:
        if item.get("kind") == PLACEMENT and isinstance(item.get(PLACEMENT), Mapping):
            # always the current state, also for a node the snapshot skips
            self._place(state, item)
            return True
        return False

    def entry(self, state: FeedState, entry: Mapping[str, Any]) -> bool:
        kind, op = entry.get("kind"), entry.get("op")
        if kind == PLACEMENT:
            if isinstance(entry.get(PLACEMENT), Mapping):
                self._place(state, entry)
            return True
        if op == PLACED:
            if isinstance(entry.get(PLACEMENT), Mapping):
                self._place(state, entry)
            if isinstance(entry.get("event"), Mapping):
                state._event(entry["event"])
            return True
        return False

    def takes_history(self, op: str | None) -> bool:
        # rule 6 of the profile: a restamp makes no history, whatever it carries
        return op != RESTAMPED

    def entry_extra(self, entry: Mapping[str, Any]) -> dict[str, Any]:
        return {"domain": entry["domain"]} if "domain" in entry else {}

    def removed(self, state: FeedState, key: str, entry: Mapping[str, Any]) -> bool:
        op = entry.get("op")
        if op == SWEPT:
            state.ends[key] = {"unknown_before": entry.get("applied_at")}
            return True
        if op == HANDED_OVER:
            new_owner = entry.get("tombstone", {}).get("prekit.new_owner")
            if new_owner is not None:
                self._ext(state)["owner_changes"][key] = new_owner
            return True
        return op in self.ops

    def parent(self, state: FeedState, node_id: str) -> str | None:
        row = self.placements(state).get(node_id)
        if row and row.get("placed"):
            parent = row.get("parent")
            return parent if isinstance(parent, str) else None
        return None

    def path(self, state: FeedState, node_id: str) -> list[str] | None:
        """The names from the root of the namespace view down to the node
        (``unique_name`` of each place row), or ``None`` while the node or
        an ancestor is not placed or the chain does not close."""
        rows = self.placements(state)
        names: list[str] = []
        seen: set[str] = set()
        cur: str | None = node_id
        while cur is not None:
            row = rows.get(cur)
            if cur in seen or row is None or not row.get("placed") or not isinstance(row.get("unique_name"), str):
                return None
            seen.add(cur)
            names.append(row["unique_name"])
            parent = row.get("parent")
            cur = parent if isinstance(parent, str) and parent else None
        names.reverse()
        return names

    def rights_changed(self, state: FeedState, body: Mapping[str, Any]) -> bool:
        lost = set(body.get("domains") or [])
        if not lost:
            return False
        dropped_nodes: set[str] = set()
        for key in [k for k, h in state.held.items() if h.extra.get("domain") in lost]:
            del state.held[key]
            if key.startswith("node/"):
                dropped_nodes.add(key[5:])
        rows = self.placements(state)
        domains = self._ext(state)["placement_domains"]
        for node_id in [n for n in rows if n in dropped_nodes or domains.get(n) in lost]:
            del rows[node_id]
            domains.pop(node_id, None)
        return True

    def observe(self, state: FeedState) -> dict[str, Any]:
        rows = self.placements(state)
        return {
            "placements": {k: v.get("parent") if v.get("placed") else None for k, v in rows.items()},
            "access_parents": {k: v.get("access_parent") for k, v in rows.items()},
            "owner_changes": dict(self._ext(state)["owner_changes"]),
        }
