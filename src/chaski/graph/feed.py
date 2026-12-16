"""A reader of the snapshot and change stream of the shared core (``feed/1``).

The rules are the shared core's (``chaski/graph/shared/feed/README.md``,
design 20 §3.15): a snapshot and a stream as a pair (§1), the entry (§2),
the forward rule (§5) and the reader rules 1 to 7 (§6). The core names no
product; a product's own extensions reach this reader as unknown values and
the forward rule leads it right. A :class:`Profile` may evaluate the
extensions of one product (for PREKIT: ``chaski.prekit.PrekitProfile``, an
optional extra); without one the reader is a core reader.

:class:`FeedState` is pure: it applies pages and error answers handed to it
and says, as ``actions``, what the caller must do next (rule 7). Fetching
pages is :mod:`chaski.graph.client`'s job.
"""

from __future__ import annotations

import copy
from collections import OrderedDict
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any

#: The kinds and ops the shared core defines (§2). Anything else is unknown
#: to a core reader and goes by the forward rule (§5).
CORE_KINDS = frozenset({"node", "edge", "part", "value", "nodeset", "event"})
CORE_OPS = frozenset({"created", "updated", "ended", "purged", "appended"})
STATE_KINDS = frozenset({"node", "edge", "part", "value", "nodeset"})

#: How many event ids a reader remembers to know a double (rule 6). Delivery
#: is at least once within a page window, not across months; the oldest ids
#: are forgotten first.
DEFAULT_EVENT_MEMORY = 100_000


def version_key(v: Mapping[str, Any]) -> tuple[int, int, int]:
    """Rule 1: versions compare lexicographically over ``(hn, gen, seq)``."""
    return (int(v["hn"]), int(v["gen"]), int(v["seq"]))


def record_key(kind: str, ident: str, nodeset: str | None = None) -> str:
    """The key a record is held under: ``kind/id``; a part is named by its
    node and its NodeSet (§2)."""
    return f"{kind}/{ident}/{nodeset}" if kind == "part" else f"{kind}/{ident}"


@dataclass
class Held:
    """One record the reader holds."""

    version: tuple[int, int, int]
    record: dict[str, Any]
    #: The snapshot that last named it, None once the stream changed it.
    tag: str | None = None
    #: Fields of the entry outside the record a profile keeps (e.g. a domain).
    extra: dict[str, Any] = field(default_factory=dict)


class Profile:
    """The extensions of one product a reader evaluates. The base class is
    the core reader: it knows no extension and every hook does nothing.

    A profile keeps its own state in ``state.ext[self.name]``.
    """

    name = "core"
    #: Prefixed ops this profile evaluates; every other prefixed op is unknown.
    ops: frozenset[str] = frozenset()

    def init(self, state: FeedState) -> None:
        """Set up the profile's own part of ``state``."""

    def snapshot_item(self, state: FeedState, item: Mapping[str, Any]) -> bool:
        """A snapshot item of a kind outside the core; True when taken."""
        return False

    def entry(self, state: FeedState, entry: Mapping[str, Any]) -> bool:
        """A stream entry before the core rules; True when the profile took
        it completely (the core then skips it)."""
        return False

    def takes_history(self, op: str | None) -> bool:
        """Whether an event an entry of ``op`` carries becomes history. A
        profile denies it for an op of its own that makes no history (PREKIT:
        ``prekit.restamped``); the core takes a carried event."""
        return True

    def entry_extra(self, entry: Mapping[str, Any]) -> dict[str, Any]:
        """Fields of an entry or snapshot item to keep next to the record."""
        return {}

    def removed(self, state: FeedState, key: str, entry: Mapping[str, Any]) -> bool:
        """A tombstone with a profile op was applied; record what it means
        (an end, an owner change). True when the op is the profile's."""
        return False

    def parent(self, state: FeedState, node_id: str) -> str | None:
        """The parent of a node for the trash over ancestors (rule 5). The
        core carries no parent: a core reader sees only a node's own mark."""
        return None

    def rights_changed(self, state: FeedState, body: Mapping[str, Any]) -> bool:
        """``403 rights_changed``: remove the data of a lost domain. True
        when the profile could tell which data that is."""
        return False

    def observe(self, state: FeedState) -> dict[str, Any]:
        """The profile's part of :meth:`FeedState.observe`."""
        return {}


CORE = Profile()


class FeedState:
    """The state a reader holds from a snapshot and the stream after it.

    ``holds_state`` says whether the reader keeps state from the stream (a
    mirror) or only passes events on; it changes what follows a ``400
    cursor_mismatch`` (rule 7).

    Events taken collect in :attr:`taken` until :meth:`take_events` collects
    them; a long-running reader must collect them (the
    :class:`~chaski.graph.follow.Follower` does after every page). With
    ``on_event`` every event goes to that callback and is not kept.

    Not thread-safe: read the state only from the thread that applies pages
    (for a follower: inside ``on_page``).
    """

    def __init__(
        self,
        profile: Profile = CORE,
        *,
        holds_state: bool = True,
        event_memory: int = DEFAULT_EVENT_MEMORY,
        on_event: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        self.profile = profile
        self.holds_state = holds_state
        self.held: dict[str, Held] = {}
        #: Rule 1 across removals: the version a record was removed with.
        self.gone: dict[str, tuple[int, int, int]] = {}
        self._events: OrderedDict[str, None] = OrderedDict()
        self._event_memory = int(event_memory)
        #: The events taken since the last :meth:`take_events`, once each, in
        #: order of arrival (empty with ``on_event``).
        self.taken: list[dict[str, Any]] = []
        self.on_event = on_event
        #: key -> {"at": t} (history end) or a profile's own form.
        self.ends: dict[str, dict[str, Any]] = {}
        #: What the caller must do next (rule 7), oldest first.
        self.actions: list[dict[str, Any]] = []
        #: The reader's own findings (rule 7: a foreign cursor).
        self.findings: list[str] = []
        #: The stream cursor to read on from.
        self.feed_cursor: str | None = None
        self.ext: dict[str, Any] = {}
        self._snap: dict[str, Any] | None = None
        profile.init(self)

    # -- snapshot (§1) -----------------------------------------------------

    def snapshot_page(self, page: Mapping[str, Any], request: Mapping[str, Any] | None = None) -> None:
        """Apply one snapshot page. ``request`` is the snapshot's request
        (a partial snapshot carries ``from``)."""
        request = request or {}
        if self._snap is None or self._snap["id"] != page["snapshot"]:
            self._snap = {
                "id": page["snapshot"],
                "partial": "from" in request,
                "seen": set(),
                "sweep_due": False,
                "done": False,
            }
            if page.get("replace"):
                # Versions before a replacing snapshot do not compare with
                # the new ones; the removals remembered for rule 1 go too.
                self.gone.clear()
        replace = bool(page.get("replace"))
        for item in page.get("records", []):
            kind = item.get("kind")
            if kind not in STATE_KINDS:
                self.profile.snapshot_item(self, item)
                continue  # forward rule: an unknown kind is skipped
            key = record_key(kind, item["id"], item.get("nodeset"))
            ver = version_key(item["version"])
            if not replace and not self._newer(key, ver):
                held = self.held.get(key)
                if held is not None:
                    held.tag = self._snap["id"]
                continue
            self.held[key] = Held(ver, item["record"], self._snap["id"], self.profile.entry_extra(item))
            self.gone.pop(key, None)
        if page.get("done"):
            self.feed_cursor = page.get("feed_cursor")
            self._snap["sweep_due"] = not self._snap["partial"]
            self._snap["done"] = True

    def _newer(self, key: str, ver: tuple[int, int, int]) -> bool:
        held = self.held.get(key)
        if held is not None and held.version >= ver:
            return False
        return not (key in self.gone and self.gone[key] >= ver)

    # -- stream (§2, §6) ---------------------------------------------------

    def feed_page(self, page: Mapping[str, Any]) -> None:
        """Apply one stream page."""
        for entry in page.get("entries", []):
            self._entry(entry)
        if page.get("next_cursor"):
            self.feed_cursor = page["next_cursor"]
        snap = self._snap
        if snap is not None and snap["done"] and not page.get("initial_sync"):
            if snap["sweep_due"]:
                # After an ordinary or a replacing snapshot over old state:
                # remove every record the snapshot did not name and the
                # stream did not bring (§6, last paragraph).
                sid, seen = snap["id"], snap["seen"]
                for key in [k for k, h in self.held.items() if h.tag != sid and k not in seen]:
                    del self.held[key]
            # a partial snapshot sweeps nothing; its bookkeeping ends here too
            self._snap = None

    def _entry(self, e: Mapping[str, Any]) -> None:
        kind, op = e.get("kind"), e.get("op")
        if self.profile.entry(self, e):
            return
        if kind not in CORE_KINDS:
            return  # forward rule: skip an unknown kind
        if kind == "event":
            if op == "appended" and "event" in e:
                self._event(e["event"])
            return
        key = record_key(kind, e.get("id", ""), e.get("nodeset"))
        known = op in CORE_OPS or op in self.profile.ops
        if self._snap is not None and ("record" in e or "tombstone" in e):
            self._snap["seen"].add(key)
        if "record" in e:
            ver = version_key(e["version"])
            if not self._newer(key, ver):
                return  # rule 1
            self.held[key] = Held(ver, e["record"], None, self.profile.entry_extra(e))
            self.gone.pop(key, None)
            if "event" in e and self.profile.takes_history(op):
                self._event(e["event"])  # an unknown op: history only from a carried event
            return
        if "tombstone" in e:
            ver = version_key(e["version"])
            if not self._newer(key, ver):
                return  # rule 1, also against a removal
            self.held.pop(key, None)  # rule 2: removing an unknown id is no error
            self.gone[key] = ver
            if op in CORE_OPS and op in ("ended", "purged"):
                at = e["tombstone"].get("at")
                if at is not None:
                    self.ends[key] = {"at": at}
            elif known:
                self.profile.removed(self, key, e)
            # an unknown op with a tombstone: removed as for ended, no end
            if known and "event" in e and self.profile.takes_history(op):
                self._event(e["event"])
            return
        # neither record nor tombstone: skip (forward rule)

    def _event(self, ev: Mapping[str, Any]) -> None:
        ev_id = ev.get("ev")
        if ev_id is None or ev_id in self._events:
            return  # rule 6: a double is known by ev
        self._events[ev_id] = None
        if len(self._events) > self._event_memory:
            self._events.popitem(last=False)
        if self.on_event is not None:
            self.on_event(dict(ev))
        else:
            self.taken.append(dict(ev))

    # -- errors (rule 7) ---------------------------------------------------

    def error(self, status: int, body: Mapping[str, Any], route: str = "feed") -> None:
        """Take an error answer of the stream, the snapshot (``route``
        ``feed``) or the history route (``events``) and record what follows
        in :attr:`actions`."""
        code = body.get("code")
        if route == "events":
            if status == 410 or (status == 400 and code == "cursor_mismatch"):
                self.actions.append({"do": "events_restart"})
            else:
                self.actions.append({"do": "retry"})
            return
        if status == 410 and code in ("store_changed", "cursor_mismatch"):
            self.actions.append({"do": "snapshot", "replace": True})
        elif status == 410 and code == "cursor_expired":
            self.actions.append({"do": "snapshot"})
        elif status == 410 and code == "scope_widened":
            self.actions.append({"do": "snapshot", "from": self.feed_cursor, "domains": list(body.get("domains", []))})
        elif status == 403 and code == "rights_changed":
            self.actions.append({"do": "reauthenticate"})
            if not self.profile.rights_changed(self, body):
                # The core carries no domain on an entry: a core reader cannot
                # tell which of its records were lost, so it replaces them all.
                self.actions.append({"do": "snapshot", "replace": True})
        elif status == 400 and code == "cursor_mismatch":
            if self.holds_state:
                self.actions.append({"do": "snapshot", "replace": True})
                self.findings.append("consumer_cursor_foreign")
            else:
                self.actions.append({"do": "restart_without_cursor"})
        elif status == 401:
            # an expired token: sign in again, then read on where we were
            self.actions.append({"do": "reauthenticate"})
            self.actions.append({"do": "retry"})
        elif status == 403 and code == "feed_requires_instance_read":
            self.actions.append({"do": "stop"})
        else:
            self.actions.append({"do": "retry"})

    # -- reading what is held ----------------------------------------------

    @property
    def events(self) -> list[str]:
        """The ids of the events taken since the last :meth:`take_events`,
        in order."""
        return [ev["ev"] for ev in self.taken]

    def get(self, kind: str, ident: str, nodeset: str | None = None) -> dict[str, Any] | None:
        held = self.held.get(record_key(kind, ident, nodeset))
        return held.record if held is not None else None

    def records(self, kind: str) -> Iterator[dict[str, Any]]:
        prefix = kind + "/"
        for key, held in self.held.items():
            if key.startswith(prefix):
                yield held.record

    def is_deleted(self, node_id: str) -> bool:
        """Rule 5: a node is deleted when it or an ancestor carries
        ``deleted``. Ancestors come from the profile; the core reader sees
        only the node's own mark."""
        seen: set[str] = set()
        cur: str | None = node_id
        while cur and cur not in seen:
            seen.add(cur)
            held = self.held.get(f"node/{cur}")
            if held is not None and held.record.get("deleted"):
                return True
            cur = self.profile.parent(self, cur)
        return False

    def deleted_nodes(self) -> list[str]:
        return sorted(k[5:] for k in self.held if k.startswith("node/") and self.is_deleted(k[5:]))

    def effective_edges(self) -> list[str]:
        """Edges whose two ends are held and not deleted (rules 3 and 5)."""
        out = []
        for key, held in self.held.items():
            if not key.startswith("edge/"):
                continue
            ends = (held.record.get("from"), held.record.get("to"))
            if all(isinstance(n, str) and f"node/{n}" in self.held and not self.is_deleted(n) for n in ends):
                out.append(key[5:])
        return sorted(out)

    def take_events(self) -> list[dict[str, Any]]:
        """The events taken since the last call, cleared."""
        out, self.taken = self.taken, []
        return out

    def take_actions(self) -> list[dict[str, Any]]:
        """The pending actions, cleared."""
        out, self.actions = self.actions, []
        return out

    def observe(self) -> dict[str, Any]:
        """Everything the test cases compare (format ``feed-vector/1``)."""
        out = {
            "state": {k: list(h.version) for k, h in sorted(self.held.items())},
            "records": {k: h.record for k, h in self.held.items()},
            "deleted": self.deleted_nodes(),
            "effective_edges": self.effective_edges(),
            "events": self.events,
            "ends": dict(self.ends),
            "actor_kinds": [ev["actor"]["kind"] for ev in self.taken if isinstance(ev.get("actor"), Mapping)],
            "actions": copy.deepcopy(self.actions),
            "findings": list(self.findings),
            "feed_cursor": self.feed_cursor,
        }
        out.update(self.profile.observe(self))
        return out
