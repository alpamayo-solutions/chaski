"""``chaski.TopicWakeup``: a push wake-up scoped to exactly the topics a
consumer reads.

A consumer that needs a few signals out of a busy node must neither read the
whole stream nor be woken by all of it. It drains a stream scoped server side
(``Service.stream(..., signal_ids=...)``) and is woken by an MQTT subscription
on exactly the ``_Metric`` topics of those signals: a change anywhere else
costs it nothing. This is the pattern DataOps uses for its inputs, available
to any service.

The payload is not read; the bell only says the scoped stream may have grown.
New topics and a reconnect ring once, for what arrived while nothing listened.

A topic may be an MQTT filter with ``+`` and ``#`` (``colca/v1/_Signal/+/Line/#``)
for a consumer that wakes when anything under its scope changes. A filter is
never subscribed over MQTT (Z3: no wide subscription at an instance, only in
tools of people): a ``_Metric/#`` bell would take the node's whole delivery
load. It rings on the door's stream hints instead (:class:`WideHints`, ``GET
/watch``), narrowed to the filter's contract where the filter names one. That
is coarser than the filter (any record of that contract on the node rings),
which a bell may be: it only says the scoped stream may have grown. A wake-up
without a door refuses a filter (:class:`WideSubscriptionRefused`).

Several wake-ups of one service may want the same topic. paho keeps one
callback per topic, so they share one :class:`TopicFanout`: it subscribes a
topic once, rings every wake-up that wants it, and unsubscribes it only when
the last of them lets go.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable
from typing import Any

from .doorbell import Doorbell

QOS = 1
#: The door's streams a filter may concern, by the contract it names.
METRIC_STREAMS = ("metrics",)
RECORD_STREAMS = ("entities", "definitions", "annotations")


class WideSubscriptionRefused(ValueError):
    """A wake-up was asked for an MQTT filter but has no door to ring it on
    (Z3: chaski subscribes no ``+``/``#`` filter over MQTT)."""


class TopicFanout:
    """One MQTT subscription and callback per topic, shared by wake-ups."""

    def __init__(self, client: Any) -> None:
        self._client = client
        self._lock = threading.Lock()
        self._wanted: dict[str, set[TopicWakeup]] = {}

    def add(self, topic: str, wakeup: TopicWakeup) -> None:
        with self._lock:
            holders = self._wanted.setdefault(topic, set())
            first = not holders
            holders.add(wakeup)
        if first:
            self._client.message_callback_add(topic, self._on_message)
            self._client.subscribe(topic, qos=QOS)

    def remove(self, topic: str, wakeup: TopicWakeup) -> None:
        with self._lock:
            holders = self._wanted.get(topic)
            if not holders:
                return
            holders.discard(wakeup)
            last = not holders
            if last:
                del self._wanted[topic]
        if last:
            self._client.message_callback_remove(topic)
            self._client.unsubscribe(topic)

    def _on_message(self, _client: Any, _userdata: Any, message: Any) -> None:
        # Only exact topics are subscribed here: a message's topic is the key.
        topic = str(getattr(message, "topic", ""))
        with self._lock:
            holders = set(self._wanted.get(topic, ())) if topic else {w for s in self._wanted.values() for w in s}
        for wakeup in holders:
            wakeup.bell.ring()


def is_filter(topic: str) -> bool:
    """Whether ``topic`` is an MQTT filter (holds ``+`` or ``#``)."""
    return "+" in topic or "#" in topic


def streams_for(topic_filter: str) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """``(streams, contracts)`` of the door hints that stand in for an MQTT
    filter ``<root>/v1/<contract>/...``: a ``_Metric`` filter rings on the
    metrics stream, a filter naming another contract on the record streams
    narrowed to it, one whose contract level is a wildcard on all of them."""
    parts = topic_filter.split("/")
    contract = parts[2] if len(parts) > 2 and parts[1] == "v1" else "#"
    if contract == "_Metric":
        return METRIC_STREAMS, ()
    if is_filter(contract):
        return METRIC_STREAMS + RECORD_STREAMS, ()
    return RECORD_STREAMS, (contract,)


class WideHints:
    """Rings wake-ups that asked for MQTT filters on the door's stream hints.

    One hint subscription (:class:`chaski.stream_changes.StreamChanges`) per
    ``(streams, contracts)``, shared by every filter that maps to it, closed
    when the last of them lets go. ``door`` is a :class:`chaski.door.Door`.
    """

    def __init__(self, door: Any, *, watch_factory: Any = None) -> None:
        self._door = door
        self._lock = threading.Lock()
        self._watches: dict[tuple[tuple[str, ...], tuple[str, ...]], Any] = {}
        self._wanted: dict[tuple[tuple[str, ...], tuple[str, ...]], dict[TopicWakeup, set[str]]] = {}
        self._factory = watch_factory or self._start_watch

    def _start_watch(self, streams: tuple[str, ...], contracts: tuple[str, ...], on_change: Any) -> Any:
        from .stream_changes import StreamChanges

        return StreamChanges(self._door, streams, contracts=contracts, on_change=on_change).start()

    def add(self, topic_filter: str, wakeup: TopicWakeup) -> None:
        key = streams_for(topic_filter)
        with self._lock:
            holders = self._wanted.setdefault(key, {})
            first = not holders
            holders.setdefault(wakeup, set()).add(topic_filter)
            if first:
                self._watches[key] = self._factory(key[0], key[1], lambda _changes, k=key: self._ring(k))

    def remove(self, topic_filter: str, wakeup: TopicWakeup) -> None:
        key = streams_for(topic_filter)
        watch = None
        with self._lock:
            holders = self._wanted.get(key)
            if not holders or wakeup not in holders:
                return
            holders[wakeup].discard(topic_filter)
            if not holders[wakeup]:
                del holders[wakeup]
            if not holders:
                del self._wanted[key]
                watch = self._watches.pop(key, None)
        if watch is not None:
            watch.close()

    def _ring(self, key: tuple[tuple[str, ...], tuple[str, ...]]) -> None:
        with self._lock:
            holders = list(self._wanted.get(key, {}))
        for wakeup in holders:
            wakeup.bell.ring()

    def close(self) -> None:
        with self._lock:
            watches, self._watches, self._wanted = list(self._watches.values()), {}, {}
        for watch in watches:
            watch.close()


class TopicWakeup:
    """See the module docstring. Obtain one from :meth:`chaski.Service.wake_on`."""

    def __init__(self, fanout: Any, topics: Iterable[str] = (), *, hints: WideHints | None = None) -> None:
        self.bell = Doorbell()
        # A bare client (tests, single consumers) gets a fanout of its own.
        self._fanout = fanout if isinstance(fanout, TopicFanout) else TopicFanout(fanout)
        self._hints = hints
        self._lock = threading.Lock()
        self._topics: set[str] = set()
        self._closed = False
        self.rebind(topics)

    @property
    def topics(self) -> frozenset[str]:
        with self._lock:
            return frozenset(self._topics)

    def rebind(self, topics: Iterable[str]) -> None:
        """Subscribe exactly ``topics``, dropping the ones no longer read.
        Any change rings the bell."""
        wanted = {str(t) for t in topics}
        if self._hints is None and any(is_filter(t) for t in wanted):
            raise WideSubscriptionRefused(
                f"{sorted(t for t in wanted if is_filter(t))}: an MQTT filter rings only on the door's stream hints; "
                "use Service.wake_on, or name exact topics"
            )
        with self._lock:
            if self._closed:
                return
            added = sorted(wanted - self._topics)
            removed = sorted(self._topics - wanted)
            self._topics = wanted
        for topic in added:
            self._route(topic).add(topic, self)
        for topic in removed:
            self._route(topic).remove(topic, self)
        if added or removed:
            # Records may have arrived before a new subscription existed, and
            # a consumer waiting on this bell must see that its scope moved.
            self.bell.ring()

    def reconnected(self) -> None:
        """The connection was down; what arrived meanwhile was not heard."""
        self.bell.ring()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            topics, self._topics = sorted(self._topics), set()
        for topic in topics:
            self._route(topic).remove(topic, self)

    def _route(self, topic: str) -> Any:
        """Exact topics go to MQTT, filters to the door's hints."""
        if is_filter(topic):
            assert self._hints is not None  # noqa: S101 - rebind refused a filter without hints
            return self._hints
        return self._fanout
