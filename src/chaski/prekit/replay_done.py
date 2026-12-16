"""Wait for the replay done message of a PREKIT broker (13 §8.5, K10).

After the SUBACK of a filter under the topic root, a PREKIT broker replays
the retained graph records of that filter from its store and ends with one
message on ``$prekit/replay/{client-id}``, to a client that subscribed to
that topic::

    {"filter": "...", "count": 491, "ms": 812, "truncated": false}

A truncated replay (shutdown, read error) says so and names where the whole
state is read instead (``use``: ``/graph/feed/snapshot``). The message is the
only sign that a client has the retained state of a filter: a quiet period is
none (B4: no time window instead; the 750 ms of old clients is not enough in
a replay storm).

Whether a broker sends it is a property of the broker, not of the protocol:
a broker without PREKIT services does not. chaski's core therefore never
waits for it; a client that talks to a PREKIT broker uses this (decision on
offen-41-aus-15 Nr. 5, contract test ``tests/test_prekit_replay_done.py``).

Use: :meth:`ReplayDone.attach` before the first subscription, then
:meth:`ReplayDone.expect` for a filter *before* subscribing it, then
:meth:`ReplayDone.wait` with the ticket.
"""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

DONE_PREFIX = "$prekit/replay/"
#: Where the done message of a truncated replay points to.
SNAPSHOT_USE = "/graph/feed/snapshot"


@dataclass(frozen=True)
class Done:
    """One done message."""

    filter: str
    count: int
    ms: int
    truncated: bool
    use: str | None = None

    @classmethod
    def parse(cls, payload: bytes | str | Mapping[str, Any]) -> Done:
        body = payload if isinstance(payload, Mapping) else json.loads(payload)
        if not isinstance(body, Mapping) or not isinstance(body.get("filter"), str):
            raise ValueError("replay done message without a filter")
        return cls(
            filter=body["filter"],
            count=int(body.get("count", 0)),
            ms=int(body.get("ms", 0)),
            truncated=bool(body.get("truncated", False)),
            use=body.get("use") if isinstance(body.get("use"), str) else None,
        )


class ReplayTruncated(RuntimeError):
    """The replay of a filter ended early; read the whole state from
    :attr:`use` instead of trusting the retained records."""

    def __init__(self, done: Done) -> None:
        self.done = done
        self.use = done.use or SNAPSHOT_USE
        super().__init__(f"replay of {done.filter!r} truncated after {done.count} records; read {self.use}")


@dataclass(frozen=True)
class Ticket:
    filter: str
    n: int


def done_topic(client_id: str) -> str:
    if not client_id or "/" in client_id or "#" in client_id or "+" in client_id:
        raise ValueError(f"client id {client_id!r} cannot name a done topic")
    return DONE_PREFIX + client_id


class ReplayDone:
    """The done messages of one MQTT client. Thread-safe: messages arrive on
    the client's network thread, waits run anywhere."""

    def __init__(self, client_id: str) -> None:
        self.topic = done_topic(client_id)
        self._cond = threading.Condition()
        self._expected: dict[str, int] = {}
        self._done: dict[str, list[Done]] = {}
        #: Messages that named no expected filter (another client's mistake,
        #: or a filter subscribed outside this object).
        self.unexpected: list[Done] = []

    def attach(self, client: Any, *, qos: int = 1) -> None:
        """Subscribe the done topic on a paho client. Do it before the
        first filter: a replay sends its done message only to a client
        subscribed to the topic at that moment."""
        client.message_callback_add(self.topic, self._on_message)
        client.subscribe(self.topic, qos=qos)

    def expect(self, filter_: str) -> Ticket:
        """Note one subscription of ``filter_`` that is about to be sent."""
        with self._cond:
            n = self._expected.get(filter_, 0) + 1
            self._expected[filter_] = n
            return Ticket(filter_, n)

    def _on_message(self, _client: Any, _userdata: Any, message: Any) -> None:
        self.received(getattr(message, "payload", b""))

    def received(self, payload: bytes | str | Mapping[str, Any]) -> Done | None:
        """Take one done message; ``None`` for one that cannot be read."""
        try:
            done = Done.parse(payload)
        except (ValueError, TypeError):
            return None
        with self._cond:
            if self._expected.get(done.filter, 0) <= len(self._done.get(done.filter, [])):
                self.unexpected.append(done)
            else:
                self._done.setdefault(done.filter, []).append(done)
            self._cond.notify_all()
        return done

    def poll(self, ticket: Ticket) -> Done | None:
        """The done message of ``ticket`` if it arrived."""
        with self._cond:
            got = self._done.get(ticket.filter, [])
            return got[ticket.n - 1] if len(got) >= ticket.n else None

    def wait(
        self,
        ticket: Ticket,
        *,
        stop: threading.Event | Callable[[], bool] | None = None,
        timeout: float | None = None,
    ) -> Done:
        """Block until the done message of ``ticket``. Raises
        :class:`ReplayTruncated` for a truncated replay, ``TimeoutError``
        only when the caller set ``timeout`` (a guard against a broker that
        never answers, never a substitute for the message) and
        ``InterruptedError`` when ``stop`` is set."""
        stopped = stop.is_set if isinstance(stop, threading.Event) else stop
        with self._cond:
            remaining = timeout
            while True:
                got = self._done.get(ticket.filter, [])
                if len(got) >= ticket.n:
                    done = got[ticket.n - 1]
                    break
                if stopped is not None and stopped():
                    raise InterruptedError("stopped while waiting for the replay done message")
                step = 0.25 if stopped is not None else remaining
                if remaining is not None:
                    if remaining <= 0:
                        raise TimeoutError(f"no replay done message for {ticket.filter!r}")
                    step = min(step if step is not None else remaining, remaining)
                started = time.monotonic()
                self._cond.wait(step)
                if remaining is not None:
                    remaining -= time.monotonic() - started
        if done.truncated:
            raise ReplayTruncated(done)
        return done
