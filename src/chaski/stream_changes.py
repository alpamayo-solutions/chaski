"""Local Colca stream hints with fixed-window batching and durable catch-up."""

from __future__ import annotations

import enum
import logging
import threading
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass

from ._wakeup import Wakeup
from .doorbell import IDLE_DRAIN_S
from .outage import Outage
from .retry import Backoff

log = logging.getLogger(__name__)

#: Streams an older node may not know yet (``annotations`` is newer than
#: the lowest colca pin): a ``400`` to ``/watch`` drops them.
OPTIONAL_STREAMS = ("annotations",)


@dataclass(frozen=True)
class StreamChange:
    """What the newest hint said about one stream.

    ``head`` is the last offset the stream had admitted when the node sent
    the hint (the hint's next offset minus one), ``None`` when the node sent
    no offset or the watch is narrowed to contracts. Hints coalesce, so
    ``head`` is the newest one, not one per record. ``subscription`` numbers the established subscription that
    delivered the hint, from 1; it changes on every reconnect.
    """

    stream: str
    head: int | None
    subscription: int

    def covers(self, position: int, drained_on: int | None) -> bool:
        """Whether a consumer has nothing to read on this hint: its cursor
        passed ``head`` (``position``) in a drain on the same subscription
        (``drained_on``, the :attr:`subscription` of the change that drain
        started from). A new subscription is always drained once: the node
        may have restarted, and the first hint of a connection names every
        stream so a reconnect misses nothing."""
        return self.head is not None and drained_on == self.subscription and position >= self.head


class StreamChanges:
    """One subscription fans out to independent durable consumers.

    Capture ``signal.version`` before draining, then call ``wait``. Hints may
    coalesce freely; fetching and acknowledging remain the consumer's job.

    Each hint carries the stream's head. :meth:`latest` returns it as a
    :class:`StreamChange`, recorded before the stream's signal rings, so a
    consumer reads it after capturing the version: a consumer whose cursor
    already passed it skips the fetch (:meth:`StreamChange.covers`), and one
    that drains stops at it instead of reading the tail first. Any record
    admitted after it brings another hint while the subscription lasts, and a
    new subscription starts with a hint for every stream.

    ``on_change`` is called on the subscription's thread with the
    :class:`StreamChange` of every stream a hint named.

    ``contracts`` narrows the hints to growth by those contracts. A filtered
    consumer woken only by them leaves its cursor behind the records it skips
    between hints, which holds back the node's pruner; leave it empty unless
    something else wakes the consumer past them. Such a watch reports no
    ``head``: colcad up to 0.29.1 read a narrowed hint's offset apart from
    the growth it announced, so the offset could miss the record that woke
    it, and no later hint would follow. Its consumers read the tail.
    """

    def __init__(
        self,
        door,
        streams: Iterable[str],
        *,
        stop: threading.Event | None = None,
        disconnected: Callable[[], None] | None = None,
        contracts: Iterable[str] = (),
        on_change: Callable[[tuple[StreamChange, ...]], object] | None = None,
        optional: Iterable[str] = OPTIONAL_STREAMS,
    ):
        self.on_change = on_change
        #: Streams an older colcad may not know: on a ``400`` to ``/watch``
        #: they are left out and the subscription is made again without them
        #: (their signals then never ring from this watch).
        self.optional = frozenset(optional)
        self.dropped: set[str] = set()
        self.door = door
        self.contracts = tuple(contracts)
        self.connected = False
        self.disconnected = disconnected
        self.signals = {name: Wakeup() for name in streams}
        self._latest: dict[str, StreamChange] = {}
        self._lock = threading.Lock()
        #: How many times the subscription was established; 0 before the first.
        self.subscription = 0
        self.changes = Wakeup()
        #: Rung each time the subscription is established again after it failed.
        self.reconnected = Wakeup()
        self.stop = stop or threading.Event()
        self.thread = threading.Thread(target=self._run, name="stream-changes", daemon=True)

    def start(self):
        self.thread.start()
        return self

    def __getitem__(self, stream):
        return self.signals[stream]

    def latest(self, stream: str) -> StreamChange | None:
        """The newest hint for ``stream``; ``None`` before the first one."""
        with self._lock:
            return self._latest.get(stream)

    def _run(self):
        backoff = Backoff()
        outage = Outage(log, f"Stream subscription {', '.join(self.signals)}")
        # The node's link coming back is the event a failed subscription
        # resumes on; the backoff spaces retries while the link stays up.
        link = getattr(self.door, "link_up", None)
        failed = False
        while not self.stop.is_set():
            error = None
            connected_at = time.monotonic()
            link_seen = link.generation if link is not None else 0
            subscription = None
            try:
                requested = [name for name in self.signals if name not in self.dropped]
                for hint in self.door.watch(requested, stop=self.stop.is_set, contracts=self.contracts, interval_ms=0):
                    if subscription is None:
                        self.subscription += 1
                        subscription = self.subscription
                    if failed:
                        failed = False
                        outage.recovered()
                        self.reconnected.notify()
                    self.connected = True
                    if time.monotonic() - connected_at >= 30:
                        backoff.reset()
                    changes = self._record(hint, subscription)
                    for change in changes:
                        self.signals[change.stream].notify()
                    self.changes.notify()
                    if self.on_change is not None:
                        self.on_change(changes)
            except Exception as exc:
                if self._drop_optional(exc):
                    continue  # reconnect at once without the streams the node does not know
                error = exc
                failed = True
            self.connected = False
            if self.disconnected is not None:
                self.disconnected()
            if not self.stop.is_set():
                delay = backoff.delay(error)
                if error is not None and not outage.failed(error, delay=delay):
                    log.error("Stream subscription disconnected; reconnecting in %.1fs", delay, exc_info=error)
                if link is None:
                    self.stop.wait(delay)
                elif link.wait_after(link_seen, delay, stop=self.stop):
                    backoff.reset()  # the link is back: reconnect now, back off afresh
        self.changes.notify()
        for signal in self.signals.values():
            signal.notify()

    def _drop_optional(self, exc: Exception) -> bool:
        response = getattr(exc, "response", None)
        if getattr(response, "status_code", None) != 400:
            return False
        left = sorted(name for name in self.signals if name in self.optional and name not in self.dropped)
        if not left or all(name in self.dropped or name in left for name in self.signals):
            return False  # nothing to leave out, or nothing would be left to watch
        self.dropped.update(left)
        log.warning(
            "Stream subscription: the node refused the request (400); subscribing again without %s "
            "(an older colcad that does not know them)",
            ", ".join(left),
        )
        return True

    def _record(self, hint, subscription: int) -> tuple[StreamChange, ...]:
        offsets = getattr(hint, "next", None) or {}
        changes = []
        with self._lock:
            for stream in hint.streams:
                if stream not in self.signals:
                    continue
                following = None if self.contracts else offsets.get(stream)
                head = None if following is None else max(0, int(following) - 1)
                change = StreamChange(stream, head, subscription)
                self._latest[stream] = change
                changes.append(change)
        return tuple(changes)

    def close(self):
        self.stop.set()
        self.changes.notify()
        for signal in self.signals.values():
            signal.notify()
        self.thread.join(timeout=16)


class Woke(enum.Enum):
    """Why :meth:`BatchWait.wait` returned.

    Only :attr:`RESUMED` is true in a condition: ``wait`` returned a bool
    that said just that, and callers reset their backoff on it.
    """

    #: The signal rang after the version the caller took.
    RANG = "rang"
    #: Nothing rang within the bound, or the retry backoff passed. Read from
    #: the cursor anyway: the ring may have been missed.
    TIMED_OUT = "timed_out"
    #: ``resume`` rang during a retry wait: the subscription is back.
    RESUMED = "resumed"
    #: ``stop`` was set.
    STOPPED = "stopped"

    def __bool__(self) -> bool:
        return self is Woke.RESUMED


class BatchWait:
    """Minimum spacing between drains; pages within a drain run immediately."""

    def __init__(self, signal, interval=0.1, stop=None):
        if not 0 <= interval <= 30:
            raise ValueError("batch interval must be between 0 and 30 seconds")
        self.signal, self.interval = signal, interval
        self.stop = stop or threading.Event()
        self.started = time.monotonic()

    @property
    def version(self):
        return self.signal.version

    def wait(self, version, *, timeout: float | None = IDLE_DRAIN_S, retry=None, resume=None, resume_since=0) -> Woke:
        """Wait for the next drain and say why it is due (:class:`Woke`).

        The wait ends when the signal rings after ``version``, when ``stop``
        is set, or after ``timeout`` seconds without a ring. A ring is a
        wake-up, not a delivery: one that is never sent, or sent by something
        that no longer exists, must not stall the consumer. So the wait is
        bounded by default (:data:`chaski.doorbell.IDLE_DRAIN_S`, 5 minutes),
        and on :attr:`Woke.TIMED_OUT` the consumer reads from its cursor as
        it does after a ring. The bound is a recovery read after a long
        silence, not a polling interval: keep it long. ``timeout=None``
        waits for the ring alone; pass it only when a missed ring cannot
        leave work unread.

        After a failure (``retry`` seconds) only the backoff or ``resume``
        ringing after ``resume_since`` (the subscription re-established after
        an outage) ends the wait: busy hints cannot bypass server
        backpressure. :attr:`Woke.RESUMED` when ``resume`` ended it.
        """
        if retry is not None:
            if resume is None:
                self.stop.wait(retry)
                woke = Woke.TIMED_OUT
            else:
                resumed = resume.wait_after(resume_since, retry, stop=self.stop)
                woke = Woke.RESUMED if resumed else Woke.TIMED_OUT
        else:
            woke = Woke.RANG if self.signal.wait(version, timeout, stop=self.stop) else Woke.TIMED_OUT
        self.stop.wait(max(0, self.started + self.interval - time.monotonic()))
        self.started = time.monotonic()
        return Woke.STOPPED if self.stop.is_set() else woke
