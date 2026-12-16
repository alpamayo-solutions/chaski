"""Follow an instance's snapshot and change stream (F5 R25) into a
:class:`~chaski.graph.feed.FeedState`.

:class:`Follower` does what the reader rules leave to the caller: it takes
the snapshot when there is no stream cursor yet, reads the stream with a long
poll, hands every page and every error answer to the state, and carries out
the actions the state asks for (rule 7): a replacing, ordinary or partial
snapshot, signing in again, retrying with backoff, or stopping. It holds no
rule of its own; every decision is the state's, so a core reader and a
profile reader (``chaski.prekit``) follow the same way.

A reader that only passes events on (``FeedState(holds_state=False)``)
takes no snapshot: it starts at the stream's head.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Iterable
from typing import Any

import httpx

from chaski.retry import Backoff

from .client import GraphDoor, GraphError
from .feed import FeedState

log = logging.getLogger(__name__)


class FeedStopped(RuntimeError):
    """The stream refused this principal for good (``403
    feed_requires_instance_read``): only a principal that reads the whole
    instance gets it."""


class Follower:
    """See the module docstring.

    ``domains`` is ``"*"`` (every domain the principal reads now and later)
    or a list. ``on_page`` is called after every applied page with the state;
    the events of that page are in ``state.taken`` during the call and are
    cleared after it, so a follower that runs for weeks holds no history
    (pass ``FeedState(on_event=...)`` to get each event as it is taken).
    ``reauthenticate`` after ``403 rights_changed`` or ``401`` before the
    next request.
    """

    def __init__(
        self,
        door: GraphDoor,
        state: FeedState,
        *,
        domains: str | Iterable[str] = "*",
        kinds: Iterable[str] | None = None,
        types: Iterable[str] | None = None,
        owner: str | None = None,
        consumer: str | None = None,
        wait: float = 30,
        on_page: Callable[[FeedState], Any] | None = None,
        reauthenticate: Callable[[], Any] | None = None,
        sleep: Callable[[float], Any] | None = None,
    ) -> None:
        self.door = door
        self.state = state
        self.domains = domains if isinstance(domains, str) else sorted(domains)
        self.kinds = list(kinds) if kinds is not None else None
        self.types = list(types) if types is not None else None
        self.owner = owner
        self.consumer = consumer
        self.wait = wait
        self.on_page = on_page
        self.reauthenticate = reauthenticate
        self._stop = threading.Event()
        self._sleep = sleep or self._stop.wait
        self._backoff = Backoff()
        #: The snapshot the follower takes next, None for "read the stream".
        self._pending: dict[str, Any] | None = None
        #: Whether the follower has read the stream since its last snapshot.
        self.caught_up = False

    # -- driving -------------------------------------------------------------

    def stop(self) -> None:
        self._stop.set()

    def run(self) -> None:
        """Follow until :meth:`stop`; raises :class:`FeedStopped` when the
        door refuses the stream for good."""
        while not self._stop.is_set():
            self.step()

    def step(self) -> None:
        """One unit of work: a whole snapshot, or one stream page."""
        if self._pending is None and self.state.feed_cursor is None and self.state.holds_state:
            self._pending = {}
        try:
            if self._pending is not None:
                # cleared only once the snapshot is done: an error or a lost
                # connection on the way takes the same snapshot again
                self._snapshot(self._pending)
                self._pending = None
            else:
                self._feed_page()
            self._backoff.reset()
        except GraphError as exc:
            self.state.error(exc.status, exc.body)
            self._carry_out()
        except httpx.TransportError as exc:
            delay = self._backoff.delay(exc)
            log.warning("graph feed: door unreachable (%s); retrying in %.1fs", exc, delay)
            self._sleep(delay)

    # -- snapshot ------------------------------------------------------------

    def _snapshot(self, request: dict[str, Any]) -> None:
        args: dict[str, Any] = {
            "replace": bool(request.get("replace")),
            "from_": request.get("from"),
            "domains": request.get("domains") or self.domains,
            "kinds": self.kinds,
            "types": self.types,
            "owner": self.owner,
        }
        reader_request = {"from": request["from"]} if request.get("from") else {}
        cursor: str | None = None
        while not self._stop.is_set():
            page = self.door.snapshot(cursor=cursor, **args)
            self.state.snapshot_page(page, reader_request)
            if page.get("done"):
                break
            nxt = page.get("next_cursor")
            if not nxt or nxt == cursor:
                raise RuntimeError("snapshot page without done and without a new next_cursor")
            cursor = nxt
        self.caught_up = False
        self._page_done()

    def _page_done(self) -> None:
        if self.on_page is not None:
            self.on_page(self.state)
        self.state.take_events()

    # -- stream ----------------------------------------------------------------

    def _feed_page(self) -> None:
        page = self.door.feed(
            cursor=self.state.feed_cursor,
            wait=self.wait,
            domains=self.domains,
            kinds=self.kinds,
            types=self.types,
            owner=self.owner,
            consumer=self.consumer,
        )
        self.state.feed_page(page)
        if not page.get("initial_sync") and not page.get("more"):
            self.caught_up = True
        self._page_done()

    # -- rule 7 ------------------------------------------------------------------

    def _carry_out(self) -> None:
        for action in self.state.take_actions():
            do = action.get("do")
            if do == "snapshot":
                self._pending = {k: v for k, v in action.items() if k != "do"}
                self.caught_up = False
            elif do == "reauthenticate":
                if self.reauthenticate is not None:
                    self.reauthenticate()
            elif do == "restart_without_cursor":
                self.state.feed_cursor = None
            elif do == "stop":
                self._stop.set()
                raise FeedStopped("the stream needs a principal that reads the whole instance")
            else:  # retry, events_restart (not on this route)
                delay = self._backoff.delay()
                log.warning("graph feed: retrying in %.1fs", delay)
                self._sleep(delay)
