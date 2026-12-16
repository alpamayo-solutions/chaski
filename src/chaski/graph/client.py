"""The broker door's graph routes (class B of the read contract F5).

Every instance's broker answers these under ``/graph/...``; chaski reads them
as JSON and hands the answers to the shared core's readers
(:class:`chaski.graph.feed.FeedState`, :func:`chaski.graph.paths.paths`). It
reads nothing a product adds beyond the shared core: unknown fields are
ignored, a product's own kinds reach the reader as unknown values and the
forward rule (``shared/feed/README.md`` §5) leads it right.

A broker without the graph routes (colcad before graph contract 3, or a node
that runs no graph store) answers ``404`` at ``/graph/schema``:
:meth:`GraphDoor.probe` then says ``None`` and nothing else in chaski needs
these routes. A chaski service runs on such a broker exactly as before (B51).

Errors keep the contract's body: :class:`GraphError` carries the status and
``{code, detail, errors?}`` for :meth:`FeedState.error`.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from typing import Any

import httpx

#: The graph contract this reader speaks (F5 ``graph_contract``).
GRAPH_CONTRACT = 3
#: Longest server-side wait of the stream (F5 promise: ``wait`` up to 30 s).
WAIT_MAX_S = 30
#: Read timeout above the longest wait, so a long poll is not cut short.
_READ_SLACK_S = 10.0


class GraphError(Exception):
    """A non-2xx answer of a graph route, with the contract's error body."""

    def __init__(self, status: int, body: Mapping[str, Any]) -> None:
        self.status = status
        self.body = dict(body)
        self.code = str(body.get("code", ""))
        super().__init__(f"{status} {self.code}: {body.get('detail', '')}".strip())


class GraphContractMismatch(RuntimeError):
    """The door speaks another graph contract than this reader."""


def _params(**kw: Any) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for key, value in kw.items():
        if value is None or value is False:
            continue
        name = key.rstrip("_")
        if value is True:
            out.append((name, "true"))
        elif isinstance(value, (list, tuple, set, frozenset)):
            if value:
                out.append((name, ",".join(sorted(str(v) for v in value))))
        else:
            out.append((name, str(value)))
    return out


class GraphDoor:
    """The graph routes of one broker door.

    ``client`` is an ``httpx.Client`` with the door's origin as base URL and
    whatever credentials the deployment gives (the same client a
    :class:`chaski.door.Door` uses works). ``prefix`` is ``""`` at a broker
    door and ``"/api/v1"`` through an API in front of it.
    """

    def __init__(self, client: httpx.Client, *, prefix: str = "") -> None:
        self._client = client
        self._prefix = prefix.rstrip("/")

    # -- transport ---------------------------------------------------------

    def _get(self, path: str, params: list[tuple[str, str]] | None = None, *, wait: float | None = None) -> Any:
        timeout = None
        if wait:
            timeout = httpx.Timeout(self._client.timeout.connect, read=float(wait) + _READ_SLACK_S)
        kwargs: dict[str, Any] = {"params": params or []}
        if timeout is not None:
            kwargs["timeout"] = timeout
        resp = self._client.get(self._prefix + path, **kwargs)
        return self._answer(resp)

    def _post(self, path: str, body: Mapping[str, Any]) -> Any:
        return self._answer(self._client.post(self._prefix + path, json=dict(body)))

    @staticmethod
    def _answer(resp: httpx.Response) -> Any:
        if resp.status_code >= 400:
            try:
                body = resp.json()
            except ValueError:
                body = {}
            if not isinstance(body, Mapping):
                body = {}
            raise GraphError(resp.status_code, body)
        try:
            return resp.json()
        except ValueError:
            # a 2xx that is not JSON (a proxy page): no answer of the door
            raise GraphError(502, {"code": "bad_answer", "detail": "2xx answer without JSON"}) from None

    # -- R1: the register --------------------------------------------------

    def probe(self) -> dict[str, Any] | None:
        """The compact register (R1), or ``None`` when the door has no graph
        routes (404 at ``/graph/schema``). Raises
        :class:`GraphContractMismatch` for a door of another contract."""
        try:
            body = self._get("/graph/schema")
        except GraphError as exc:
            if exc.status == 404 and exc.code in ("", "not_found"):
                return None
            raise
        contract = body.get("graph_contract")
        if contract != GRAPH_CONTRACT:
            raise GraphContractMismatch(f"door speaks graph_contract {contract!r}, chaski reads {GRAPH_CONTRACT}")
        return dict(body)

    def schema(self, *, detail: str | None = None) -> dict[str, Any]:
        """R1 with ``detail`` (a NodeSet key, a type key or ``*``)."""
        return dict(self._get("/graph/schema", _params(detail=detail)))

    # -- R4, R5, R6, R9: records --------------------------------------------

    def node(self, node_id: str, *, after: str | None = None) -> dict[str, Any]:
        """One node (R4); ``after`` is a wait point from an own write."""
        return dict(self._get(f"/graph/nodes/{node_id}", _params(after=after)))

    def nodes_batch(self, ids: Iterable[str]) -> dict[str, Any]:
        """Up to 1,000 nodes by id (R5); unknown ids are named in ``missing``."""
        return dict(self._post("/graph/nodes/batch", {"ids": list(ids)}))

    def nodes(
        self, type_: str, *, owner: str | None = None, subtypes: bool = True, limit: int | None = None
    ) -> Iterator[dict[str, Any]]:
        """Every node of a type (R6), page after page."""
        base = _params(type=type_, owner=owner, limit=limit)
        if not subtypes:
            base.append(("subtypes", "false"))
        yield from self._pages("/graph/nodes", base, "nodes")

    def edges(
        self,
        *,
        from_: str | None = None,
        to: str | None = None,
        types: Iterable[str] = (),
        limit: int | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Every edge at a node (R9), page after page."""
        yield from self._pages("/graph/edges", _params(from_=from_, to=to, edge=list(types), limit=limit), "edges")

    def _pages(self, path: str, base: list[tuple[str, str]], table: str) -> Iterator[dict[str, Any]]:
        cursor: str | None = None
        while True:
            params = list(base) + ([("cursor", cursor)] if cursor else [])
            body = self._get(path, params)
            yield from _table(body.get(table))
            nxt = body.get("next_cursor")
            if not nxt or nxt == cursor:
                return
            cursor = nxt

    # -- R15: paths ----------------------------------------------------------

    def path(
        self, from_: str, to: str, *, max_hops: int | None = None, alternatives: int | None = None
    ) -> dict[str, Any]:
        return dict(self._get("/graph/path", _params(from_=from_, to=to, max_hops=max_hops, alternatives=alternatives)))

    # -- R25: snapshot and stream ----------------------------------------------

    def snapshot(
        self,
        *,
        cursor: str | None = None,
        replace: bool = False,
        from_: str | None = None,
        domains: str | Iterable[str] | None = "*",
        kinds: Iterable[str] | None = None,
        types: Iterable[str] | None = None,
        owner: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """One snapshot page. The arguments of every page are the first
        page's (a cursor is bound to them), plus ``cursor``."""
        return dict(
            self._get(
                "/graph/feed/snapshot",
                _params(
                    domains=_csv(domains),
                    kinds=list(kinds or ()),
                    types=list(types or ()),
                    owner=owner,
                    replace=replace,
                    from_=from_,
                    limit=limit,
                    cursor=cursor,
                ),
            )
        )

    def feed(
        self,
        *,
        cursor: str | None = None,
        wait: float | None = None,
        domains: str | Iterable[str] | None = "*",
        kinds: Iterable[str] | None = None,
        types: Iterable[str] | None = None,
        owner: str | None = None,
        consumer: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """One stream page. Without ``cursor`` the stream starts at its head
        (``from=head``); a reader that holds state takes a snapshot first."""
        wait = None if wait is None else max(0.0, min(float(wait), WAIT_MAX_S))
        return dict(
            self._get(
                "/graph/feed",
                _params(
                    cursor=cursor,
                    from_=None if cursor else "head",
                    wait=None if wait is None else _num(wait),
                    domains=_csv(domains),
                    kinds=list(kinds or ()),
                    types=list(types or ()),
                    owner=owner,
                    consumer=consumer,
                    limit=limit,
                ),
                wait=wait,
            )
        )

    # -- R29: history stream ---------------------------------------------------

    def events(
        self,
        stream: str,
        *,
        from_: str | None = None,
        wait: float | None = None,
        types: Iterable[str] | None = None,
        domains: str | Iterable[str] | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """One page of the structure or parameter stream (R29)."""
        if stream not in ("structure", "parameters"):
            raise ValueError("stream is 'structure' or 'parameters'")
        wait = None if wait is None else max(0.0, min(float(wait), WAIT_MAX_S))
        return dict(
            self._get(
                "/graph/events",
                _params(
                    stream=stream,
                    from_=from_,
                    wait=None if wait is None else _num(wait),
                    types=list(types or ()),
                    domains=_csv(domains),
                    limit=limit,
                ),
                wait=wait,
            )
        )


def _csv(v: str | Iterable[str] | None) -> str | None:
    if v is None or isinstance(v, str):
        return v
    items = sorted(str(x) for x in v)
    return ",".join(items) if items else None


def _num(v: float) -> str:
    """``wait`` is whole seconds in the contract."""
    return str(int(v))


def _table(t: Any) -> Iterable[dict[str, Any]]:
    """A read answer's table: a list, or an object keyed by id."""
    if isinstance(t, Mapping):
        return [dict(v) for v in t.values()]
    if isinstance(t, list):
        return [dict(v) for v in t]
    return []
