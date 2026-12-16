"""Which bindings a connector writes for, on PREKIT's graph model.

A connector writes exactly the signals bound to it (design 14 §1.3, decision
26): an ``acquisition.bound_to`` edge from a signal of the connector's own
instance to a data point of the connector's own catalogue, sealed by the door
(``revision`` = ``authorized_revision``, 14 §2.1), effective (20 §1.2), with
the metric topic the broker gives for the signal (13 §3.3). The broker's door
decides the same at ingest; this is the connector's own check, so a binding
the door would refuse is not read for and its samples are never sent.

The Python twin of ``connector-go/graphbind``; both run the same vectors
(``binding-guard.json``, written from the design text before the code).
``acquisition`` is a PREKIT NodeSet: this module is part of the optional
extra, never of chaski's core.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

BOUND_TO = "acquisition.bound_to"

BOUND = "bound"
UNSEALED = "unsealed"
NOT_EFFECTIVE = "not_effective"
FOREIGN_DATA_POINT = "foreign_data_point"
FOREIGN_OWNER = "foreign_owner"
WRONG_EDGE_TYPE = "wrong_edge_type"
NOT_A_SIGNAL = "not_a_signal"
SIGNAL_MISSING = "signal_missing"
NO_METRIC_TOPIC = "no_metric_topic"
METRIC_TOPIC_MISMATCH = "metric_topic_mismatch"
AMBIGUOUS = "ambiguous"
UNPUBLISHED = "unpublished"

SEND, DROP, HOLD = "send", "drop", "hold"


def _newer(v: Mapping[str, Any], o: Mapping[str, Any]) -> bool:
    """By the owner's (gen, seq) (B63); hn breaks a tie."""
    a = (int(v.get("gen", 0)), int(v.get("seq", 0)), int(v.get("hn", 0)))
    b = (int(o.get("gen", 0)), int(o.get("seq", 0)), int(o.get("hn", 0)))
    return a > b


@dataclass(frozen=True)
class Self:
    """Where the connector runs."""

    instance: str
    connector: str = ""
    catalogue: str = ""


@dataclass(frozen=True)
class Binding:
    edge: str
    signal: str
    data_point: str
    metric_topic: str
    precision: int | None = None
    properties: Mapping[str, Any] = field(default_factory=dict)


@dataclass
class Result:
    bound: list[Binding]
    refused: dict[str, str]


def evaluate(
    self_: Self,
    *,
    data_points: Iterable[str],
    signal_types: Iterable[str],
    metric_root: str,
    edges: Iterable[Mapping[str, Any]],
    nodes: Iterable[Mapping[str, Any]],
) -> Result:
    """Decide every edge: one code per edge, in the order of the checks;
    edges that pass every check but share a data point or a signal are all
    refused as ``ambiguous``."""
    dps, sig_types = set(data_points), set(signal_types)
    by_node: dict[str, Mapping[str, Any]] = {}
    for n in nodes:
        cur = by_node.get(n["id"])
        if cur is None or _newer(n.get("version", {}), cur.get("version", {})):
            by_node[n["id"]] = n
    by_edge: dict[str, Mapping[str, Any]] = {}
    for e in edges:
        cur = by_edge.get(e["id"])
        if cur is None or _newer(e.get("version", {}), cur.get("version", {})):
            by_edge[e["id"]] = e
    refused: dict[str, str] = {}
    candidates: list[Binding] = []
    for e in by_edge.values():
        b, code = _check(self_, dps, sig_types, metric_root, e, by_node)
        if b is None:
            refused[e["id"]] = code
        else:
            candidates.append(b)
    per_dp: dict[str, int] = {}
    per_sig: dict[str, int] = {}
    for b in candidates:
        per_dp[b.data_point] = per_dp.get(b.data_point, 0) + 1
        per_sig[b.signal] = per_sig.get(b.signal, 0) + 1
    bound = []
    for b in candidates:
        if per_dp[b.data_point] > 1 or per_sig[b.signal] > 1:
            refused[b.edge] = AMBIGUOUS
        else:
            bound.append(b)
    bound.sort(key=lambda b: b.edge)
    return Result(bound=bound, refused=refused)


def _check(
    self_: Self,
    dps: set[str],
    sig_types: set[str],
    root: str,
    e: Mapping[str, Any],
    nodes: Mapping[str, Mapping[str, Any]],
) -> tuple[Binding | None, str]:
    if e.get("type") != BOUND_TO:
        return None, WRONG_EDGE_TYPE
    if e.get("to") not in dps:
        return None, FOREIGN_DATA_POINT
    if not self_.instance or e.get("owned_by") != self_.instance:
        return None, FOREIGN_OWNER
    sig = nodes.get(e.get("from", ""))
    if sig is None:
        return None, SIGNAL_MISSING
    if sig.get("owned_by") != self_.instance:
        return None, FOREIGN_OWNER
    if sig.get("type") not in sig_types:
        return None, NOT_A_SIGNAL
    if not _effective(e) or sig.get("deleted") is not None:
        return None, NOT_EFFECTIVE
    props = e.get("properties") or {}
    if not _sealed(props):
        return None, UNSEALED
    topic = sig.get("metric_topic") or ""
    if not topic:
        return None, NO_METRIC_TOPIC
    if not _own_metric_topic(topic, root, self_.instance):
        return None, METRIC_TOPIC_MISMATCH
    if props.get("is_published") is False:
        return None, UNPUBLISHED
    return (
        Binding(
            edge=e["id"],
            signal=sig["id"],
            data_point=e["to"],
            metric_topic=topic,
            precision=_precision(sig.get("properties") or {}),
            properties=dict(props),
        ),
        "",
    )


def _effective(e: Mapping[str, Any]) -> bool:
    if e.get("effective") is False:
        return False
    ends = e.get("ends") or {}
    for end in (ends.get("from"), ends.get("to")):
        if isinstance(end, Mapping) and (end.get("known") is False or end.get("purged")):
            return False
    return True


def _integer(v: Any) -> int | None:
    if isinstance(v, bool):
        return None
    if isinstance(v, int):
        return v if v >= 0 else None
    if isinstance(v, float):
        if math.isinf(v) or v != math.trunc(v) or v < 0 or v > 2**53:
            return None
        return int(v)
    return None


def _sealed(p: Mapping[str, Any]) -> bool:
    """Both fields present, integers, equal (14 §2.1 Siegel Nr. 1, 6)."""
    r, a = _integer(p.get("revision")), _integer(p.get("authorized_revision"))
    return r is not None and a is not None and r == a


def _precision(p: Mapping[str, Any]) -> int | None:
    v = _integer(p.get("precision"))
    return v if v is not None and v <= 15 else None


def _own_metric_topic(topic: str, root: str, instance: str) -> bool:
    """``<root>_Metric/<instance>/<at least one level>``, no empty level, no
    wildcard."""
    prefix = f"{root}_Metric/{instance}/"
    if not topic.startswith(prefix):
        return False
    rest = topic[len(prefix) :]
    if not rest:
        return False
    return all(lvl and "#" not in lvl and "+" not in lvl for lvl in rest.split("/"))


class Guard:
    """Answers, at the moment of sending, whether a sample may go out."""

    def __init__(self, bound: Iterable[Binding] = ()) -> None:
        self._by_signal = {b.signal: b.metric_topic for b in bound}

    def check(self, signal: str, fresh: bool) -> tuple[str, str]:
        """``(decision, topic)``. Hold while the list is not fresh (read after
        the last outage); else send only a sample of a signal bound now, to
        the topic of its binding: the signal decides, not the topic the
        sample was queued with (13 §3.3). The topic is ``""`` unless the
        decision is ``send``."""
        if not fresh:
            return HOLD, ""
        topic = self._by_signal.get(signal) if signal else None
        if topic:
            return SEND, topic
        return DROP, ""
