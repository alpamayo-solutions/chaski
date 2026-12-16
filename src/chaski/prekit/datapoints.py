"""A service's catalogue as PREKIT data points (15 A7, D8; 13 §1).

On PREKIT's graph model the ``_DataTags`` record keeps its topic and fields
but loses its tag list (``data_tags``): each tag is a data point of its own, an
``acquisition.data_point`` node at
``_DataPoint/{owner}/{mount…}/{catalogue}/_points/{id}``, listed by the
catalogue. A data point carries exactly what the migration writes for a tag
(mapping ``_DataTags``): ``unique_name`` and ``display_name`` = the tag's
name, ``address`` = its source, ``is_readable``, ``is_writable``,
``data_type``, ``hints`` = ``meta``, and ``is_stale`` as running state.

The publisher must write the same values the migration wrote: a change of
``address``, ``data_type``, ``is_readable`` or ``is_writable`` counts the
revision up on every binding of the point and leaves it unsealed until it is
sealed again (14 §2.1 Nr. 2), so a value that differs only in form would
unseal a plant. The Python twin of ``connector-go/runtime/datapoints.go``.

``acquisition`` is a PREKIT NodeSet: this lives in the optional extra.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Iterable, Mapping
from typing import Any

from colca_data_contracts.payload import DataTag, DataTags

DATA_POINT_TYPE = "acquisition.data_point"
#: The fields whose change unseals every binding of the point (14 §2.1 Nr. 2).
SEALED_FIELDS = ("address", "data_type", "is_readable", "is_writable")


def _tag_dict(tag: DataTag | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(tag, Mapping):
        return dict(tag)
    return dataclasses.asdict(tag)


def point_of(tag: DataTag | Mapping[str, Any]) -> dict[str, Any]:
    """The ``_DataPoint`` record of one tag."""
    t = _tag_dict(tag)
    meta = t.get("meta")
    return {
        "id": t["id"],
        "type": DATA_POINT_TYPE,
        "unique_name": t.get("name") or "",
        "display_name": t.get("name") or "",
        "properties": {
            "address": t.get("source") or "",
            "is_readable": bool(t.get("is_readable")),
            "is_writable": bool(t.get("is_writable")),
            "data_type": t.get("data_type"),
            "hints": dict(meta) if isinstance(meta, Mapping) else {},
        },
        "is_stale": bool(t.get("is_stale")),
    }


def tag_of(point: Mapping[str, Any]) -> dict[str, Any]:
    """The tag a ``_DataPoint`` record stands for (the reverse of
    :func:`point_of`)."""
    p = point.get("properties") or {}
    hints = p.get("hints")
    return {
        "id": point["id"],
        "name": point.get("unique_name"),
        "source": p.get("address"),
        "is_readable": bool(p.get("is_readable")),
        "is_writable": bool(p.get("is_writable")),
        "data_type": p.get("data_type"),
        "is_stale": bool(point.get("is_stale")),
        "meta": dict(hints) if isinstance(hints, Mapping) else {},
    }


def points(catalogue: DataTags | Mapping[str, Any]) -> list[dict[str, Any]]:
    """The catalogue's data points in id order."""
    body = _tag_dict(catalogue)
    tags = body.get("data_tags") or body.get("tags") or []
    return sorted((point_of(t) for t in tags), key=lambda p: p["id"])


def record(catalogue: DataTags | Mapping[str, Any]) -> dict[str, Any]:
    """The ``_DataTags`` record as published on the graph model: without
    its tag list."""
    out = _tag_dict(catalogue)
    out.pop("data_tags", None)
    out.pop("tags", None)
    return out


def topic(root: str, node: str, context: Iterable[str], point_id: str) -> str:
    """``<root>_DataPoint/<node>/<mount…>/<catalogue>/_points/<id>``;
    ``context`` is the catalogue's place (its mount and its name)."""
    parts = [p for p in context if p]
    return f"{root}_DataPoint/{node}/" + "/".join([*parts, "_points", point_id])


def digest(point: Mapping[str, Any]) -> str:
    """What the republish guard compares: a point is due when the node does
    not hold exactly this."""
    return json.dumps(point, sort_keys=True, separators=(",", ":"))


def due(current: Iterable[Mapping[str, Any]], held: Mapping[str, str]) -> list[dict[str, Any]]:
    """The points of ``current`` the node does not hold as they are now
    (``held``: id -> :func:`digest`)."""
    return [dict(p) for p in current if held.get(p["id"]) != digest(p)]


def unsealing(old: Mapping[str, Any], new: Mapping[str, Any]) -> list[str]:
    """The fields whose change unseals the point's bindings."""
    a, b = old.get("properties") or {}, new.get("properties") or {}
    return [f for f in SEALED_FIELDS if a.get(f) != b.get(f)]
