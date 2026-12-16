"""The shared package: the neutral NodeSets and the shared core of the read
contract, shipped inside chaski (``chaski/graph/shared/``).

The files are copies, byte for byte, of the shared package (``prekit-shared-
nodesets`` with ``core`` and ``isa95``, ``shared-feed`` and ``shared-read``).
They depend on no product: chaski reads them without PREKIT (B51). Each
manifest names a hash per file; :func:`verify` checks every one, so a copy
that drifted from its package is found at test time, not in a plant.

A NodeSet is named in its manifest by its *document hash* (NodeSet spec
section 15, NS-160 to NS-163): the SHA-256 of the canonical form, which drops
members at their default value, sorts the set-valued arrays and writes the
result as RFC 8785 bytes. Two documents that differ only in such things have
the same hash. The other files are named by the SHA-256 of their bytes.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
from functools import cache
from importlib import resources
from typing import Any

from .canonical import canonical

#: The packages shipped under ``shared/``, by manifest path.
MANIFESTS = ("MANIFEST.json", "feed/MANIFEST.json", "read/MANIFEST.json")

_SETS_BY_KEY = ("traits", "domains", "node_types", "edge_types", "hierarchies", "views")
_SORTED_VALUES = ("from_types", "to_types", "traits", "roots", "node_types")


def _root() -> Any:
    return resources.files("chaski.graph").joinpath("shared")


def read_bytes(path: str) -> bytes:
    """The bytes of one file of the shared package (``core.json``,
    ``feed/README.md``, ...)."""
    node = _root()
    for part in path.split("/"):
        node = node.joinpath(part)
    return node.read_bytes()


def read_json(path: str) -> Any:
    return json.loads(read_bytes(path))


def nodeset(key: str) -> dict[str, Any]:
    """A shared NodeSet by key (``core``, ``isa95``), as its document (a
    fresh copy; the cached one stays untouched). Raises :class:`KeyError`
    for a NodeSet the shared package does not ship: a product's own NodeSets
    are not part of chaski."""
    return copy.deepcopy(_nodeset(key))


@cache
def _nodeset(key: str) -> dict[str, Any]:
    for name, entry in read_json("MANIFEST.json")["files"].items():
        if entry["nodeset"] == key:
            doc: dict[str, Any] = read_json(name)
            return doc
    raise KeyError(f"NodeSet {key!r} is not in the shared package")


def shared_types() -> dict[str, dict[str, Any]]:
    """Every node and edge type of the shared NodeSets, by key, with
    ``extends`` folded to a list of its ancestors (``ancestors``)."""
    types: dict[str, dict[str, Any]] = {}
    for entry in read_json("MANIFEST.json")["files"].values():
        doc = _nodeset(entry["nodeset"])
        for kind in ("node_types", "edge_types"):
            for t in doc.get(kind, []):
                types[t["key"]] = {**copy.deepcopy(t), "kind": kind[:-6]}
    for key, t in types.items():
        chain, seen, cur = [], {key}, t.get("extends")
        while isinstance(cur, str) and cur not in seen:
            chain.append(cur)
            seen.add(cur)
            cur = types.get(cur, {}).get("extends")
        t["ancestors"] = chain
    return types


def is_a(type_key: str, ancestor: str, types: dict[str, dict[str, Any]] | None = None) -> bool:
    """Whether ``type_key`` is ``ancestor`` or extends it in the shared
    NodeSets. A type outside them (a product's) is only itself: ask the
    instance's register (``/graph/schema``) for its ancestors."""
    if type_key == ancestor:
        return True
    t = (types if types is not None else shared_types()).get(type_key)
    return bool(t) and ancestor in t["ancestors"]


# -- canonical form and document hash (NS-160 to NS-163) ------------------


def _full(v: str) -> str:
    parts = v.split(".")
    while len(parts) < 3:
        parts.append("0")
    return ".".join(parts)


def _range(r: str) -> str:
    out = []
    for c in r.split(","):
        c = c.strip()
        m = re.match(r"^(>=|<=|>|<|=|~|\^)?\s*([0-9][0-9.]*)$", c)
        if not m:
            raise ValueError(f"range {r!r}: cannot canonicalize {c!r}")
        out.append((m.group(1) or "") + _full(m.group(2)))
    return ",".join(out)


def _prop(p: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, v in p.items():
        if (k in ("required", "indexed") and v is False) or (k == "history" and v is True):
            continue
        if isinstance(v, list) and not v:
            continue
        out[k] = v
    return out


_ELEMENT_DEFAULTS: dict[str, Any] = {
    "access": "none",
    "acyclic": False,
    "namespace": False,
    "flow": "up",
    "held_by": "from",
}


def _element(x: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, v in x.items():
        if k == "properties":
            v = [_prop(p) for p in v]
        elif k in _SORTED_VALUES:
            v = sorted(v)
        elif k == "unique_on":
            if sorted(v) == ["from", "to"]:
                continue
            v = sorted(v)
        elif k == "pairs":
            v = sorted(v, key=lambda p: (p[0], p[1]))
        elif k in _ELEMENT_DEFAULTS and v == _ELEMENT_DEFAULTS[k]:
            continue
        elif k == "access_levels":
            if v == ["read"]:
                continue
            v = sorted(v)
        if isinstance(v, list) and not v:
            continue
        out[k] = v
    return out


def canonical_value(doc: dict[str, Any]) -> dict[str, Any]:
    """NS-160: the document without members at their defaults, set-valued
    arrays sorted, ``requires`` ranges with full versions."""
    out: dict[str, Any] = {}
    for k, v in doc.items():
        if k == "requires":
            if not v:
                continue
            v = {n: _range(r) for n, r in v.items()}
        elif k in _SETS_BY_KEY:
            v = sorted((_element(x) for x in v), key=lambda x: x["key"])
        elif k == "extends":
            v = sorted((_element(x) for x in v), key=lambda x: x["type"])
        if isinstance(v, list) and not v:
            continue
        out[k] = v
    return out


def document_hash(doc: dict[str, Any]) -> str:
    """NS-163: ``sha256:`` and the hex SHA-256 of the canonical bytes."""
    return "sha256:" + hashlib.sha256(canonical(canonical_value(doc))).hexdigest()


def verify() -> list[str]:
    """Every difference between the shipped files and their manifests; empty
    when the copy is whole."""
    problems: list[str] = []
    for manifest_path in MANIFESTS:
        base = manifest_path.rsplit("/", 1)[0] + "/" if "/" in manifest_path else ""
        manifest = read_json(manifest_path)
        for name, entry in manifest["files"].items():
            path = base + name
            try:
                data = read_bytes(path)
            except (FileNotFoundError, OSError):
                problems.append(f"{path}: missing")
                continue
            if "nodeset" in entry:
                got = document_hash(json.loads(data))
                if got != entry["hash"]:
                    problems.append(f"{path}: document hash {got}, manifest {entry['hash']}")
            else:
                got = hashlib.sha256(data).hexdigest()
                if got != entry["sha256"]:
                    problems.append(f"{path}: sha256 {got}, manifest {entry['sha256']}")
    return problems
