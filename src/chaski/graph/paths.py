"""Path answers of the shared core (format ``read/1``, ``shared/read/README.md``).

The path route answers the shortest paths between two nodes and up to two
alternatives that are as long or exactly one step longer and follow another
type sequence. :func:`paths` computes that answer over a small graph a caller
holds (a mirror from the stream, a test world); a broker computes the same
over its store. Both must agree, which the path vectors of the shared package
(``shared/read/vectors/``) hold.

Edges are walked in both directions; ``sequence`` names each step as the edge
type followed by ``>`` (along the edge) or ``<`` (against it). Exhaustive:
meant for graphs of a mirror's size, not for a whole plant.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any


def paths(graph: Mapping[str, Any], query: Mapping[str, Any]) -> dict[str, Any]:
    """``{hops, paths}`` for ``query`` (``from``, ``to``, ``max_hops`` default
    4, ``alternatives`` default 2) over ``graph`` (``edges``: ``id``,
    ``type``, ``from``, ``to``). Without a path: ``{"paths": []}``."""
    adj: dict[str, list[tuple[str, Mapping[str, Any], str]]] = {}
    for e in _edges(graph):
        adj.setdefault(e["from"], []).append((e["to"], e, ">"))
        adj.setdefault(e["to"], []).append((e["from"], e, "<"))
    src, dst = query["from"], query["to"]
    max_hops = int(query.get("max_hops", 4))
    alternatives = int(query.get("alternatives", 2))
    found: list[tuple[int, list[str], list[str], str]] = []

    def walk(at: str, nodes: list[str], edges: list[Mapping[str, Any]], seq: list[str]) -> None:
        if at == dst and edges:
            found.append((len(edges), list(nodes), [e["id"] for e in edges], " ".join(seq)))
            return
        if len(edges) == max_hops:
            return
        for nxt, e, direction in adj.get(at, []):
            if nxt in nodes:
                continue
            walk(nxt, [*nodes, nxt], [*edges, e], [*seq, e["type"] + direction])

    walk(src, [src], [], [])
    if not found:
        return {"paths": []}
    k = min(f[0] for f in found)
    limit = k + 1 if alternatives > 0 else k
    candidates = sorted((f for f in found if f[0] <= limit), key=lambda f: (f[0], f[1], f[2]))
    out: list[dict[str, Any]] = []
    sequences: set[str] = set()
    for hops, nodes, edge_ids, seq in candidates:
        if seq in sequences:
            continue
        sequences.add(seq)
        out.append({"hops": hops, "sequence": seq, "nodes": nodes, "edges": edge_ids})
        if len(out) == 1 + alternatives:
            break
    return {"hops": k, "paths": out}


def _edges(graph: Mapping[str, Any]) -> Iterable[Mapping[str, Any]]:
    edges = graph.get("edges", [])
    return edges.values() if isinstance(edges, Mapping) else edges
