"""chaski's reader of the graph read contract, bound only to the broker's
contracts and the shared package (B51, B60).

* :mod:`chaski.graph.nodeset`: the shared NodeSets and the shared core of
  the read contract, shipped with chaski, with their hashes.
* :mod:`chaski.graph.canonical`: canonical record bytes (RFC 8785).
* :mod:`chaski.graph.feed`: the reader of snapshot and change stream.
* :mod:`chaski.graph.follow`: drives the reader against a broker door.
* :mod:`chaski.graph.client`: the broker door's graph routes.
* :mod:`chaski.graph.paths`: path answers.

Nothing here names a product. A product's extensions are read by a profile
(for PREKIT: :mod:`chaski.prekit`, an optional extra).
"""

from .canonical import canonical
from .client import GRAPH_CONTRACT, GraphContractMismatch, GraphDoor, GraphError
from .feed import CORE, FeedState, Profile
from .follow import FeedStopped, Follower
from .paths import paths

__all__ = [
    "CORE",
    "GRAPH_CONTRACT",
    "FeedState",
    "FeedStopped",
    "Follower",
    "GraphContractMismatch",
    "GraphDoor",
    "GraphError",
    "Profile",
    "canonical",
    "paths",
]
