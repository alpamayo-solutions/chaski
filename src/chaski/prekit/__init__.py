"""PREKIT on top of chaski: an optional extra (``pip install chaski[prekit]``).

chaski's core reads only the broker's contracts and the shared package (B51,
B60). What needs PREKIT's own NodeSets or services lives here:

* :class:`PrekitProfile`: the PREKIT profile of the change stream (place
  rows, ``prekit.swept``, ``prekit.handed_over``, domains after
  ``403 rights_changed``).
* :mod:`chaski.prekit.bind`: which bindings a connector writes for
  (``acquisition.bound_to``, seals, metric topics).
* :mod:`chaski.prekit.datapoints`: a catalogue as ``_DataPoint`` records.
* :mod:`chaski.prekit.replay_done`: the replay done message
  ``$prekit/replay/{client-id}`` of a PREKIT broker.

Nothing in :mod:`chaski` imports this package.
"""

from .profile import HANDED_OVER, PLACED, PLACEMENT, RESTAMPED, SWEPT, PrekitProfile
from .replay_done import Done, ReplayDone, ReplayTruncated

__all__ = [
    "HANDED_OVER",
    "PLACED",
    "PLACEMENT",
    "RESTAMPED",
    "SWEPT",
    "Done",
    "PrekitProfile",
    "ReplayDone",
    "ReplayTruncated",
]
