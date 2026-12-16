"""Contract test of the replay done message ``$prekit/replay/{client-id}``.

Decision (offen-41-aus-15 Nr. 5): the wait belongs in chaski's core only if a
broker without PREKIT services sends the message. It does not (today's colcad
has no retained replay from a store; the message comes with PREKIT's broker,
package retainreplay), so the wait lives in the extra and the core never
relies on it. Both halves are held here: the extra reads the message as
PREKIT's broker writes it, and no core module waits for it.
"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path

import pytest

from chaski.prekit.replay_done import DONE_PREFIX, SNAPSHOT_USE, Done, ReplayDone, ReplayTruncated, done_topic

SRC = Path(__file__).parent.parent / "src" / "chaski"

#: As PREKIT's broker marshals it (retainreplay donePayload).
COMPLETE = {"filter": "prekit/v1/_Signal/N1/#", "count": 491, "ms": 812, "truncated": False}
TRUNCATED = {
    "filter": "prekit/v1/_Signal/N1/#",
    "count": 12,
    "ms": 30,
    "truncated": True,
    "use": "/graph/feed/snapshot",
}


class Client:
    def __init__(self):
        self.subscribed, self.callbacks = [], {}

    def subscribe(self, topic, qos=0):
        self.subscribed.append((topic, qos))

    def message_callback_add(self, topic, cb):
        self.callbacks[topic] = cb


class Msg:
    def __init__(self, payload):
        self.payload = json.dumps(payload).encode()


def test_the_done_topic_is_the_brokers():
    assert DONE_PREFIX == "$prekit/replay/"
    assert SNAPSHOT_USE == "/graph/feed/snapshot"
    assert done_topic("svc-1") == "$prekit/replay/svc-1"
    for bad in ("", "a/b", "a#", "a+"):
        with pytest.raises(ValueError):
            done_topic(bad)


def test_attach_subscribes_the_done_topic_with_qos_1():
    client, rd = Client(), ReplayDone("svc-1")
    rd.attach(client)
    assert client.subscribed == [("$prekit/replay/svc-1", 1)]
    t = rd.expect(COMPLETE["filter"])
    client.callbacks["$prekit/replay/svc-1"](client, None, Msg(COMPLETE))
    assert rd.wait(t) == Done(COMPLETE["filter"], 491, 812, False)


def test_a_truncated_replay_names_the_snapshot():
    rd = ReplayDone("svc-1")
    t = rd.expect(TRUNCATED["filter"])
    rd.received(json.dumps(TRUNCATED))
    with pytest.raises(ReplayTruncated) as err:
        rd.wait(t)
    assert err.value.use == "/graph/feed/snapshot" and err.value.done.count == 12


def test_two_subscriptions_of_one_filter_wait_for_their_own_message():
    rd = ReplayDone("svc-1")
    first, second = rd.expect("f"), rd.expect("f")
    rd.received({"filter": "f", "count": 1, "ms": 1, "truncated": False})
    assert rd.poll(first) is not None and rd.poll(second) is None
    rd.received({"filter": "f", "count": 2, "ms": 1, "truncated": False})
    assert rd.wait(second).count == 2


def test_a_message_for_no_expected_filter_is_kept_apart():
    rd = ReplayDone("svc-1")
    rd.received({"filter": "other", "count": 0, "ms": 0, "truncated": False})
    assert [d.filter for d in rd.unexpected] == ["other"]
    assert rd.received(b"not json") is None
    assert rd.received({"count": 1}) is None


def test_no_time_window_stands_in_for_the_message():
    # B4: a quiet period says nothing; only stop or an explicit guard ends the wait.
    rd = ReplayDone("svc-1")
    t = rd.expect("f")
    stop = threading.Event()
    threading.Timer(0.3, stop.set).start()
    started = time.monotonic()
    with pytest.raises(InterruptedError):
        rd.wait(t, stop=stop)
    assert time.monotonic() - started >= 0.25
    with pytest.raises(TimeoutError):
        rd.wait(t, timeout=0.05)


def test_a_message_arriving_later_ends_the_wait():
    rd = ReplayDone("svc-1")
    t = rd.expect("f")
    threading.Timer(0.1, rd.received, args=({"filter": "f", "count": 3, "ms": 9, "truncated": False},)).start()
    assert rd.wait(t, timeout=5).count == 3


def test_no_core_module_waits_for_the_done_message():
    offenders = []
    for path in SRC.rglob("*.py"):
        if "prekit" in path.relative_to(SRC).parts:
            continue
        text = path.read_text("utf-8")
        if "$prekit/replay" in text or "replay_done" in text:
            offenders.append(str(path.relative_to(SRC)))
    assert offenders == []
