"""Tests for chaski.dataops.watch: the `@on_constant`/`@on_signal` dispatch.

A real `franzmq.Client` plays the MQTT side — subscribing and delivering a
message through it, rather than a hand-rolled stand-in, is what proves the
tombstone case actually decodes to `None` instead of crashing the client
(the gap `chaski.service.tolerate_undecodable` exists for).
"""

from __future__ import annotations

import asyncio
import time

import colca_data_contracts  # noqa: F401 - installs the UNS "prefix=colca" patch
import franzmq
import pytest
from colca_data_contracts.payload import Constant, ConstantDataType
from colca_data_contracts.payload import Signal as SignalRecord
from dataops_fakes import FakeDoor, FakeRuntime, run_async
from paho.mqtt.client import MQTTMessage

from chaski.dataops import watch
from chaski.dataops.base import Producer
from chaski.dataops.triggers import on_constant, on_signal
from chaski.door import KvEntry
from chaski.service import tolerate_undecodable

NODE_ID = "n-1"


@pytest.fixture(autouse=True)
def _isolate_registry():
    saved = dict(Producer._registry)
    yield
    Producer._registry.clear()
    Producer._registry.update(saved)


class Watcher(Producer):
    """Declares both kinds of trigger, stacked once each, so `gather_triggers`
    has something real to walk."""

    name = "watcher"
    system_element_name = "SE-Watch"

    def __init__(self) -> None:
        super().__init__()
        self.constants: list[Constant | None] = []
        self.signals: list[SignalRecord | None] = []
        self.catalog: list[Constant | None] = []

    @on_constant("line1/operator/setpoint")
    async def on_setpoint(self, constant: Constant | None) -> None:
        self.constants.append(constant)

    @on_constant("catalog/#")
    async def on_catalog(self, constant: Constant | None) -> None:
        self.catalog.append(constant)

    @on_signal("line1/temperature")
    async def on_temperature(self, signal: SignalRecord | None) -> None:
        self.signals.append(signal)


CATALOG_PATH = "catalog/products/sku-1"


def _entry(path: str, *, contract: str = "_Constant", node_id: str = NODE_ID) -> KvEntry:
    return KvEntry(
        path=path, node_id=node_id, topic=f"colca/v1/{contract}/{node_id}/{path}", payload={}, ts=0.0, offset=1
    )


def _attach(*, door=None):
    door = door or FakeDoor([_entry(CATALOG_PATH)])
    return Watcher().attach(FakeRuntime(door, buffer=None)), door


# ─── gather_triggers ─────────────────────────────────────────────────────


def test_gather_triggers_splits_constants_from_signals():
    instance, _door = _attach()
    constant_triggers, signal_triggers = watch.gather_triggers([instance])

    assert {p for p, _h in constant_triggers} == {"line1/operator/setpoint", "catalog/#"}
    assert [p for p, _h in signal_triggers] == ["line1/temperature"]
    # Bound to the instance, not the class — calling it needs no self= argument.
    (_path, handler) = signal_triggers[0]
    assert handler.__self__ is instance


def test_gather_triggers_is_empty_for_a_producer_with_neither_trigger():
    from chaski.dataops.triggers import every

    class TickOnly(Producer):
        name = "tick_only_watch_test"
        system_element_name = "SE-1"

        @every("10s")
        async def tick(self) -> None:
            pass

    inst = TickOnly().attach(FakeRuntime(FakeDoor(), buffer=None))
    constant_triggers, signal_triggers = watch.gather_triggers([inst])
    assert constant_triggers == []
    assert signal_triggers == []


# ─── start(): subscribing ────────────────────────────────────────────────


def test_start_is_a_noop_with_no_triggers():
    client = franzmq.Client(client_id="watch-noop")
    n = watch.start(client, NODE_ID, FakeDoor(), asyncio.new_event_loop(), [], [])
    assert n == 0
    assert client.subscribed_topics == set()


def test_start_subscribes_one_topic_per_declared_path_scoped_to_the_node():
    instance, door = _attach()
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id="watch-subscribe")
    loop = asyncio.new_event_loop()

    n = watch.start(client, NODE_ID, door, loop, constant_triggers, signal_triggers)

    assert n == 3
    # The pattern catalog/# is resolved to the paths it matches now (Z3: no
    # +/# filter over MQTT).
    assert client.subscribed_topics == {
        f"colca/v1/_Constant/{NODE_ID}/line1/operator/setpoint",
        f"colca/v1/_Constant/{NODE_ID}/{CATALOG_PATH}",
        f"colca/v1/_Signal/{NODE_ID}/line1/temperature",
    }


# ─── dispatch: decode, tombstones, matching, locking, pinning ──────────────


def _deliver(client: franzmq.Client, topic: str, payload: bytes) -> None:
    message = MQTTMessage(mid=1, topic=topic.encode())
    message.payload = payload
    client._handle_on_message(message)


@run_async
async def test_a_write_reaches_the_matching_handler_decoded():
    instance, door = _attach()
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id="watch-decode")
    loop = asyncio.get_running_loop()
    watch.start(client, NODE_ID, door, loop, constant_triggers, signal_triggers)

    payload = Constant(id="c-1", name="setpoint", data_type=ConstantDataType.FLOAT64, value=88.0).encode()
    _deliver(client, f"colca/v1/_Constant/{NODE_ID}/line1/operator/setpoint", payload)
    await asyncio.sleep(0.05)

    assert len(instance.constants) == 1
    assert instance.constants[0].value == 88.0
    assert instance.catalog == [], "a different declared path must not also fire"


@run_async
async def test_a_tombstone_is_delivered_as_none_not_a_crash():
    instance, door = _attach()
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id="watch-tombstone")
    tolerate_undecodable(client)  # what Service does before its loop starts
    loop = asyncio.get_running_loop()
    watch.start(client, NODE_ID, door, loop, constant_triggers, signal_triggers)

    # An empty retained payload: the documented wire tombstone for "this
    # record was retired" — franzmq's own typed decode was not written to
    # expect it (chaski.service.tolerate_undecodable's own gap).
    _deliver(client, f"colca/v1/_Constant/{NODE_ID}/line1/operator/setpoint", b"")
    await asyncio.sleep(0.05)

    assert instance.constants == [None]


@run_async
async def test_a_multi_level_wildcard_matches_everything_under_it():
    instance, door = _attach()
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id="watch-wildcard")
    loop = asyncio.get_running_loop()
    watch.start(client, NODE_ID, door, loop, constant_triggers, signal_triggers)

    payload = Constant(id="c-2", name="widthMm", data_type=ConstantDataType.FLOAT64, value=1250.0).encode()
    _deliver(client, f"colca/v1/_Constant/{NODE_ID}/catalog/products/sku-1", payload)
    await asyncio.sleep(0.05)

    assert len(instance.catalog) == 1
    assert instance.catalog[0].value == 1250.0
    assert instance.constants == [], "the exact-path trigger must not also fire on a different path"


@run_async
async def test_on_signal_decodes_the_signal_contract():
    instance, door = _attach()
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id="watch-signal")
    loop = asyncio.get_running_loop()
    watch.start(client, NODE_ID, door, loop, constant_triggers, signal_triggers)

    payload = SignalRecord(id="sig-9", name="temperature").encode()
    _deliver(client, f"colca/v1/_Signal/{NODE_ID}/line1/temperature", payload)
    await asyncio.sleep(0.05)

    assert instance.signals == [SignalRecord(id="sig-9", name="temperature")]


@run_async
async def test_dispatch_pins_one_kv_snapshot_per_message():
    """A handler that resolves several output bindings costs one KV read,
    not one per resolution — the same guarantee build_dispatch's own
    resolve.one_pass gives @on_metric."""

    class MultiPublish(Producer):
        name = "multi_publish"
        system_element_name = "SE-Multi"

        def __init__(self) -> None:
            super().__init__()
            self.kv_calls_seen: list[int] = []

        @on_constant("line1/operator/setpoint")
        async def on_setpoint(self, constant) -> None:
            from chaski.dataops import resolve as resolve_module

            door = self.runtime.door
            # Several lookups inside one handler call share the pinned pass.
            resolve_module.resolve_signal(door, "a")
            resolve_module.resolve_signal(door, "b")
            self.kv_calls_seen.append(door.kv_calls)

    door = FakeDoor()
    instance = MultiPublish().attach(FakeRuntime(door, buffer=None))
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id="watch-onepass")
    loop = asyncio.get_running_loop()
    watch.start(client, NODE_ID, door, loop, constant_triggers, signal_triggers)

    payload = Constant(id="c-3", name="setpoint", data_type=ConstantDataType.FLOAT64, value=1.0).encode()
    _deliver(client, f"colca/v1/_Constant/{NODE_ID}/line1/operator/setpoint", payload)
    await asyncio.sleep(0.05)

    assert door.kv_calls == 1, "two resolve_signal() calls inside one handler must share one pinned KV read"
    assert instance.kv_calls_seen == [1]


class Resolving(Producer):
    """Resolves a signal on every setpoint, or not at all with ``resolves=False``."""

    name = "resolving"
    system_element_name = "SE-Resolving"

    def __init__(self, *, resolves: bool = True) -> None:
        super().__init__()
        self.resolves = resolves
        self.seen = 0

    @on_constant("line1/operator/setpoint")
    async def on_setpoint(self, constant) -> None:
        from chaski.dataops import resolve as resolve_module

        if self.resolves:
            resolve_module.resolve_signal(self.runtime.door, "a")
        self.seen += 1


async def _burst(instance: Producer, door: FakeDoor, count: int, client_id: str) -> None:
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id=client_id)
    watch.start(client, NODE_ID, door, asyncio.get_running_loop(), constant_triggers, signal_triggers)
    payload = Constant(id="c-5", name="setpoint", data_type=ConstantDataType.FLOAT64, value=1.0).encode()
    # Delivered back to back, before the loop runs any of them: one burst.
    for _ in range(count):
        _deliver(client, f"colca/v1/_Constant/{NODE_ID}/line1/operator/setpoint", payload)
    await asyncio.sleep(0.05)


@run_async
async def test_a_burst_reads_no_kv_when_no_handler_resolves():
    door = FakeDoor()
    instance = Resolving(resolves=False).attach(FakeRuntime(door, buffer=None))

    await _burst(instance, door, 3, "watch-no-resolve")

    assert instance.seen == 3
    assert door.kv_calls == 0


@run_async
async def test_a_burst_shares_one_kv_read_across_its_messages():
    door = FakeDoor()
    instance = Resolving().attach(FakeRuntime(door, buffer=None))

    await _burst(instance, door, 3, "watch-one-read")

    assert instance.seen == 3
    assert door.kv_calls == 1


@run_async
async def test_a_later_burst_reads_kv_again():
    door = FakeDoor()
    instance = Resolving().attach(FakeRuntime(door, buffer=None))
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id="watch-two-bursts")
    watch.start(client, NODE_ID, door, asyncio.get_running_loop(), constant_triggers, signal_triggers)
    payload = Constant(id="c-6", name="setpoint", data_type=ConstantDataType.FLOAT64, value=1.0).encode()

    for _ in range(2):
        _deliver(client, f"colca/v1/_Constant/{NODE_ID}/line1/operator/setpoint", payload)
        await asyncio.sleep(0.05)

    assert instance.seen == 2
    assert door.kv_calls == 2


@run_async
async def test_handler_exception_is_logged_and_does_not_stop_the_client(caplog):
    class Broken(Producer):
        name = "broken_watch"
        system_element_name = "SE-Broken"

        @on_constant("line1/operator/setpoint")
        async def on_setpoint(self, constant) -> None:
            raise RuntimeError("boom")

    door = FakeDoor()
    instance = Broken().attach(FakeRuntime(door, buffer=None))
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id="watch-broken")
    loop = asyncio.get_running_loop()
    watch.start(client, NODE_ID, door, loop, constant_triggers, signal_triggers)

    payload = Constant(id="c-4", name="setpoint", data_type=ConstantDataType.FLOAT64, value=1.0).encode()
    with caplog.at_level("ERROR", logger="chaski.dataops.watch"):
        _deliver(client, f"colca/v1/_Constant/{NODE_ID}/line1/operator/setpoint", payload)
        await asyncio.sleep(0.05)

    assert any("boom" in r.message or "boom" in str(r.exc_info) for r in caplog.records)


# ─── patterns: resolved to exact paths, never a +/# filter (Z3) ───────────


class _Hints:
    """Stands in for the door's stream hints: ``fire()`` is one hint."""

    def __init__(self):
        self.opened: list[tuple[tuple[str, ...], tuple[str, ...]]] = []
        self.on_change = None
        self.closed = False

    def __call__(self, streams, contracts, on_change):
        self.opened.append((tuple(streams), tuple(contracts)))
        self.on_change = on_change
        return self

    def fire(self):
        self.on_change(())

    def close(self):
        self.closed = True


def _pattern_start(door, client_id="watch-pattern"):
    instance = Watcher().attach(FakeRuntime(door, buffer=None))
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id=client_id)
    hints, watches = _Hints(), []
    watch.start(
        client,
        NODE_ID,
        door,
        asyncio.new_event_loop(),
        constant_triggers,
        signal_triggers,
        watches=watches,
        hints=hints,
    )
    return instance, client, hints, watches


def _filters(client) -> set[str]:
    return {t for t in client.subscribed_topics if "#" in t or "+" in t}


def test_a_pattern_subscribes_no_filter_only_the_paths_it_matches():
    door = FakeDoor(
        [
            _entry("catalog/products/sku-1"),
            _entry("catalog"),  # '#' also matches the parent level
            _entry("catalogue/x"),  # same literal prefix, other level: no match
            _entry("line1/operator/setpoint"),
            _entry("catalog/other-node", node_id="n-2"),
        ]
    )
    _instance, client, hints, watches = _pattern_start(door)
    assert _filters(client) == set()
    assert f"colca/v1/_Constant/{NODE_ID}/catalog/products/sku-1" in client.subscribed_topics
    assert f"colca/v1/_Constant/{NODE_ID}/catalog" in client.subscribed_topics
    assert not any("catalogue" in t or "other-node" in t for t in client.subscribed_topics)
    # one hint subscription for the contract, handed to the service to close
    assert hints.opened == [(watch.RECORD_STREAMS, ("_Constant",))]
    assert watches == [hints]


def test_a_path_that_appears_later_is_subscribed_on_the_next_hint():
    door = FakeDoor([])
    _instance, client, hints, _w = _pattern_start(door, "watch-later")
    before = set(client.subscribed_topics)
    door.entries.append(_entry("catalog/new"))
    hints.fire()
    assert client.subscribed_topics - before == {f"colca/v1/_Constant/{NODE_ID}/catalog/new"}
    assert _filters(client) == set()


def test_a_retired_path_stays_subscribed_for_its_tombstone():
    door = FakeDoor([_entry("catalog/a")])
    _instance, client, hints, _w = _pattern_start(door, "watch-retire")
    door.entries.clear()
    hints.fire()
    assert f"colca/v1/_Constant/{NODE_ID}/catalog/a" in client.subscribed_topics


@run_async
async def test_a_record_at_a_resolved_path_reaches_the_pattern_handler():
    door = FakeDoor([_entry("catalog/products/sku-9")])
    instance = Watcher().attach(FakeRuntime(door, buffer=None))
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    client = franzmq.Client(client_id="watch-pattern-deliver")
    watch.start(client, NODE_ID, door, asyncio.get_running_loop(), constant_triggers, signal_triggers, hints=_Hints())
    payload = Constant(id="c-9", name="w", data_type=ConstantDataType.FLOAT64, value=3.0).encode()
    _deliver(client, f"colca/v1/_Constant/{NODE_ID}/catalog/products/sku-9", payload)
    await asyncio.sleep(0.05)
    assert [c.value for c in instance.catalog] == [3.0]


def test_a_failed_resolve_at_start_waits_for_the_first_hint(caplog):
    class Down(FakeDoor):
        down = True

        def kv(self, prefix="", *, contract=None):
            if self.down:
                raise ConnectionError("door away")
            return super().kv(prefix, contract=contract)

    door = Down([_entry("catalog/x")])
    with caplog.at_level("WARNING", logger="chaski.dataops.watch"):
        _instance, client, hints, _w = _pattern_start(door, "watch-down")
    assert "resolving catalog/# failed" in caplog.text
    door.down = False
    hints.fire()
    assert f"colca/v1/_Constant/{NODE_ID}/catalog/x" in client.subscribed_topics


def test_the_default_hints_are_the_doors_watch_narrowed_to_the_contract():
    door = FakeDoor([_entry(CATALOG_PATH)])
    instance = Watcher().attach(FakeRuntime(door, buffer=None))
    constant_triggers, signal_triggers = watch.gather_triggers([instance])
    watches: list = []
    watch.start(
        franzmq.Client(client_id="watch-default-hints"),
        NODE_ID,
        door,
        asyncio.new_event_loop(),
        constant_triggers,
        signal_triggers,
        watches=watches,
    )
    try:
        assert len(watches) == 1
        deadline = time.monotonic() + 2
        while not door.watched and time.monotonic() < deadline:
            time.sleep(0.01)
        assert door.watched[0] == (watch.RECORD_STREAMS, ("_Constant",))
    finally:
        for w in watches:
            w.close()
