import pytest

from chaski.topic_wakeup import RECORD_STREAMS, TopicWakeup, streams_for


class Client:
    def __init__(self):
        self.subscribed, self.callbacks = {}, {}

    def subscribe(self, topic, qos=0):
        self.subscribed[topic] = qos

    def unsubscribe(self, topic):
        self.subscribed.pop(topic, None)

    def message_callback_add(self, topic, callback):
        self.callbacks[topic] = callback

    def message_callback_remove(self, topic):
        self.callbacks.pop(topic, None)


A = "prekit/v1/_Metric/N/Machine/machine_state"
B = "prekit/v1/_Metric/N/Machine/pressure"


def test_it_subscribes_exactly_the_topics_it_is_given():
    client = Client()
    wake = TopicWakeup(client, [A, B])
    assert client.subscribed == {A: 1, B: 1}
    wake.rebind([A])
    assert client.subscribed == {A: 1}
    assert set(client.callbacks) == {A}


def test_a_message_on_a_topic_rings_and_nothing_else_does():
    client = Client()
    wake = TopicWakeup(client, [A])
    seen = wake.bell.generation
    client.callbacks[A](client, None, object())
    assert wake.bell.generation > seen


def test_new_topics_and_a_reconnect_ring_for_what_arrived_unheard():
    client = Client()
    wake = TopicWakeup(client, [])
    seen = wake.bell.generation
    wake.rebind([A])
    assert wake.bell.generation > seen
    seen = wake.bell.generation
    wake.rebind([A])  # unchanged: nothing new to catch up on
    assert wake.bell.generation == seen
    wake.reconnected()
    assert wake.bell.generation > seen


def test_close_drops_every_subscription():
    client = Client()
    wake = TopicWakeup(client, [A, B])
    wake.close()
    assert client.subscribed == {} and client.callbacks == {}
    wake.rebind([A])
    assert client.subscribed == {}


def _hub_client():
    from chaski.topic_wakeup import TopicFanout

    client = Client()
    return client, TopicFanout(client)


def test_two_wakeups_on_one_topic_both_ring():
    # paho keeps one callback per topic: a second message_callback_add replaced
    # the first, and one consumer of a service silently stopped waking.
    client, fanout = _hub_client()
    first, second = TopicWakeup(fanout, [A]), TopicWakeup(fanout, [A, B])
    seen = first.bell.generation, second.bell.generation
    client.callbacks[A](client, None, object())
    assert first.bell.generation > seen[0] and second.bell.generation > seen[1]


def test_closing_one_wakeup_keeps_the_others_subscription():
    client, fanout = _hub_client()
    first, second = TopicWakeup(fanout, [A]), TopicWakeup(fanout, [A])
    first.close()
    assert client.subscribed == {A: 1}
    seen = second.bell.generation
    client.callbacks[A](client, None, object())
    assert second.bell.generation > seen
    second.close()
    assert client.subscribed == {} and client.callbacks == {}


class Message:
    def __init__(self, topic):
        self.topic = topic


class _Watch:
    def __init__(self, streams, contracts, on_change):
        self.streams, self.contracts, self.on_change = streams, contracts, on_change
        self.closed = False

    def close(self):
        self.closed = True


def _hints():
    from chaski.topic_wakeup import WideHints

    opened: list[_Watch] = []

    def factory(streams, contracts, on_change):
        opened.append(_Watch(streams, contracts, on_change))
        return opened[-1]

    return WideHints(door=None, watch_factory=factory), opened


SCOPE = "prekit/v1/_Signal/+/Hygentile/#"


def test_a_filter_without_a_door_is_refused():
    from chaski.topic_wakeup import WideSubscriptionRefused

    client = Client()
    with pytest.raises(WideSubscriptionRefused):
        TopicWakeup(client, [SCOPE])
    assert client.subscribed == {}


def test_a_filter_is_never_subscribed_over_mqtt_it_rings_on_door_hints():
    # Z3: a '#' subscription takes the node's whole delivery load; the bell
    # rings on the door's stream hints for the filter's contract instead.
    client, fanout = _hub_client()
    hints, opened = _hints()
    wake, other = TopicWakeup(fanout, [SCOPE, A], hints=hints), TopicWakeup(fanout, [B], hints=hints)
    assert client.subscribed == {A: 1, B: 1}
    assert [(w.streams, w.contracts) for w in opened] == [(RECORD_STREAMS, ("_Signal",))]
    seen, quiet = wake.bell.generation, other.bell.generation
    opened[0].on_change(())
    assert wake.bell.generation > seen
    assert other.bell.generation == quiet


@pytest.mark.parametrize(
    ("topic_filter", "streams", "contracts"),
    [
        ("prekit/v1/_Metric/+/M/state", ("metrics",), ()),
        ("colca/v1/_Signal/+/Line/#", RECORD_STREAMS, ("_Signal",)),
        ("colca/v1/+/N/#", ("metrics", *RECORD_STREAMS), ()),
        ("#", ("metrics", *RECORD_STREAMS), ()),
    ],
)
def test_a_filter_maps_to_the_streams_of_its_contract(topic_filter, streams, contracts):
    assert streams_for(topic_filter) == (streams, contracts)


def test_filters_of_one_contract_share_one_hint_watch_closed_by_the_last():
    _client, fanout = _hub_client()
    hints, opened = _hints()
    first = TopicWakeup(fanout, [SCOPE], hints=hints)
    second = TopicWakeup(fanout, ["prekit/v1/_Signal/+/Other/#"], hints=hints)
    assert len(opened) == 1
    first.close()
    assert not opened[0].closed
    second.close()
    assert opened[0].closed


def test_rebind_moves_a_filter_from_hints_to_nothing():
    _client, fanout = _hub_client()
    hints, opened = _hints()
    wake = TopicWakeup(fanout, [SCOPE], hints=hints)
    wake.rebind([A])
    assert opened[0].closed


def test_an_exact_topic_does_not_ring_for_another():
    client, fanout = _hub_client()
    wake = TopicWakeup(fanout, [A])
    seen = wake.bell.generation
    client.callbacks[A](client, None, Message(B))
    assert wake.bell.generation == seen
    client.callbacks[A](client, None, Message(A))
    assert wake.bell.generation > seen
