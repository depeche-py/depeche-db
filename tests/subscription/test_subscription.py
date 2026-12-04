import threading
import time
from typing import List

import pytest

from depeche_db import (
    AckStrategy,
    FixedTimeBudget,
    MessageHandlerRegister,
    RunOnNotificationResult,
    Subscription,
    SubscriptionMessage,
)
from depeche_db.tools import DbSubscriptionStateProvider

# from ._tools import MyLockProvider, MyStateProvider, MyThreadLockProvider
from tests._account_example import (
    AccountEvent,
)


def test_subscription(db_engine, stream_with_events, subscription_factory):
    subject: Subscription = subscription_factory(stream_with_events)

    events = []
    while True:
        found = False
        for event in subject.get_next_messages(count=100):
            found = True
            events.append(event)
        if not found:
            break

    for _ in subject.get_next_messages(count=100):
        raise AssertionError("Should not have any more events")

    assert_subscription_event_order(events)


def test_db_subscription_state(
    identifier, db_engine, stream_with_events, lock_provider
):
    state_provider_name = identifier()
    subject: Subscription = stream_with_events.subscription(
        name=identifier(),
        lock_provider=lock_provider,
        state_provider=DbSubscriptionStateProvider(
            engine=db_engine, name=state_provider_name
        ),
    )

    events = []
    while True:
        found = False
        for event in subject.get_next_messages(count=100):
            found = True
            events.append(event)
        if not found:
            break

    assert_subscription_event_order(events)

    subject = stream_with_events.subscription(
        name=subject.name,
        lock_provider=lock_provider,
        state_provider=DbSubscriptionStateProvider(
            engine=db_engine, name=state_provider_name
        ),
    )

    for _ in subject.get_next_messages(count=100):
        raise AssertionError("Should not have any more events")


def test_db_subscription_state_batched(
    identifier, db_engine, stream_with_events, lock_provider
):
    state_provider_name = identifier()
    subject: Subscription = stream_with_events.subscription(
        name=identifier(),
        lock_provider=lock_provider,
        state_provider=DbSubscriptionStateProvider(
            engine=db_engine, name=state_provider_name
        ),
    )

    events = []
    while True:
        batch = subject.get_next_message_batch(count=100)
        if not batch or not batch.messages:
            break
        for event in batch.messages:
            events.append(event)
            batch.ack(event)
        subject.ack_message_batch(batch, success=True)

    assert_subscription_event_order(events)

    subject = stream_with_events.subscription(
        name=subject.name,
        lock_provider=lock_provider,
        state_provider=DbSubscriptionStateProvider(
            engine=db_engine, name=state_provider_name
        ),
    )

    for _ in subject.get_next_messages(count=100):
        raise AssertionError("Should not have any more events")


def test_ack_message_batch_without_acked_messages_keeps_position(
    stream_with_events, subscription_factory
):
    subject: Subscription = subscription_factory(stream_with_events)

    batch = subject.get_next_message_batch(count=1)
    assert batch
    batch.ack(batch.messages[0])
    subject.ack_message_batch(batch, success=True)
    stored_position = subject._state_provider.read(subject.name).positions[
        batch.partition
    ]

    # next batch from the same partition, nothing gets acked
    while True:
        next_batch = subject.get_next_message_batch(count=1)
        assert next_batch, "Expected another batch from the same partition"
        if next_batch.partition == batch.partition:
            break
        subject.unlock_message_batch(next_batch)
    subject.ack_message_batch(next_batch, success=True)

    state = subject._state_provider.read(subject.name)
    assert state.positions[batch.partition] == stored_position
    # the lock was released, so the batch can be fetched again
    assert subject.get_next_message_batch(count=1) is not None


def test_ack_message_batch_releases_lock_when_store_fails(
    stream_with_events, subscription_factory, lock_provider, monkeypatch
):
    subject: Subscription = subscription_factory(stream_with_events)

    batch = subject.get_next_message_batch(count=1)
    assert batch
    batch.ack(batch.messages[0])

    def failing_store(**kwargs):
        raise RuntimeError("store failed")

    monkeypatch.setattr(subject._state_provider, "store", failing_store)

    with pytest.raises(RuntimeError, match="store failed"):
        subject.ack_message_batch(batch, success=True)

    # the lock was released despite the error
    assert lock_provider.lock(batch.lock_key)
    lock_provider.unlock(batch.lock_key)


def test_batched_runner_handler_error_on_first_message_keeps_position(
    stream_with_events, lock_provider, identifier
):
    handled: List[SubscriptionMessage[AccountEvent]] = []

    handlers = MessageHandlerRegister[AccountEvent]()

    @handlers.register
    def handle_account_event(event: SubscriptionMessage[AccountEvent]):
        if len(handled) == 1:
            raise RuntimeError("boom")
        handled.append(event)

    subject: Subscription = stream_with_events.subscription(
        name=identifier(),
        lock_provider=lock_provider,
        handlers=handlers,
        ack_strategy=AckStrategy.BATCHED,
        # every message is the first message of its batch
        batch_size=1,
    )

    with pytest.raises(RuntimeError, match="boom"):
        subject.runner.run_once()

    state = subject._state_provider.read(subject.name)
    assert state.positions == {handled[0].partition: handled[0].position}


def test_subscription_in_parallel(db_engine, stream_with_events, subscription_factory):
    subject: Subscription = subscription_factory(stream_with_events)

    start = time.time()
    events = []

    def consume(n):
        failures = 0
        while failures < 10:
            found = False
            for event in subject.get_next_messages(count=1):
                events.append((event, time.time() - start))
                found = True
            if not found:
                time.sleep(0.001)
                failures += 1

    threads = [
        threading.Thread(target=consume, args=(1,)),
        threading.Thread(target=consume, args=(2,)),
        threading.Thread(target=consume, args=(3,)),
    ]
    for t in threads:
        t.start()

    for t in threads:
        t.join(timeout=2)

    assert_subscription_event_order([e for e, _ in sorted(events, key=lambda x: x[-1])])


@pytest.mark.parametrize("ack_strategy", [AckStrategy.SINGLE, AckStrategy.BATCHED])
def test_subscription_runner(
    db_engine, stream_with_events, lock_provider, identifier, ack_strategy
):
    events = []

    handlers = MessageHandlerRegister[AccountEvent]()

    @handlers.register
    def handle_account_event(event: SubscriptionMessage[AccountEvent]):
        events.append(event)

    subject: Subscription = stream_with_events.subscription(
        name=identifier(),
        lock_provider=lock_provider,
        handlers=handlers,
        ack_strategy=ack_strategy,
    )

    result = subject.runner.run_once()
    assert result == RunOnNotificationResult.DONE_FOR_NOW

    assert_subscription_event_order(events)

    for _ in subject.get_next_messages(count=100):
        raise AssertionError("Should not have any more events")


@pytest.mark.parametrize("ack_strategy", [AckStrategy.SINGLE, AckStrategy.BATCHED])
def test_subscription_runner_stops_in_batch(
    db_engine,
    stream_with_events,
    store_with_events,
    lock_provider,
    identifier,
    ack_strategy,
):
    store, _, _ = store_with_events
    with store.reader() as reader:
        all_events_count = len(list(reader.read_wildcard("%")))
    events = []

    handlers = MessageHandlerRegister[AccountEvent]()

    @handlers.register
    def handle_account_event(event: SubscriptionMessage[AccountEvent]):
        events.append(event)
        # run over time budget to test that we stop processing
        time.sleep(0.1)

    subject: Subscription = stream_with_events.subscription(
        name=identifier(),
        lock_provider=lock_provider,
        handlers=handlers,
        ack_strategy=ack_strategy,
    )

    def simulate_mid_batch_stop():
        time.sleep(0.2)
        subject.runner.stop()

    threading.Thread(target=simulate_mid_batch_stop).start()

    result = subject.runner.run_once()
    assert result == RunOnNotificationResult.WORK_REMAINING

    assert len(events) > 0, "Should have processed some events"
    assert len(events) < all_events_count, "Should not have processed all events"
    assert_subscription_event_order(events)

    subscription_state = subject._state_provider.read(subject.name)
    acked_count = sum(pos + 1 for pos in subscription_state.positions.values())
    assert acked_count == len(events)


@pytest.mark.parametrize("ack_strategy", [AckStrategy.SINGLE, AckStrategy.BATCHED])
def test_subscription_runner_time_budget(
    db_engine, stream_with_events, lock_provider, identifier, ack_strategy
):
    events = []

    handlers = MessageHandlerRegister[AccountEvent]()

    @handlers.register
    def handle_account_event(event: SubscriptionMessage[AccountEvent]):
        events.append(event)
        # run over time budget to test that we stop processing
        time.sleep(0.1)

    subject: Subscription = stream_with_events.subscription(
        name=identifier(),
        lock_provider=lock_provider,
        handlers=handlers,
        ack_strategy=ack_strategy,
    )

    result = subject.runner.run_once(FixedTimeBudget(0.1))
    assert result == RunOnNotificationResult.WORK_REMAINING

    assert len(events) > 0, "Should have processed some events"
    assert_subscription_event_order(events)


def assert_subscription_event_order(events: List[SubscriptionMessage[AccountEvent]]):
    for partition in {evt.partition for evt in events}:
        partition_events = [evt for evt in events if evt.partition == partition]
        assert partition_events == sorted(
            partition_events, key=lambda evt: evt.position
        )
