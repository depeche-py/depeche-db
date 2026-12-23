"""
Tests for the lookback window of the stream projector.

Messages are inserted directly, so that we control their `added_at`.
"""

import datetime as _dt
import uuid as _uuid
from typing import List

import pytest
import sqlalchemy as _sa

from depeche_db import (
    AggregatedStream,
    OutOfOrderMessage,
    OutOfOrderPolicy,
    _aggregated_stream,
)
from tests._account_example import AccountCreditedEvent

START = _dt.datetime(2026, 1, 1)


class OnePartition:
    def get_partition(self, message):
        return 0


class OneBatchBudget:
    def over_budget(self):
        return True


class Env:
    def __init__(self, engine, store, name):
        self.engine = engine
        self.store = store
        self.messages = store._storage.message_table
        self.name = name
        self.position = 0
        self.versions = {}
        self.stream = self.new_stream()

    def new_stream(self, partitioner=None, lookback_hours=1, **kwargs):
        """What another process would use: same table, no cached state"""
        return AggregatedStream(
            name=self.name,
            store=self.store,
            partitioner=partitioner or OnePartition(),
            stream_wildcards=["account-%"],
            update_batch_size=10,
            lookback_for_gaps_hours=lookback_hours,
            **kwargs,
        )

    def write(self, *items, conn=None):
        rows = []
        for stream, minute in items:
            self.position += 1
            self.versions[stream] = self.versions.get(stream, 0) + 1
            event = AccountCreditedEvent(account_id=_uuid.uuid4(), amount=1, balance=1)
            rows.append(
                {
                    "message_id": event.event_id,
                    "global_position": self.position,
                    "added_at": START + _dt.timedelta(minutes=minute),
                    "stream": stream,
                    "version": self.versions[stream],
                    "message": self.store._serializer.serialize(event),
                }
            )
        if conn is not None:
            conn.execute(self.messages.insert(), rows)
            return
        with self.engine.begin() as own_conn:
            own_conn.execute(self.messages.insert(), rows)

    def merged(self):
        """Global positions in the order they were merged"""
        table = self.stream._table
        with self.engine.connect() as conn:
            return list(
                conn.execute(
                    _sa.select(table.c.origin_stream_global_position).order_by(
                        table.c.position
                    )
                ).scalars()
            )

    def drain(self, stream=None):
        """One batch per run, like a projector which is always over budget"""
        projector = (stream or self.stream).projector
        while projector.update_full(OneBatchBudget()).n_updated_messages:
            pass


@pytest.fixture
def env(db_engine, store_factory, identifier):
    return Env(db_engine, store_factory(), identifier())


@pytest.fixture(params=[2, 1000], ids=["small-steps", "large-steps"])
def step_size(request, monkeypatch):
    monkeypatch.setattr(_aggregated_stream, "_WINDOW_SEARCH_STEP", request.param)
    monkeypatch.setattr(_aggregated_stream, "_MIN_SELECTION_SIZE", request.param)


def test_backlog_longer_than_lookback(env):
    env.write(("account-seed", 0))
    env.stream.projector.update_full()
    env.write(*[(f"account-{i}", i * 5) for i in range(100)])
    env.drain()
    assert env.merged() == list(range(1, 102))


@pytest.mark.parametrize("messages_per_stream", [1, 3])
def test_merged_stream_with_far_ahead_message(env, messages_per_stream):
    # Streams that are already merged have their next message at the end of a
    # long backlog. It must not be merged before the backlog.
    env.write(*[(f"account-a{i}", 0) for i in range(15)])
    env.stream.projector.update_full(OneBatchBudget())
    env.write(
        *[
            (f"account-b{i}", 1 + i * 3)
            for i in range(60)
            for _ in range(messages_per_stream)
        ],
        ("account-a1", 185),
        ("account-a14", 185),
    )
    env.drain()
    assert env.merged() == list(range(1, env.position + 1))


def test_late_commit_within_lookback(env, step_size):
    env.write(("account-seed", 0), ("account-x", 100))
    with env.engine.connect() as conn:
        env.write(("account-late", 110), conn=conn)
        env.write(("account-y", 112))
        env.stream.projector.update_full()
        conn.commit()
    env.stream.projector.update_full()
    assert env.merged() == [1, 2, 4, 3]


def test_late_commit_directly_before_window(env, step_size):
    # The late message is the first one inside of the window. As long as it is not
    # visible, the window must not start at the first visible message.
    env.write(("account-seed", 0))
    with env.engine.connect() as conn:
        env.write(("account-late", 30), conn=conn)
        env.write(("account-y", 80))
        env.stream.projector.update_full()
        env.new_stream().projector.update_full()
        conn.commit()
    env.new_stream().projector.update_full()
    assert env.merged() == [1, 3, 2]


def test_long_transaction_in_other_stream_does_not_shrink_window(env, step_size):
    env.write(("account-seed", 0), ("account-x", 100))
    with env.engine.connect() as conn:
        env.write(("account-late", 110), conn=conn)
        # This transaction started at minute 40, but it wrote its message late
        env.write(("other-1", 40))
        env.write(("account-y", 112))
        env.stream.projector.update_full()
        conn.commit()
    env.new_stream().projector.update_full()
    assert env.merged() == [1, 2, 5, 3]


def test_window_start_moves_with_head(env, step_size):
    env.write(*[(f"account-{i}", i * 10) for i in range(30)])
    env.stream.projector.update_full()
    with env.engine.connect() as conn:
        # head is at minute 290, so minute 240 (position 25) is the first message
        # inside of the window
        projector = env.new_stream().projector
        head = projector._get_aggregated_stream_head(conn)
        assert projector._get_window_start(conn, head) == 25


def test_rolled_back_update_does_not_move_window(env, monkeypatch):
    monkeypatch.setattr(_aggregated_stream, "_MIN_SELECTION_SIZE", 10)

    class FailOnce:
        failed = False

        def get_partition(self, message):
            if message.global_position == 50 and not self.failed:
                self.failed = True
                raise RuntimeError("partitioner failed")
            return 0

    env.write(("account-seed", 0))
    stream = env.new_stream(partitioner=FailOnce())
    stream.projector.update_full()
    env.write(*[(f"account-{i}", i * 10) for i in range(60)])
    with pytest.raises(RuntimeError):
        stream.projector.update_full()
    assert env.merged() == [1]
    stream.projector.update_full()
    assert env.merged() == list(range(1, 62))


def test_truncated_by_other_process(env, monkeypatch):
    monkeypatch.setattr(_aggregated_stream, "_MIN_SELECTION_SIZE", 10)
    env.write(*[(f"account-{i}", i * 10) for i in range(60)])
    env.stream.projector.update_full()
    env.stream.projector.update_full()  # caches the window start of the last head
    with env.engine.begin() as conn:
        env.new_stream().truncate(conn)
        conn.execute(env.stream._maxpos_table.delete())
    env.stream.projector.update_full()
    assert env.merged() == list(range(1, 61))


def test_budget_stop_on_short_batch_reports_remaining_work(env, monkeypatch):
    # Batches of 10 from selections of 25: the third batch has only 5 messages
    monkeypatch.setattr(_aggregated_stream, "_MIN_SELECTION_SIZE", 25)

    class ThreeBatchesBudget:
        calls = 0

        def over_budget(self):
            self.calls += 1
            return self.calls >= 3

    env.write(*[(f"account-{i}", 0) for i in range(40)])
    result = env.stream.projector.update_full(ThreeBatchesBudget())
    assert result == _aggregated_stream.FullUpdateResult(25, True)
    assert env.stream.projector.update_full() == _aggregated_stream.FullUpdateResult(
        15, False
    )


def skip_messages(env, streams):
    """
    Leaves the first message of each of the given streams unmerged outside of the
    lookback window, with the second message of its stream already merged. This
    is the state after their transactions were open for longer than the lookback.
    Returns their global positions.
    """
    env.write(("account-seed", 0))
    with env.engine.connect() as conn:
        env.write(*[(stream, 1) for stream in streams], conn=conn)
        skipped = list(range(2, env.position + 1))
        env.write(("account-x", 2), ("account-y", 200))
        env.stream.projector.update_full()
        conn.commit()
    env.write(*[(stream, 201) for stream in streams])
    env.stream.projector.update_full()
    assert not set(skipped) & set(env.merged())
    return skipped


def test_out_of_order_message_is_delivered_late_by_default(env, caplog):
    (skipped,) = skip_messages(env, ["account-s"])
    reported: List[OutOfOrderMessage] = []
    stream = env.new_stream(lookback_hours=10, on_out_of_order_message=reported.append)
    with caplog.at_level("WARNING", logger="depeche_db._aggregated_stream"):
        stream.projector.update_full()
        stream.projector.update_full()

    assert env.merged()[-1] == skipped
    (message,) = reported
    assert isinstance(message, OutOfOrderMessage)
    assert message.aggregated_stream == env.name
    assert (message.stream, message.version) == ("account-s", 1)
    assert message.global_position == skipped
    assert message.delivered
    assert len(caplog.records) == 1
    assert "delivered late" in caplog.text


def test_out_of_order_message_can_be_skipped(env, caplog):
    (skipped,) = skip_messages(env, ["account-s"])
    reported: List[OutOfOrderMessage] = []
    stream = env.new_stream(
        lookback_hours=10,
        out_of_order_policy=OutOfOrderPolicy.SKIP,
        on_out_of_order_message=reported.append,
    )
    with caplog.at_level("WARNING", logger="depeche_db._aggregated_stream"):
        stream.projector.update_full()
        # A message which becomes visible late is still merged
        env.write(("account-z", 202))
        stream.projector.update_full()

    assert skipped not in env.merged()
    assert env.merged()[-1] == env.position
    # reported once, although it is selected by every update
    (message,) = reported
    assert message.global_position == skipped
    assert not message.delivered
    assert len(caplog.records) == 1
    assert "skipped" in caplog.text


def test_skipped_messages_do_not_block_the_projector(env, monkeypatch):
    # More skipped messages than we select at once (10)
    monkeypatch.setattr(_aggregated_stream, "_MIN_SELECTION_SIZE", 2)
    skipped = skip_messages(env, [f"account-s{i}" for i in range(25)])
    env.write(*[(f"account-n{i}", 202) for i in range(25)])
    reported: List[OutOfOrderMessage] = []
    stream = env.new_stream(
        lookback_hours=10,
        out_of_order_policy=OutOfOrderPolicy.SKIP,
        on_out_of_order_message=reported.append,
    )
    assert stream.projector.update_full().n_updated_messages == 25
    assert not set(skipped) & set(env.merged())
    assert [message.global_position for message in reported] == skipped


def test_late_commit_is_not_reported_as_out_of_order(env):
    reported: List[OutOfOrderMessage] = []
    stream = env.new_stream(on_out_of_order_message=reported.append)
    env.write(("account-seed", 0), ("account-x", 100))
    with env.engine.connect() as conn:
        env.write(("account-late", 110), conn=conn)
        env.write(("account-y", 112))
        stream.projector.update_full()
        conn.commit()
    env.write(("account-late", 113))
    stream.projector.update_full()
    assert env.merged() == [1, 2, 4, 3, 5]
    assert reported == []


def test_failing_out_of_order_callback_does_not_fail_the_update(env):
    (skipped,) = skip_messages(env, ["account-s"])

    def fail(message):
        raise RuntimeError("callback failed")

    stream = env.new_stream(lookback_hours=10, on_out_of_order_message=fail)
    assert stream.projector.update_full().n_updated_messages == 1
    assert env.merged()[-1] == skipped


def test_messages_committed_during_an_update_keep_their_order(env, monkeypatch):
    # Within one update, the projector does not go back to positions which it has
    # passed already. A message which becomes visible there must not be overtaken
    # by the next message of its stream.
    monkeypatch.setattr(_aggregated_stream, "_MIN_SELECTION_SIZE", 2)
    reported: List[OutOfOrderMessage] = []
    stream = env.new_stream(on_out_of_order_message=reported.append)
    env.write(("account-seed", 0))
    conn = env.engine.connect()
    env.write(("account-s", 1), conn=conn)
    env.write(*[(f"account-n{i}", 2) for i in range(25)])

    select = stream.projector._select_unmerged_positions
    calls: List[int] = []

    def select_and_commit(*args, **kwargs):
        result = select(*args, **kwargs)
        if not calls:
            conn.commit()
            conn.close()
            env.write(("account-s", 3))
        calls.append(1)
        return result

    monkeypatch.setattr(
        stream.projector, "_select_unmerged_positions", select_and_commit
    )
    stream.projector.update_full()
    assert len(calls) > 1
    assert env.merged() == [1, *range(3, 28)]
    stream.projector.update_full()
    assert env.merged() == [1, *range(3, 28), 2, 28]
    assert reported == []
