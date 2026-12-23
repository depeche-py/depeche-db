"""
Tests for the lookback window of the stream projector.

Messages are inserted directly, so that we control their `added_at`.
"""

import datetime as _dt
import uuid as _uuid

import pytest
import sqlalchemy as _sa

from depeche_db import AggregatedStream, _aggregated_stream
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

    def new_stream(self, partitioner=None):
        """What another process would use: same table, no cached state"""
        return AggregatedStream(
            name=self.name,
            store=self.store,
            partitioner=partitioner or OnePartition(),
            stream_wildcards=["account-%"],
            update_batch_size=10,
            lookback_for_gaps_hours=1,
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
        assert env.new_stream().projector._get_window_start(conn) == 25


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
