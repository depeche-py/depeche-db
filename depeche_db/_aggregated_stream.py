import contextlib as _contextlib
import datetime as _dt
import logging as _logging
import re as _re
import textwrap as _textwrap
from collections import namedtuple
from typing import (
    TYPE_CHECKING,
    Callable,
    Dict,
    Generic,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
    TypeVar,
)

import sqlalchemy as _sa
from sqlalchemy_utils import UUIDType as _UUIDType

from ._compat import PsycoPgLockNotAvailable, SAConnection, SARow
from ._factories import SubscriptionFactory
from ._interfaces import (
    AggregatedStreamMessage,
    MessagePartitioner,
    MessageProtocol,
    OutOfOrderMessage,
    OutOfOrderPolicy,
    RunOnNotificationResult,
    StoredMessage,
    StreamPartitionStatistic,
    SubscriptionStartPoint,
    TimeBudget,
)
from ._message_store import MessageStore

if TYPE_CHECKING:
    from ._aggregated_stream_reader import (
        AggregatedStreamReader,
        AsyncAggregatedStreamReader,
    )

E = TypeVar("E", bound=MessageProtocol)

LOGGER = _logging.getLogger(__name__)


class AggregatedStream(Generic[E]):
    def __init__(
        self,
        name: str,
        store: MessageStore[E],
        partitioner: MessagePartitioner[E],
        stream_wildcards: List[str],
        update_batch_size: Optional[int] = None,
        lookback_for_gaps_hours: Optional[int] = None,
        out_of_order_policy: Optional[OutOfOrderPolicy] = None,
        on_out_of_order_message: Optional[Callable[[OutOfOrderMessage], None]] = None,
    ) -> None:
        """
        AggregatedStream aggregates multiple streams into one (partitioned) stream.

        Read more about aggregated streams under [Data Model](../concepts/data-model.md#aggregated-streams).

        The `update_batch_size` argument can be used to control the batch size of the
        update process. Higher numbers will result in less database roundtrips but
        also in higher memory usage.

        Args:
            name: Stream name, needs to be a valid python identifier
            store: Message store
            partitioner: Message partitioner
            stream_wildcards: List of stream wildcards
            update_batch_size: Batch size for updating the stream, defaults to 100
            lookback_for_gaps_hours: How many hours before the newest merged message we should look for messages which were committed late. (Default is 6 hours, set this to 2-4x the time your longest transaction takes)
            out_of_order_policy: What to do with a message, if a later message of its origin stream is already part of the aggregated stream. (Default is `OutOfOrderPolicy.DELIVER`, read more under [Lookback window](../concepts/data-model.md#lookback-window))
            on_out_of_order_message: Called for every such message, after the update has been committed. It is called by the process which updates the stream, so it should be fast.

        Attributes:
            name (str): Stream name
            projector (StreamProjector): Stream projector
            subscription (SubscriptionFactory): Factory to create subscriptions on this stream
        """
        assert name.isidentifier(), "name must be a valid identifier"
        self.name = name
        self.subscription = SubscriptionFactory(self)
        self._store = store
        self._metadata = _sa.MetaData()
        self._table = _sa.Table(
            self.stream_table_name(name),
            self._metadata,
            _sa.Column("message_id", _UUIDType(), primary_key=True),
            _sa.Column("origin_stream", _sa.String(255), nullable=False),
            _sa.Column("origin_stream_version", _sa.Integer, nullable=False),
            _sa.Column(
                "partition",
                _sa.Integer,
                nullable=False,
                index=True,
            ),
            _sa.Column(
                "position",
                _sa.Integer,
                nullable=False,
            ),
            _sa.Column(
                "message_occurred_at",
                _sa.DateTime,
                nullable=False,
            ),
            _sa.Column(
                "origin_stream_global_position", _sa.Integer, nullable=False, index=True
            ),
            _sa.Column("origin_stream_added_at", _sa.DateTime, nullable=False),
            _sa.UniqueConstraint(
                "partition",
                "position",
                name=f"depeche_stream_{name}_uq",
            ),
        )
        self._maxpos_table = _sa.Table(
            self.stream_table_name(name) + "_maxpos",
            self._metadata,
            _sa.Column("partition", _sa.Integer, primary_key=True, autoincrement=False),
            _sa.Column(
                "max_position",
                _sa.Integer,
                nullable=False,
            ),
        )
        self.notification_channel = self.notification_channel_name(name)
        trigger = _sa.DDL(
            _notify_trigger(
                name=name,
                tablename=self._table.name,
                notification_channel=self.notification_channel,
            )
        )
        _sa.event.listen(
            self._table, "after_create", trigger.execute_if(dialect="postgresql")
        )
        self._metadata.create_all(store.engine, checkfirst=True)
        self.projector = StreamProjector(
            stream=self,
            partitioner=partitioner,
            stream_wildcards=stream_wildcards,
            batch_size=update_batch_size,
            lookback_for_gaps_hours=lookback_for_gaps_hours,
            out_of_order_policy=out_of_order_policy,
            on_out_of_order_message=on_out_of_order_message,
        )

    def truncate(self, conn: SAConnection):
        """
        Truncate aggregated stream.
        """
        conn.execute(self._table.delete())

    def read(
        self, partition: int, conn: Optional[SAConnection] = None
    ) -> Iterator[AggregatedStreamMessage]:
        """
        Read all messages from a partition of the aggregated stream.

        Args:
            partition: Partition number
            conn: Optional connection to use for reading. If not provided, a new connection will be created.
        """

        def _inner(conn):
            for row in conn.execute(
                _sa.select(self._table.c.message_id, self._table.c.position)
                .where(self._table.c.partition == partition)
                .order_by(self._table.c.position)
            ):
                yield AggregatedStreamMessage(
                    message_id=row.message_id,
                    position=row.position,
                    partition=partition,
                )

        if conn is None:
            with self._connection() as conn:
                yield from _inner(conn)
        else:
            yield from _inner(conn)

    def read_slice(
        self,
        partition: int,
        start: int,
        count: int,
        conn: Optional[SAConnection] = None,
    ) -> Iterator[AggregatedStreamMessage]:
        """
        Read a slice of messages from a partition of the aggregated stream.

        Args:
            partition: Partition number
            start: Start position
            count: Number of messages to read
            conn: Optional connection to use for reading. If not provided, a new connection will be created.
        """

        def _inner(conn):
            for row in conn.execute(
                _sa.select(self._table.c.message_id, self._table.c.position)
                .where(
                    _sa.and_(
                        self._table.c.partition == partition,
                        self._table.c.position >= start,
                    )
                )
                .order_by(self._table.c.position)
                .limit(count)
            ):
                yield AggregatedStreamMessage(
                    message_id=row.message_id,
                    position=row.position,
                    partition=partition,
                )

        if conn is None:
            with self._connection() as conn:
                yield from _inner(conn)
        else:
            yield from _inner(conn)

    def reader(
        self, start_point: Optional[SubscriptionStartPoint] = None
    ) -> "AggregatedStreamReader":
        """
        Get a reader for the aggregated stream.

        Args:
            start_point: Start point for the reader
        """
        from ._aggregated_stream_reader import AggregatedStreamReader

        return AggregatedStreamReader(self, start_point=start_point)

    def async_reader(
        self, start_point: Optional[SubscriptionStartPoint] = None
    ) -> "AsyncAggregatedStreamReader":
        """
        Get an async reader for the aggregated stream.

        Args:
            start_point: Start point for the reader
        """
        from ._aggregated_stream_reader import AsyncAggregatedStreamReader

        return AsyncAggregatedStreamReader(self, start_point=start_point)

    @_contextlib.contextmanager
    def _connection(self):
        conn = self._store.engine.connect()
        try:
            yield conn
        finally:
            conn.close()

    def get_partition_statistics(
        self,
        result_limit: Optional[int] = None,
        conn: Optional[SAConnection] = None,
    ) -> Iterator[StreamPartitionStatistic]:
        def _inner(conn):
            tbl = self._table.alias()
            next_messages_tbl = (
                _sa.select(
                    tbl.c.partition,
                    _sa.func.min(tbl.c.position).label("min_position"),
                    _sa.func.max(tbl.c.position).label("max_position"),
                )
                .group_by(tbl.c.partition)
                .cte()
            )

            qry = _sa.select(tbl, next_messages_tbl.c.max_position).select_from(
                next_messages_tbl.join(
                    tbl,
                    _sa.and_(
                        tbl.c.partition == next_messages_tbl.c.partition,
                        tbl.c.position == next_messages_tbl.c.min_position,
                    ),
                )
            )
            if result_limit is not None:
                qry = qry.order_by(tbl.c.message_occurred_at).limit(result_limit)
            result = conn.execute(qry)
            for row in result.fetchall():
                yield StreamPartitionStatistic(
                    partition_number=row.partition,
                    next_message_id=row.message_id,
                    next_message_position=row.position,
                    next_message_occurred_at=row.message_occurred_at,
                    max_position=row.max_position,
                )
            result.close()
            del result

        if conn is None:
            with self._connection() as conn:
                yield from _inner(conn)
        else:
            yield from _inner(conn)

    def get_max_aggregated_stream_positions(
        self,
        conn: Optional[SAConnection] = None,
    ) -> Dict[int, int]:
        def _inner(conn: SAConnection) -> Dict[int, int]:
            result = {
                row.partition: row.max_position
                for row in conn.execute(_sa.select(self._maxpos_table)).fetchall()
            }
            return result

        if conn is None:
            with self._connection() as conn:
                return _inner(conn)
        else:
            return _inner(conn)

    def _update_max_aggregated_stream_positions(
        self, conn: SAConnection, positions: Dict[int, int]
    ) -> None:
        from sqlalchemy.dialects.postgresql import insert

        insert_stmt = insert(self._maxpos_table).values(
            [
                {"partition": partition, "max_position": max_position}
                for partition, max_position in positions.items()
            ]
        )
        insert_with_update = insert_stmt.on_conflict_do_update(
            index_elements=[
                self._maxpos_table.c.partition,
            ],
            set_={self._maxpos_table.c.max_position: insert_stmt.excluded.max_position},
        )
        conn.execute(insert_with_update)

    def time_to_positions(self, time: _dt.datetime) -> Dict[int, int]:
        """
        Get the positions for each partition at a given time.

        Args:
            time: Time to get positions for (must be timezone aware)

        Returns:
            A dictionary mapping partition numbers to positions
        """
        if time.tzinfo is None:
            raise ValueError("time must be timezone aware")
        with self._connection() as conn:
            tbl = self._table.alias()

            positions_after_time = (
                _sa.select(
                    tbl.c.partition,
                    _sa.func.min(tbl.c.position).label("min_position"),
                )
                .where(tbl.c.message_occurred_at >= time.astimezone(_dt.timezone.utc))
                .group_by(tbl.c.partition)
                .cte()
            )
            max_positions = (
                _sa.select(
                    tbl.c.partition,
                    _sa.func.max(tbl.c.position).label("max_position"),
                )
                .group_by(tbl.c.partition)
                .cte()
            )
            qry = _sa.select(
                max_positions.c.partition,
                _sa.func.coalesce(
                    positions_after_time.c.min_position,
                    max_positions.c.max_position + 1,
                ).label("position"),
            ).select_from(
                max_positions.outerjoin(
                    positions_after_time,
                    max_positions.c.partition == positions_after_time.c.partition,
                )
            )
            return {row.partition: row.position for row in conn.execute(qry)}

    def global_position_to_positions(self, global_position: int) -> Dict[int, int]:
        """
        Get the positions for each partition at a given global position.

        Args:
            global_position: Global position

        Returns:
            A dictionary mapping partition numbers to positions
        """
        with self._connection() as conn:
            tbl = self._table.alias()
            messages_tbl = self._store._storage.message_table.alias()

            positions_upto_global_pos = (
                _sa.select(
                    tbl.c.partition,
                    _sa.func.max(tbl.c.position).label("position"),
                )
                .select_from(
                    tbl.join(
                        messages_tbl,
                        messages_tbl.c.message_id == tbl.c.message_id,
                    )
                )
                .where(messages_tbl.c.global_position <= global_position)
                .group_by(tbl.c.partition)
                .cte()
            )
            partitions = (
                _sa.select(
                    tbl.c.partition,
                )
                .group_by(tbl.c.partition)
                .cte()
            )
            qry = _sa.select(
                partitions.c.partition,
                _sa.func.coalesce(
                    positions_upto_global_pos.c.position,
                    -1,
                ).label("position"),
            ).select_from(
                partitions.outerjoin(
                    positions_upto_global_pos,
                    partitions.c.partition == positions_upto_global_pos.c.partition,
                )
            )
            return {row.partition: row.position for row in conn.execute(qry)}

    @staticmethod
    def stream_table_name(name: str) -> str:
        return f"depeche_stream_{name}"

    @staticmethod
    def notification_channel_name(name: str) -> str:
        return f"depeche_{name}_messages"

    @classmethod
    def get_migration_ddl_0_8_0(
        cls, aggregated_stream_name: str, message_store_name: str
    ) -> str:
        """
        DDL Script to migrate from < 0.8.0
        """
        del message_store_name  # Unused in this migration
        tablename = cls.stream_table_name(aggregated_stream_name)
        new_objects = _notify_trigger(
            name=aggregated_stream_name,
            tablename=tablename,
            notification_channel=cls.notification_channel_name(aggregated_stream_name),
        )
        return _textwrap.dedent(
            f"""
            ALTER TABLE "{aggregated_stream_name}_projected_stream"
                 RENAME TO {tablename};
            DROP TRIGGER IF EXISTS {aggregated_stream_name}_stream_notify_message_inserted;
            DROP FUNCTION IF EXISTS {aggregated_stream_name}_stream_notify_message_inserted;
            {new_objects}
            """
        )

    @classmethod
    def get_migration_ddl_0_11_0(
        cls, aggregated_stream_name: str, message_store_name: str
    ) -> str:
        """
        DDL Script to migrate from < 0.11.0
        """
        aggregated_stream_tablename = cls.stream_table_name(aggregated_stream_name)
        message_tablename = f"depeche_msgs_{message_store_name}"
        return _textwrap.dedent(
            f"""
            -- Add columns (nullable)
            ALTER TABLE {aggregated_stream_tablename}
                ADD COLUMN origin_stream_global_position INTEGER NULL,
                ADD COLUMN origin_stream_added_at TIMESTAMP NULL;

            -- Copy data from the message store to the aggregated stream
            UPDATE {aggregated_stream_tablename} AS agg
                SET origin_stream_global_position = msg.global_position,
                origin_stream_added_at = msg.added_at
                FROM {message_tablename} AS msg
                WHERE agg.message_id = msg.message_id;

            -- Make the new columns NOT NULL
            ALTER TABLE {aggregated_stream_tablename}
                ALTER COLUMN origin_stream_global_position SET NOT NULL,
                ALTER COLUMN origin_stream_added_at SET NOT NULL;

            --- Add index
            CREATE INDEX ix_{aggregated_stream_tablename}_origin_stream_global_position
                ON {aggregated_stream_tablename} (origin_stream_global_position);
            """
        )

    @classmethod
    def migration_script_generators(
        cls,
    ) -> Dict[Tuple[int, int], List[Callable[[str, str], str]]]:
        return {
            (0, 8): [
                cls.get_migration_ddl_0_8_0,
            ],
            (0, 11): [
                cls.get_migration_ddl_0_11_0,
            ],
        }


def _notify_trigger(name: str, tablename: str, notification_channel: str) -> str:
    trigger_name = f"depeche_stream_new_msg_{name}"
    return f"""
        CREATE OR REPLACE FUNCTION {trigger_name}()
          RETURNS trigger AS $$
        DECLARE
        BEGIN
          PERFORM pg_notify(
            '{notification_channel}',
            json_build_object(
                'message_id', NEW.message_id,
                'partition', NEW.partition,
                'position', NEW.position
            )::text);
          RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;

        CREATE TRIGGER {trigger_name}
          AFTER INSERT ON {tablename}
          FOR EACH ROW
          EXECUTE PROCEDURE {trigger_name}();
        """


class _AlreadyUpdating(RuntimeError):
    pass


AggregatedStreamHead = namedtuple(
    "AggregatedStreamHead",
    [
        "global_position",
        "added_at",
    ],
)

WindowStartCache = namedtuple(
    "WindowStartCache",
    [
        "head",
        "value",
    ],
)

UnmergedMessage = namedtuple(
    "UnmergedMessage",
    [
        "global_position",
        # A later message of the same origin stream is already merged
        "out_of_order",
    ],
)

FullUpdateResult = namedtuple(
    "FullUpdateResult",
    [
        "n_updated_messages",
        "more_messages_available",
    ],
)

# Number of unmerged messages we look up at once. Every lookup has to skip the
# already merged messages in the lookback window, so we do not want to do it for
# every single batch. Only positions are kept in memory, not the messages.
_MIN_SELECTION_SIZE = 1000

# Number of messages inspected per step when searching for the window start.
_WINDOW_SEARCH_STEP = 10_000


class StreamProjector(Generic[E]):
    def __init__(
        self,
        stream: AggregatedStream[E],
        partitioner: MessagePartitioner[E],
        stream_wildcards: List[str],
        batch_size: Optional[int] = None,
        lookback_for_gaps_hours: Optional[int] = None,
        out_of_order_policy: Optional[OutOfOrderPolicy] = None,
        on_out_of_order_message: Optional[Callable[[OutOfOrderMessage], None]] = None,
    ):
        """
        Stream projector is responsible for updating an aggregated stream.

        The update process is locked to prevent concurrent updates. Thus, it is
        fine to run the projector in multiple processes.

        Implements: [RunOnNotification][depeche_db.RunOnNotification]
        """
        self.stream = stream
        self.stream_wildcards = stream_wildcards
        self.stream_regexes = [
            _re.compile(
                wildcard.replace("\\", "\\\\").replace(".", "\\.").replace("%", ".*")
            )
            for wildcard in stream_wildcards
        ]
        self.partitioner = partitioner
        self.batch_size = batch_size or 100
        self.lookback_for_gaps_hours = lookback_for_gaps_hours or 6
        self.out_of_order_policy = out_of_order_policy or OutOfOrderPolicy.DELIVER
        self.on_out_of_order_message = on_out_of_order_message
        self._window_start_cache: Optional[WindowStartCache] = None
        # Global positions of the skipped messages which we have reported already
        self._reported_skipped: Set[int] = set()
        self._checked_maxpos_table = False

    def interested_in_notification(self, notification: dict) -> bool:
        # Check if the projector is interested in the notification.
        stream = notification.get("stream")
        if isinstance(stream, str):
            for regex in self.stream_regexes:
                if regex.fullmatch(stream):
                    return True
        return False

    def take_notification_hint(self, notification: dict):
        pass

    @property
    def notification_channel(self) -> str:
        """
        Returns the notification channel name for this projector.
        """
        return self.stream._store._storage.notification_channel

    def run(self, budget: Optional[TimeBudget] = None) -> RunOnNotificationResult:
        """
        Runs the projector once.
        """
        try:
            result = self.update_full(budget=budget)
            if budget and budget.over_budget() and result.more_messages_available:
                return RunOnNotificationResult.WORK_REMAINING
        except _AlreadyUpdating:
            pass
        return RunOnNotificationResult.DONE_FOR_NOW

    def stop(self):
        """
        No-Op on this class.
        """
        pass

    def update_full(self, budget: Optional[TimeBudget] = None) -> FullUpdateResult:
        """
        Updates the projection from the last known position to the current position.

        Messages are merged strictly in the order of their global position (as
        far as they are visible). This is what makes the lookback window safe:
        Everything before the head has been merged, except for messages from
        transactions that had not been committed yet.
        """
        result = 0
        more_messages_available = False
        selection_size = max(_MIN_SELECTION_SIZE, self.batch_size)
        skip_out_of_order = self.out_of_order_policy == OutOfOrderPolicy.SKIP
        delivered_out_of_order: List[SARow] = []
        skipped_out_of_order: List[SARow] = []
        with self.stream._store.engine.connect() as conn:
            cutoff = self.stream._store._storage.get_global_position(conn)
            try:
                conn.execute(
                    _sa.text(
                        f"LOCK TABLE {self.stream._table.name} IN EXCLUSIVE MODE NOWAIT"
                    )
                )
            except _sa.exc.OperationalError as exc:
                if isinstance(exc.orig, PsycoPgLockNotAvailable):
                    raise _AlreadyUpdating(
                        "Cannot update stream projection, because another process is already updating it."
                    )
                raise

            self._check_and_create_maxpos_table(conn)

            # Within one update we never go back behind this position. A message
            # which becomes visible there in the meantime is merged by the next
            # update. It cannot be overtaken by a later message of its stream,
            # because that one is beyond the cutoff.
            last_position = -1
            done = False
            while not done:
                selection = self._select_unmerged_positions(
                    conn, cutoff=cutoff, limit=selection_size, after=last_position
                )
                # A partial selection means that there is nothing left after it.
                done = len(selection) < selection_size
                if selection:
                    last_position = selection[-1].global_position
                out_of_order = {
                    message.global_position
                    for message in selection
                    if message.out_of_order
                }
                if skip_out_of_order:
                    skipped_out_of_order.extend(
                        self._get_message_headers(
                            conn, sorted(out_of_order - self._reported_skipped)
                        )
                    )
                    positions = [
                        message.global_position
                        for message in selection
                        if not message.out_of_order
                    ]
                else:
                    positions = [message.global_position for message in selection]

                over_budget = False
                for start in range(0, len(positions), self.batch_size):
                    batch = positions[start : start + self.batch_size]
                    messages = self._update_batch(conn, batch)
                    result += len(messages)
                    delivered_out_of_order.extend(
                        message
                        for message in messages
                        if message.global_position in out_of_order
                    )
                    LOGGER.debug(
                        f"{self.stream.name}: Batch updated: {len(messages)} messages"
                    )
                    if budget and budget.over_budget():
                        over_budget = True
                        # The last batch of a selection can be shorter than the
                        # batch size, although there are more messages to select.
                        more_messages_available = (
                            len(batch) == self.batch_size
                            or len(selection) == selection_size
                        )
                        break
                if not positions and not done and budget and budget.over_budget():
                    # Everything in this selection was skipped
                    over_budget = True
                    more_messages_available = True
                if over_budget:
                    # Budget exceeded, stop processing
                    done = True
            conn.commit()

        self._report_out_of_order(delivered_out_of_order, delivered=True)
        self._report_out_of_order(skipped_out_of_order, delivered=False)
        self._reported_skipped.update(
            message.global_position for message in skipped_out_of_order
        )
        if self._window_start_cache is not None:
            # Messages before the window cannot be selected again
            window_start = self._window_start_cache.value
            self._reported_skipped = {
                position
                for position in self._reported_skipped
                if position >= window_start
            }
        return FullUpdateResult(result, more_messages_available)

    def _report_out_of_order(self, messages: List[SARow], delivered: bool) -> None:
        if not messages:
            return
        positions = ", ".join(str(message.global_position) for message in messages[:10])
        LOGGER.warning(
            f"{self.stream.name}: {len(messages)} message(s) were found after a later"
            " message of their origin stream had been merged. They were"
            f" {'delivered late' if delivered else 'skipped'}."
            f" Global positions: {positions}{', ...' if len(messages) > 10 else ''}"
        )
        if self.on_out_of_order_message is None:
            return
        for message in messages:
            try:
                self.on_out_of_order_message(
                    OutOfOrderMessage(
                        aggregated_stream=self.stream.name,
                        message_id=message.message_id,
                        stream=message.stream,
                        version=message.version,
                        global_position=message.global_position,
                        added_at=message.added_at,
                        delivered=delivered,
                    )
                )
            except Exception:
                LOGGER.exception(
                    f"{self.stream.name}: on_out_of_order_message failed for message"
                    f" {message.message_id}"
                )

    def _get_message_headers(
        self, conn: SAConnection, positions: List[int]
    ) -> List[SARow]:
        if not positions:
            return []
        message_table = self.stream._store._storage.message_table
        return list(
            conn.execute(
                _sa.select(
                    message_table.c.message_id,
                    message_table.c.stream,
                    message_table.c.version,
                    message_table.c.global_position,
                    message_table.c.added_at,
                )
                .where(message_table.c.global_position.in_(positions))
                .order_by(message_table.c.global_position)
            ).fetchall()
        )

    def _check_and_create_maxpos_table(self, conn: SAConnection) -> None:
        # The maxpos table was only introduced in 0.12.3, so we need to check
        # if it has data and fill it if not.
        if self._checked_maxpos_table:
            return

        if self.stream.get_max_aggregated_stream_positions(conn):
            return

        positions = {
            row.partition: row.max_position
            for row in conn.execute(
                _sa.select(
                    self.stream._table.c.partition,
                    _sa.func.max(self.stream._table.c.position).label("max_position"),
                ).group_by(self.stream._table.c.partition)
            )
        }
        if positions:
            self.stream._update_max_aggregated_stream_positions(
                conn=conn, positions=positions
            )
        self._checked_maxpos_table = True

    def _get_aggregated_stream_head(
        self, conn: SAConnection
    ) -> Optional[AggregatedStreamHead]:
        stream_table = self.stream._table.alias()
        row = conn.execute(
            _sa.select(
                stream_table.c.origin_stream_global_position,
                stream_table.c.origin_stream_added_at,
            )
            .order_by(stream_table.c.origin_stream_global_position.desc())
            .limit(1)
        ).fetchone()
        if row is None:
            return None
        return AggregatedStreamHead(
            global_position=row.origin_stream_global_position,
            added_at=row.origin_stream_added_at,
        )

    def _get_window_start(
        self, conn: SAConnection, head: Optional[AggregatedStreamHead]
    ) -> int:
        """
        Returns the global position from which on we look for unmerged messages.
        """
        if head is None:
            return 0

        cache = self._window_start_cache
        if (
            cache is None
            or head.added_at - cache.head.added_at > _dt.timedelta(hours=1)
            # The head moved backwards: our last update was rolled back or the
            # stream was truncated. The cached value could be too high.
            or head.global_position < cache.head.global_position
        ):
            LOGGER.debug(f"{self.stream.name}: Updating window start")
            cache = WindowStartCache(
                head=head, value=self._find_window_start(conn, head)
            )
            self._window_start_cache = cache
        return cache.value  # type: ignore

    def _find_window_start(self, conn: SAConnection, head: AggregatedStreamHead) -> int:
        """
        Finds the first message that was added after `threshold` and returns the
        position right after its predecessor.

        `added_at` is the start time of the writing transaction. Thus, it does not
        necessarily increase with the global position: A long running transaction
        writes "old" messages at high positions. This is why we must not use the
        last message *before* the threshold.

        The positions directly before the first message can belong to transactions
        which are not committed yet, so they are part of the window.

        The search gives up after `_WINDOW_SEARCH_STEP` messages in a row which
        were added before the threshold.
        """
        threshold = head.added_at - _dt.timedelta(hours=self.lookback_for_gaps_hours)
        message_table = self.stream._store._storage.message_table

        # There is no index on `added_at`, so we walk backwards from the head
        # until there is a whole step without a message inside of the window.
        first_in_window = head.global_position
        upper = head.global_position
        while True:
            step = (
                _sa.select(message_table.c.global_position, message_table.c.added_at)
                .where(message_table.c.global_position < upper)
                .order_by(message_table.c.global_position.desc())
                .limit(_WINDOW_SEARCH_STEP)
                .subquery()
            )
            row = conn.execute(
                _sa.select(
                    _sa.func.min(step.c.global_position).label("lowest"),
                    _sa.func.min(step.c.global_position)
                    .filter(step.c.added_at > threshold)
                    .label("lowest_in_window"),
                )
            ).one()
            if row.lowest_in_window is None:
                break
            first_in_window = row.lowest_in_window
            upper = row.lowest

        predecessor = conn.execute(
            _sa.select(_sa.func.max(message_table.c.global_position)).where(
                message_table.c.global_position < first_in_window
            )
        ).scalar_one_or_none()
        return 0 if predecessor is None else int(predecessor) + 1

    def _select_unmerged_positions(
        self, conn: SAConnection, cutoff: int, limit: int, after: int = -1
    ) -> List[UnmergedMessage]:
        """
        Returns the next messages to be merged, in the order of their global position.

        This has to be a single statement: Within one snapshot, a message is only
        visible if all previous messages of the same stream are visible, too.
        """
        head = self._get_aggregated_stream_head(conn)
        window_start = self._get_window_start(conn, head)
        LOGGER.debug(f"{self.stream.name}: Window start: {window_start}")
        start = max(window_start, after + 1)
        message_table = self.stream._store._storage.message_table
        stream_table = self.stream._table.alias()
        # Compare the positions, not the message IDs, and repeat the range for the
        # stream table: This allows Postgres to merge the two position indexes
        # instead of doing one lookup per message, which is a lot slower.
        is_merged = _sa.exists().where(
            stream_table.c.origin_stream_global_position
            == message_table.c.global_position,
            stream_table.c.origin_stream_global_position >= start,
            stream_table.c.origin_stream_global_position <= cutoff,
        )
        out_of_order: _sa.sql.expression.ColumnElement = _sa.false()
        if head is not None:
            # Only a message before the head can have a later message of its stream
            # which is merged already. The `CASE` makes sure that the subquery is
            # not executed for all the other messages. It uses the index on
            # (stream, version) of the message table.
            later_message = message_table.alias()
            merged_later_message = self.stream._table.alias()
            out_of_order = _sa.case(
                (
                    message_table.c.global_position < head.global_position,
                    _sa.exists().where(
                        later_message.c.stream == message_table.c.stream,
                        later_message.c.version > message_table.c.version,
                        merged_later_message.c.origin_stream_global_position
                        == later_message.c.global_position,
                    ),
                ),
                else_=_sa.false(),
            )
        return [
            UnmergedMessage(
                global_position=row.global_position, out_of_order=row.out_of_order
            )
            for row in conn.execute(
                _sa.select(
                    message_table.c.global_position,
                    out_of_order.label("out_of_order"),
                )
                .where(
                    message_table.c.global_position >= start,
                    message_table.c.global_position <= cutoff,
                    _sa.or_(
                        *[
                            message_table.c.stream.like(wildcard)
                            for wildcard in self.stream_wildcards
                        ]
                    ),
                    ~is_merged,
                )
                .order_by(message_table.c.global_position)
                .limit(limit)
            )
        ]

    def _update_batch(self, conn: SAConnection, positions: List[int]) -> List[SARow]:
        message_table = self.stream._store._storage.message_table
        messages = list(
            conn.execute(
                _sa.select(
                    message_table.c.message_id,
                    message_table.c.stream,
                    message_table.c.version,
                    message_table.c.message,
                    message_table.c.global_position,
                    message_table.c.added_at,
                )
                .where(message_table.c.global_position.in_(positions))
                .order_by(message_table.c.global_position)
            ).fetchall()
        )
        if messages:
            self._add(conn, messages)
        return messages

    def _add(self, conn: SAConnection, messages: List[SARow]) -> None:
        positions = self.stream.get_max_aggregated_stream_positions(conn)

        rows = []
        updated_positions = {}
        for message_id, stream, version, message, global_position, added_at in messages:
            message = StoredMessage(
                message_id=message_id,
                stream=stream,
                version=version,
                message=self.stream._store._serializer.deserialize(message),
                global_position=global_position,
                added_at=added_at,
            )
            partition = self.partitioner.get_partition(message)
            if partition < 0:
                raise ValueError("partition must be >= 0")
            position = positions.get(partition, -1) + 1
            positions[partition] = position
            updated_positions[partition] = position
            rows.append(
                (
                    message_id,
                    stream,
                    version,
                    partition,
                    position,
                    message.message.get_message_time(),
                    global_position,
                    added_at,
                )
            )

        conn.execute(self.stream._table.insert().values(rows))
        self.stream._update_max_aggregated_stream_positions(
            conn=conn, positions=updated_positions
        )
