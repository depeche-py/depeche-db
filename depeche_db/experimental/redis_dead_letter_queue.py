import dataclasses
import datetime as _dt
import inspect
import json
import uuid as _uuid
import warnings
from typing import Any, Awaitable, Generic, List, Optional, TypeVar, Union

import redis as _redis

from depeche_db._interfaces import MessageProtocol, SubscriptionMessage
from depeche_db.experimental.dead_letter_box import DeadLetterQueue

E = TypeVar("E", bound=MessageProtocol)

# Version of the JSON payload stored in Redis. Readers ignore unknown keys,
# so adding fields is backwards compatible; bump this only for breaking changes.
_SCHEMA_VERSION = 1


@dataclasses.dataclass
class DeadLetter:
    subscription_key: str
    partition: int
    position: int
    stream: str
    stream_version: int
    message_type: str
    message_id: _uuid.UUID
    error: str
    failed_at: _dt.datetime


def _effective_socket_timeout(redis: _redis.Redis) -> Any:
    """
    The socket timeout connections of `redis` will use. Clients built via
    `from_url` do not carry the key in `connection_kwargs`, so fall back to the
    default of the connection class.
    """
    pool = redis.connection_pool
    if "socket_timeout" in pool.connection_kwargs:
        return pool.connection_kwargs["socket_timeout"]
    for klass in pool.connection_class.__mro__:
        if "__init__" not in vars(klass):
            continue
        param = inspect.signature(klass.__init__).parameters.get("socket_timeout")
        if param is not None:
            return param.default
    return 0  # unknown connection class: do not warn


class RedisDeadLetterQueue(DeadLetterQueue[E], Generic[E]):
    """
    Dead letter queue stored in a Redis list (one per subscription).

    The Redis client should have `socket_timeout` and `socket_connect_timeout`
    set (redis-py >= 8 defaults both to 5s; redis-py 7 has no timeout). Without
    a timeout, appending blocks indefinitely when Redis stops responding, which
    stalls the subscription without any error or log.

    Draining (`read`/`pop`) assumes a single consumer: `pop` removes the entry
    before the caller has handled it, and `read` followed by `pop` is not
    atomic.
    """

    def __init__(
        self,
        subscription_key: str,
        redis: _redis.Redis,
        key_prefix: Optional[str] = None,
    ):
        self.subscription_key = subscription_key
        self.key_prefix = key_prefix
        if key_prefix:
            self._write_key = f"{key_prefix}-depeche-dlq-{subscription_key}"
        else:
            self._write_key = f"depeche-dlq-{subscription_key}"
        self._redis = redis
        if _effective_socket_timeout(redis) is None:
            warnings.warn(
                "Redis client passed to RedisDeadLetterQueue has no socket_timeout; "
                "appending will block indefinitely if Redis stops responding",
                stacklevel=2,
            )

    def append(self, error: Exception, message: SubscriptionMessage[E]) -> None:
        self._redis.rpush(
            self._write_key,
            json.dumps(
                {
                    "v": _SCHEMA_VERSION,
                    "partition": message.partition,
                    "position": message.position,
                    "stream": message.stored_message.stream,
                    "stream_version": message.stored_message.version,
                    "message_type": message.stored_message.message.__class__.__name__,
                    "message_id": str(message.stored_message.message_id),
                    "error": repr(error),
                    "failed_at": _dt.datetime.now(_dt.timezone.utc).isoformat(),
                }
            ),
        )

    def length(self) -> int:
        return self._redis.llen(self._write_key)

    def read(self, limit: int = 10) -> List[DeadLetter]:
        if limit <= 0:
            raise ValueError(f"limit must be positive, got {limit}")
        result = self._redis.lrange(self._write_key, 0, limit - 1)
        assert not isinstance(result, Awaitable)
        return [self._parse(item) for item in result]

    def pop(self) -> Optional[DeadLetter]:
        """
        Remove and return the oldest entry. The entry is gone from Redis once
        this returns, so it is lost if the caller fails to handle it.
        """
        item = self._redis.lpop(self._write_key)
        assert not isinstance(item, Awaitable)
        if item is None:
            return None
        # list only gets here if we query more than one
        assert not isinstance(item, list)
        return self._parse(item)

    def _parse(self, item: Union[str, bytes]) -> DeadLetter:
        # Read known keys explicitly so that entries written by a newer
        # version (with additional keys) can still be read.
        parsed = json.loads(item)
        return DeadLetter(
            subscription_key=self.subscription_key,
            partition=parsed["partition"],
            position=parsed["position"],
            stream=parsed["stream"],
            stream_version=parsed["stream_version"],
            message_type=parsed["message_type"],
            message_id=_uuid.UUID(parsed["message_id"]),
            error=parsed["error"],
            failed_at=_dt.datetime.fromisoformat(parsed["failed_at"]),
        )
