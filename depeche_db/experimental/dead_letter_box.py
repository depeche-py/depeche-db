import logging as _logging
from typing import Generic, Protocol, TypeVar

from depeche_db._interfaces import ErrorAction, MessageProtocol, SubscriptionMessage

from .._subscription import SubscriptionErrorHandler

E = TypeVar("E", bound=MessageProtocol)

_logger = _logging.getLogger("depeche_db.dead_letter_box")


class DeadLetterQueue(Protocol, Generic[E]):
    def append(self, error: Exception, message: SubscriptionMessage[E]) -> None:
        raise NotImplementedError()


class DeadLetterBoxSubscriptionErrorHandler(SubscriptionErrorHandler[E], Generic[E]):
    def __init__(self, queue: DeadLetterQueue[E]) -> None:
        self._queue = queue

    def handle_error(
        self, error: Exception, message: SubscriptionMessage[E]
    ) -> ErrorAction:
        message_desc = (
            f"{message.stored_message.message_id}:"
            f"{message.stored_message.message.__class__.__name__}"
        )
        try:
            self._queue.append(message=message, error=error)
        except Exception:
            # Not dead-lettered: the exception propagates and the message is
            # retried. Log the original error, it would otherwise only show up
            # as the context of the queue error.
            _logger.error(
                "Error while handling message %s, and failed to move it to the "
                "dead letter queue",
                message_desc,
                exc_info=error,
            )
            raise
        _logger.error(
            "Error while handling message %s, moved it to the dead letter queue",
            message_desc,
            exc_info=error,
        )
        return ErrorAction.IGNORE
