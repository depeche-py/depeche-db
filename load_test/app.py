"""
The application under test. Runs inside of the containers started by `run.py`.

    python app.py init     create all tables
    python app.py worker   two projectors and four consumers in a ThreadedExecutor
    python app.py writer   write messages until SIGTERM
"""

import os
import random
import signal
import sys
import threading
import time
import uuid
import zlib
from datetime import datetime

import pydantic
import sqlalchemy as sa

from depeche_db import MessageHandlerRegister, MessageStore, SubscriptionMessage
from depeche_db._subscription import AckStrategy
from depeche_db.experimental.threaded_executor import ThreadedExecutor
from depeche_db.tools import PydanticMessageSerializer

DSN = f"postgresql+psycopg://postgres:x@{os.environ['DB_HOST']}/postgres"
HOUR = float(os.environ["HOUR_SECONDS"])  # length of a simulated hour
WARMUP = float(os.environ["WARMUP_SECONDS"])
OVERLOAD = float(os.environ["OVERLOAD_SECONDS"])
RATE = float(os.environ["RATE"])  # target messages/second during the overload
BASE_RATE = 40.0  # messages/second before and after
WRITER_THREADS = 30

STREAMS = {"all_events": "%", "company": "company-%"}

engine = sa.create_engine(
    DSN, pool_size=40, pool_timeout=60, connect_args={"prepare_threshold": None}
)


class Changed(pydantic.BaseModel):
    message_id: uuid.UUID = pydantic.Field(default_factory=uuid.uuid4)
    at: datetime = pydantic.Field(default_factory=datetime.utcnow)
    payload: str = "x" * 300

    def get_message_id(self) -> uuid.UUID:
        return self.message_id

    def get_message_time(self) -> datetime:
        return self.at


class ByStream:
    def get_partition(self, message) -> int:
        return zlib.crc32(message.stream.encode()) % 20


def make_consumer(name: str) -> MessageHandlerRegister:
    """A consumer which records every message it gets"""
    register: MessageHandlerRegister = MessageHandlerRegister()

    @register.register
    def handle(message: SubscriptionMessage[Changed]):
        stored = message.stored_message
        with engine.begin() as conn:
            conn.execute(
                sa.text(
                    "INSERT INTO handled (consumer, stream, version) VALUES (:c, :s, :v)"
                ),
                {"c": name, "s": stored.stream, "v": stored.version},
            )

    return register


def build():
    store: MessageStore = MessageStore(
        name="main", engine=engine, serializer=PydanticMessageSerializer(Changed)
    )
    handlers: list = []
    for name, wildcard in STREAMS.items():
        stream = store.aggregated_stream(
            name=name,
            partitioner=ByStream(),
            stream_wildcards=[wildcard],
            update_batch_size=100,
            lookback_for_gaps_hours=HOUR / 3600,  # type: ignore
        )
        handlers.append(stream.projector)
        for i in (1, 2):
            subscription = stream.subscription(
                name=f"{name}_c{i}",
                handlers=make_consumer(f"{name}_c{i}"),
                batch_size=100,
                ack_strategy=AckStrategy.BATCHED,
            )
            handlers.append(subscription.runner)
    return store, handlers


def init():
    with engine.begin() as conn:
        conn.execute(
            sa.text(
                "CREATE TABLE handled "
                "(id bigserial PRIMARY KEY, consumer text, stream text, version int)"
            )
        )
    build()


def worker():
    _, handlers = build()
    executor = ThreadedExecutor(db_dsn=DSN)
    for handler in handlers:
        executor.register(handler)
    executor.run()


def writer():
    store, _ = build()
    started_at = time.time()
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    recent_companies: list = []
    lock = threading.Lock()

    def write_one(rnd: random.Random):
        x = rnd.random()
        if x < 0.02 and recent_companies:
            # Somebody edits a company that has been touched before. This is the
            # message which the old code merged too early.
            with lock:
                stream = rnd.choice(recent_companies)
        elif x < 0.70:
            # One message per company, like in a backfill
            stream = f"company-{uuid.uuid4()}"
        elif x < 0.85:
            stream = f"case-{rnd.randrange(4000)}"
        else:
            stream = f"project-{uuid.uuid4()}"
        store.write(stream=stream, message=Changed())
        if stream.startswith("company-"):
            with lock:
                recent_companies.append(stream)
                if len(recent_companies) > 4000:
                    del recent_companies[:1000]

    def write_loop(seed: int):
        rnd = random.Random(seed)
        next_at = time.time()
        while not stop.is_set():
            overload = WARMUP < time.time() - started_at < WARMUP + OVERLOAD
            write_one(rnd)
            next_at += WRITER_THREADS / (RATE if overload else BASE_RATE)
            delay = next_at - time.time()
            if delay > 0:
                stop.wait(delay)
            elif delay < -1:
                next_at = time.time()

    def slow_transactions():
        # Late commits: This is what the lookback is for. They are open for up to
        # 1/6 of the lookback.
        rnd = random.Random(99)
        while not stop.is_set():
            with engine.connect() as conn:
                for _ in range(3):
                    store.write(
                        stream=f"company-slow-{uuid.uuid4()}",
                        message=Changed(),
                        conn=conn,
                    )
                stop.wait(rnd.uniform(HOUR / 60, HOUR / 6))
                conn.commit()

    threads = [
        threading.Thread(target=write_loop, args=(seed,))
        for seed in range(WRITER_THREADS)
    ]
    threads.append(threading.Thread(target=slow_transactions))
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()


if __name__ == "__main__":
    {"init": init, "worker": worker, "writer": writer}[sys.argv[1]]()
