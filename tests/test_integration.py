import asyncio
import collections.abc
import contextlib
import typing
import uuid

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.consumer.group_coordinator import GroupCoordinator
from aiokafka.errors import GroupLoadInProgressError, MessageSizeTooLargeError
from aiokafka.protocol.commit import OffsetCommitRequest, OffsetCommitResponse_v2
from aiokafka.structs import TopicPartition
from faststream import BaseMiddleware, ContextRepo, FastStream
from faststream.asgi import AsgiFastStream
from faststream.exceptions import AckMessage, NackMessage, StopApplication
from faststream.kafka import KafkaBroker, KafkaMessage, KafkaRouter
from faststream.middlewares import AckPolicy

from faststream_concurrent_aiokafka import (
    KafkaConcurrentProcessingMiddleware,
    initialize_concurrent_processing,
    stop_concurrent_processing,
)
from faststream_concurrent_aiokafka._pending_state import RedeliveryBoundary
from faststream_concurrent_aiokafka.batch_committer import KafkaBatchCommitter, KafkaCommitTask


CONSUMER_READY_SLEEP = 1.5  # let consumer join the group and get partition assignment
POLL_SLEEP = 3.0  # wait for messages to be consumed after publish


def _topic(prefix: str = "t") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def _broker(bootstrap_servers: str) -> KafkaBroker:
    broker: typing.Final = KafkaBroker(bootstrap_servers)
    broker.add_middleware(KafkaConcurrentProcessingMiddleware)
    return broker


async def _create_topic(
    bootstrap_servers: str, topic: str, config: dict[str, str] | None = None, *, partitions: int = 1
) -> None:
    """Pre-create a topic so leader election completes before we publish."""
    admin: typing.Final = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers)
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(name=topic, num_partitions=partitions, replication_factor=1, topic_configs=config)]
        )
    finally:
        await admin.close()


async def test_faststream_real_kafka_no_middleware(kafka_bootstrap_servers: str) -> None:
    processed: typing.Final[list[dict[str, int]]] = []
    topic: typing.Final = _topic("smoke")
    broker: typing.Final = KafkaBroker(kafka_bootstrap_servers)

    @broker.subscriber(topic, group_id="smoke-group", auto_offset_reset="earliest")
    async def handler(msg: dict[str, int]) -> None:
        processed.append(msg)

    await _create_topic(kafka_bootstrap_servers, topic)
    async with broker:
        await broker.start()
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        await broker.publish({"id": 99}, topic=topic)
        await asyncio.sleep(POLL_SLEEP)

    assert len(processed) == 1
    assert processed[0]["id"] == 99


async def test_real_kafka_basic_processing(kafka_bootstrap_servers: str) -> None:
    processed: typing.Final[list[dict[str, int]]] = []
    topic: typing.Final = _topic("basic")
    broker: typing.Final = _broker(kafka_bootstrap_servers)

    @broker.subscriber(topic, group_id="basic-group", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(msg: dict[str, int]) -> None:
        processed.append(msg)

    await _create_topic(kafka_bootstrap_servers, topic)
    async with broker:
        await broker.start()
        await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=10, commit_batch_timeout_sec=5, concurrency_limit=5
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            await broker.publish({"id": 1}, topic=topic)
            await asyncio.sleep(POLL_SLEEP)
        finally:
            await stop_concurrent_processing(broker.context)

    assert len(processed) == 1
    assert processed[0]["id"] == 1


async def test_real_kafka_concurrent_processing(kafka_bootstrap_servers: str) -> None:
    """Messages are dispatched as concurrent tasks — handler invocations overlap."""
    timestamps: typing.Final[list[tuple[str, int, float]]] = []
    topic: typing.Final = _topic("concurrent")
    n_messages: typing.Final = 5
    broker: typing.Final = _broker(kafka_bootstrap_servers)

    @broker.subscriber(topic, group_id="concurrent-group", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(msg: dict[str, int]) -> None:
        loop: typing.Final = asyncio.get_event_loop()
        timestamps.append(("start", msg["id"], loop.time()))
        await asyncio.sleep(0.5)
        timestamps.append(("end", msg["id"], loop.time()))

    await _create_topic(kafka_bootstrap_servers, topic)
    async with broker:
        await broker.start()
        await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=10, commit_batch_timeout_sec=5, concurrency_limit=100
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            for i in range(n_messages):
                await broker.publish({"id": i}, topic=topic)
            await asyncio.sleep(POLL_SLEEP + 0.5 * n_messages)
        finally:
            await stop_concurrent_processing(broker.context)

    starts: typing.Final = [t for t in timestamps if t[0] == "start"]
    ends: typing.Final = [t for t in timestamps if t[0] == "end"]
    assert len(starts) == n_messages
    last_start: typing.Final = max(s[2] for s in starts)
    first_end: typing.Final = min(e[2] for e in ends)
    assert last_start < first_end, "Messages were not processed concurrently"


async def test_real_kafka_concurrency_limit(kafka_bootstrap_servers: str) -> None:
    concurrent: typing.Final = [0]
    max_concurrent: typing.Final = [0]
    limit: typing.Final = 2
    topic: typing.Final = _topic("limited")
    broker: typing.Final = _broker(kafka_bootstrap_servers)

    @broker.subscriber(topic, group_id="limited-group", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(_msg: dict[str, int]) -> None:
        concurrent[0] += 1
        max_concurrent[0] = max(max_concurrent[0], concurrent[0])
        await asyncio.sleep(0.3)
        concurrent[0] -= 1

    await _create_topic(kafka_bootstrap_servers, topic)
    async with broker:
        await broker.start()
        await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=10, commit_batch_timeout_sec=5, concurrency_limit=limit
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            for i in range(8):
                await broker.publish({"id": i}, topic=topic)
            await asyncio.sleep(POLL_SLEEP + 1.5)
        finally:
            await stop_concurrent_processing(broker.context)

    assert max_concurrent[0] <= limit, f"Concurrency limit exceeded: {max_concurrent[0]} > {limit}"
    assert max_concurrent[0] > 1, "Expected concurrent execution but got sequential"


async def test_real_kafka_handler_exception_consumer_continues(kafka_bootstrap_servers: str) -> None:
    """A handler exception must not crash the consumer — subsequent messages are processed."""
    processed: typing.Final[list[dict[str, int]]] = []
    topic: typing.Final = _topic("excepts")
    broker: typing.Final = _broker(kafka_bootstrap_servers)

    @broker.subscriber(topic, group_id="excepts-group", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(msg: dict[str, int]) -> None:
        if msg["id"] == 1:
            msg_0 = "intentional failure"
            raise ValueError(msg_0)
        processed.append(msg)

    await _create_topic(kafka_bootstrap_servers, topic)
    async with broker:
        await broker.start()
        await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=10, commit_batch_timeout_sec=5, concurrency_limit=5
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            await broker.publish({"id": 1}, topic=topic)
            await broker.publish({"id": 2}, topic=topic)
            await asyncio.sleep(POLL_SLEEP)
        finally:
            await stop_concurrent_processing(broker.context)

    assert len(processed) == 1
    assert processed[0]["id"] == 2


async def test_real_kafka_concurrency_limit_reached(kafka_bootstrap_servers: str) -> None:
    """When all semaphore slots are saturated, subsequent messages queue and are still processed."""
    limit: typing.Final = 2
    n_messages: typing.Final = limit + 2  # force two messages to wait for a free slot
    topic: typing.Final = _topic("saturated")
    broker: typing.Final = _broker(kafka_bootstrap_servers)
    start_times: typing.Final[list[float]] = []
    completed: typing.Final[list[int]] = []

    @broker.subscriber(topic, group_id="saturated-group", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(msg: dict[str, int]) -> None:
        start_times.append(asyncio.get_event_loop().time())
        await asyncio.sleep(0.5)
        completed.append(msg["id"])

    await _create_topic(kafka_bootstrap_servers, topic)
    async with broker:
        await broker.start()
        await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=10, commit_batch_timeout_sec=5, concurrency_limit=limit
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            for i in range(n_messages):
                await broker.publish({"id": i}, topic=topic)
            # enough time for all messages to be processed despite queuing
            await asyncio.sleep(POLL_SLEEP + 0.5 * n_messages)
        finally:
            await stop_concurrent_processing(broker.context)

    assert len(completed) == n_messages, f"Expected {n_messages} completed, got {len(completed)}"
    # The 3rd start must happen after at least one of the first two finished (~0.5 s later)
    start_times_sorted = sorted(start_times)
    first_wave_end = start_times_sorted[0] + 0.5
    assert start_times_sorted[limit] >= first_wave_end - 0.1, (
        "3rd task started before limit freed — semaphore not enforced at saturation"
    )


async def test_real_kafka_multiple_subscribers(kafka_bootstrap_servers: str) -> None:
    """Multiple subscribers on different topics share one broker and process messages concurrently."""
    topic_a: typing.Final = _topic("multi-a")
    topic_b: typing.Final = _topic("multi-b")
    broker: typing.Final = _broker(kafka_bootstrap_servers)
    processed_a: typing.Final[list[int]] = []
    processed_b: typing.Final[list[int]] = []
    n_each: typing.Final = 3

    @broker.subscriber(topic_a, group_id="multi-group-a", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler_a(msg: dict[str, int]) -> None:
        processed_a.append(msg["id"])

    @broker.subscriber(topic_b, group_id="multi-group-b", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler_b(msg: dict[str, int]) -> None:
        processed_b.append(msg["id"])

    await _create_topic(kafka_bootstrap_servers, topic_a)
    await _create_topic(kafka_bootstrap_servers, topic_b)
    async with broker:
        await broker.start()
        await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=10, commit_batch_timeout_sec=5, concurrency_limit=100
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            for i in range(n_each):
                await broker.publish({"id": i}, topic=topic_a)
                await broker.publish({"id": i}, topic=topic_b)
            await asyncio.sleep(POLL_SLEEP)
        finally:
            await stop_concurrent_processing(broker.context)

    assert len(processed_a) == n_each, f"topic_a: expected {n_each}, got {len(processed_a)}"
    assert len(processed_b) == n_each, f"topic_b: expected {n_each}, got {len(processed_b)}"
    assert sorted(processed_a) == list(range(n_each))
    assert sorted(processed_b) == list(range(n_each))


async def test_real_kafka_shutdown_cancels_in_flight_tasks(kafka_bootstrap_servers: str) -> None:
    """stop_concurrent_processing cancels in-flight tasks; their offsets are redelivered (at-least-once)."""
    topic: typing.Final = _topic("shutdown-cancel")
    group: typing.Final = f"shutdown-cancel-group-{uuid.uuid4().hex[:6]}"
    await _create_topic(kafka_bootstrap_servers, topic)

    # Phase 1: dispatch a handler that blocks; stop() while it is genuinely in-flight.
    started: typing.Final = asyncio.Event()
    cancelled_seen: typing.Final[list[bool]] = []
    completed_phase1: typing.Final[list[int]] = []

    broker1: typing.Final = _broker(kafka_bootstrap_servers)

    @broker1.subscriber(topic, group_id=group, auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler1(msg: dict[str, int]) -> None:
        started.set()
        try:
            await asyncio.sleep(30)  # far longer than the test window
            completed_phase1.append(msg["id"])  # pragma: no cover  # unreachable: always cancelled first
        except asyncio.CancelledError:
            cancelled_seen.append(True)
            raise

    async with broker1:
        await broker1.start()
        await initialize_concurrent_processing(
            context=broker1.context, commit_batch_size=10, commit_batch_timeout_sec=5, concurrency_limit=5
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        await broker1.publish({"id": 1}, topic=topic)
        await asyncio.wait_for(started.wait(), timeout=POLL_SLEEP)
        # Stop while the handler is still sleeping → it must be cancelled, not awaited.
        await stop_concurrent_processing(broker1.context)

    assert cancelled_seen == [True], "in-flight task was not cancelled on stop"
    assert completed_phase1 == [], "handler completed despite shutdown cancellation"

    # Phase 2: restart with the same group id → the uncommitted message is redelivered.
    replayed: typing.Final[list[int]] = []
    broker2: typing.Final = _broker(kafka_bootstrap_servers)

    @broker2.subscriber(topic, group_id=group, auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler2(msg: dict[str, int]) -> None:
        replayed.append(msg["id"])

    async with broker2:
        await broker2.start()
        await initialize_concurrent_processing(
            context=broker2.context, commit_batch_size=10, commit_batch_timeout_sec=2, concurrency_limit=5
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            await asyncio.sleep(POLL_SLEEP)
            assert replayed == [1], f"cancelled message was not redelivered: {replayed}"
        finally:
            await stop_concurrent_processing(broker2.context)


async def test_real_kafka_multi_subscriber_commits_all_offsets(kafka_bootstrap_servers: str) -> None:
    """Offsets for all subscribers are committed — regression for single-consumer assumption in batch committer.

    With AckPolicy.MANUAL, enable_auto_commit=False; the batch committer is the sole
    commit mechanism. After a clean stop, restarting with the same group IDs must replay
    zero messages — proving both consumers' offsets were committed.
    """
    topic_a: typing.Final = _topic("commit-a")
    topic_b: typing.Final = _topic("commit-b")
    group_a: typing.Final = f"commit-group-a-{uuid.uuid4().hex[:6]}"
    group_b: typing.Final = f"commit-group-b-{uuid.uuid4().hex[:6]}"
    n_each: typing.Final = 3

    await _create_topic(kafka_bootstrap_servers, topic_a)
    await _create_topic(kafka_bootstrap_servers, topic_b)

    # Phase 1: consume messages; batch committer commits offsets for both consumers
    processed_a: typing.Final[list[int]] = []
    processed_b: typing.Final[list[int]] = []

    broker1: typing.Final = _broker(kafka_bootstrap_servers)

    @broker1.subscriber(topic_a, group_id=group_a, auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler_a(msg: dict[str, int]) -> None:
        processed_a.append(msg["id"])

    @broker1.subscriber(topic_b, group_id=group_b, auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler_b(msg: dict[str, int]) -> None:
        processed_b.append(msg["id"])

    async with broker1:
        await broker1.start()
        await initialize_concurrent_processing(
            context=broker1.context, commit_batch_size=10, commit_batch_timeout_sec=2, concurrency_limit=5
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            for i in range(n_each):
                await broker1.publish({"id": i}, topic=topic_a)
                await broker1.publish({"id": i}, topic=topic_b)
            await asyncio.sleep(POLL_SLEEP)
        finally:
            await stop_concurrent_processing(broker1.context)

    assert len(processed_a) == n_each, f"phase 1: topic_a expected {n_each}, got {len(processed_a)}"
    assert len(processed_b) == n_each, f"phase 1: topic_b expected {n_each}, got {len(processed_b)}"

    # Phase 2: restart with same group IDs; if offsets were committed, nothing replays
    replayed_a: typing.Final[list[int]] = []
    replayed_b: typing.Final[list[int]] = []

    broker2: typing.Final = _broker(kafka_bootstrap_servers)

    @broker2.subscriber(topic_a, group_id=group_a, auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler_a2(msg: dict[str, int]) -> None:  # pragma: no cover - runs only on a replay; asserted empty below
        replayed_a.append(msg["id"])

    @broker2.subscriber(topic_b, group_id=group_b, auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler_b2(msg: dict[str, int]) -> None:  # pragma: no cover - runs only on a replay; asserted empty below
        replayed_b.append(msg["id"])

    async with broker2:
        await broker2.start()
        await initialize_concurrent_processing(
            context=broker2.context, commit_batch_size=10, commit_batch_timeout_sec=2, concurrency_limit=5
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            await asyncio.sleep(POLL_SLEEP)
            assert replayed_a == [], f"topic_a messages replayed after clean stop: {replayed_a}"
            assert replayed_b == [], f"topic_b messages replayed after clean stop: {replayed_b}"
        finally:
            await stop_concurrent_processing(broker2.context)


async def test_middleware_on_router(kafka_bootstrap_servers: str) -> None:
    """Middleware set on a KafkaRouter (not broker-level) routes messages through concurrent handler."""
    processed: typing.Final[list[dict[str, int]]] = []
    topic: typing.Final = _topic("router-mw")
    # Plain broker — no broker-level middleware; middleware is scoped to the router
    broker: typing.Final = KafkaBroker(kafka_bootstrap_servers)
    router: typing.Final = KafkaRouter(middlewares=[KafkaConcurrentProcessingMiddleware])

    @router.subscriber(topic, group_id="router-mw-group", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(msg: dict[str, int]) -> None:
        processed.append(msg)

    broker.include_router(router)

    await _create_topic(kafka_bootstrap_servers, topic)
    async with broker:
        await broker.start()
        await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=10, commit_batch_timeout_sec=5, concurrency_limit=5
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            await broker.publish({"id": 7}, topic=topic)
            await asyncio.sleep(POLL_SLEEP)
        finally:
            await stop_concurrent_processing(broker.context)

    assert len(processed) == 1
    assert processed[0]["id"] == 7


async def test_asgi_faststream_basic_processing(kafka_bootstrap_servers: str) -> None:
    """AsgiFastStream lifespan initialises and stops concurrent processing correctly."""
    processed: typing.Final[list[dict[str, int]]] = []
    topic: typing.Final = _topic("asgi")
    broker: typing.Final = _broker(kafka_bootstrap_servers)

    @broker.subscriber(topic, group_id="asgi-group", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(msg: dict[str, int]) -> None:
        processed.append(msg)

    @contextlib.asynccontextmanager
    async def lifespan(_context: ContextRepo) -> collections.abc.AsyncGenerator[None]:
        # AsgiFastStream injects its own app-level context, which is separate from
        # broker.context. Use broker.context explicitly so the middleware can find
        # the handler via self.context.
        await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=10, commit_batch_timeout_sec=5, concurrency_limit=5
        )
        try:
            yield
        finally:
            await stop_concurrent_processing(broker.context)

    app: typing.Final = AsgiFastStream(broker, lifespan=lifespan)

    await _create_topic(kafka_bootstrap_servers, topic)
    async with app.start_lifespan_context():
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        await broker.publish({"id": 42}, topic=topic)
        await asyncio.sleep(POLL_SLEEP)

    assert len(processed) == 1
    assert processed[0]["id"] == 42


async def test_real_kafka_stop_application_from_inner_middleware_does_not_kill_the_app(
    kafka_bootstrap_servers: str,
) -> None:
    """A middleware registered after ours raising StopApplication must not tear down the loop.

    StopApplication subclasses SystemExit; asyncio re-raises that out of the task and into
    the event loop. Before the control-signal shield this killed the application, abandoning
    in-flight tasks and their offsets.
    """
    processed: typing.Final[list[dict[str, int]]] = []
    topic: typing.Final = _topic("stopapp")
    broker: typing.Final = _broker(kafka_bootstrap_servers)
    n_messages: typing.Final = 3
    seen = 0

    class RaiseStopApplicationOnFirst(BaseMiddleware):
        """Raises on the first message only, so later ones prove the app kept working."""

        async def consume_scope(
            self,
            call_next: typing.Callable[[typing.Any], typing.Awaitable[typing.Any]],
            msg: typing.Any,  # noqa: ANN401
        ) -> typing.Any:  # noqa: ANN401
            nonlocal seen
            seen += 1
            if seen == 1:
                raise StopApplication
            return await call_next(msg)

    # Added AFTER the concurrent middleware, so it is INNER: it runs inside the
    # coroutine that KafkaConcurrentProcessingMiddleware dispatches as a task.
    broker.add_middleware(RaiseStopApplicationOnFirst)

    @broker.subscriber(topic, group_id="stopapp-group", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(msg: dict[str, int]) -> None:
        processed.append(msg)

    await _create_topic(kafka_bootstrap_servers, topic)
    async with broker:
        await broker.start()
        concurrent_handler: typing.Final = await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=1, commit_batch_timeout_sec=1, concurrency_limit=5
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            for message_id in range(n_messages):
                await broker.publish({"id": message_id}, topic=topic)
            await asyncio.sleep(POLL_SLEEP)

            # Reaching here at all means the loop survived. is_healthy additionally proves
            # the committer's background task was not taken down with it.
            assert concurrent_handler.is_healthy
        finally:
            await stop_concurrent_processing(broker.context)

    # The signal was raised for the first message and swallowed the handler call for it.
    # Every later message still reached the handler: the application kept consuming after
    # the signal that used to kill it. This is the regression, not merely "the loop is alive".
    assert seen == n_messages
    assert sorted(m["id"] for m in processed) == [1, 2]


async def test_real_kafka_direct_ack_from_handler_is_refused(kafka_bootstrap_servers: str) -> None:
    """A handler calling msg.ack() is refused, and the consumer keeps working.

    The bare consumer.commit() that ack() would have issued commits the consumer's current
    fetch position past every in-flight task, silently losing messages. The guard turns that
    into a RuntimeError, which fails only the offending message.
    """
    processed: typing.Final[list[dict[str, int]]] = []
    errors: typing.Final[list[str]] = []
    topic: typing.Final = _topic("directack")
    broker: typing.Final = _broker(kafka_bootstrap_servers)

    @broker.subscriber(topic, group_id="directack-group", auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(msg: dict[str, int], message: KafkaMessage) -> None:
        if msg["id"] == 0:
            try:
                await message.ack()
            except RuntimeError as exc:
                errors.append(str(exc))
                raise
        processed.append(msg)

    await _create_topic(kafka_bootstrap_servers, topic)
    async with broker:
        await broker.start()
        concurrent_handler: typing.Final = await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=1, commit_batch_timeout_sec=1, concurrency_limit=5
        )
        await asyncio.sleep(CONSUMER_READY_SLEEP)
        try:
            for message_id in range(3):
                await broker.publish({"id": message_id}, topic=topic)
            await asyncio.sleep(POLL_SLEEP)
            assert concurrent_handler.is_healthy
        finally:
            await stop_concurrent_processing(broker.context)

    # Message 0 was refused and never completed; 1 and 2 processed normally.
    assert len(errors) == 1
    assert "Do not call `message.ack()`" in errors[0]
    assert sorted(m["id"] for m in processed) == [1, 2]


async def _committed_offsets(bootstrap_servers: str, group_id: str) -> dict[int, int]:
    admin: typing.Final = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers)
    await admin.start()
    try:
        offsets: typing.Final = await admin.list_consumer_group_offsets(group_id)
    finally:
        await admin.close()
    return {tp.partition: meta.offset for tp, meta in offsets.items() if meta.offset >= 0}


async def _wait_for_committed_offsets(bootstrap_servers: str, group: str, expected: dict[int, int]) -> None:
    while True:
        await asyncio.sleep(0.05)
        if await _committed_offsets(bootstrap_servers, group) == expected:
            return


async def _join_group_and_wait_for_commit(bootstrap_servers: str, topic: str, group: str) -> dict[int, int]:
    """Join `group` with a second member, forcing a rebalance, and poll until an offset is committed."""
    broker: typing.Final = KafkaBroker(bootstrap_servers)

    @broker.subscriber(topic, group_id=group, auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(_msg: dict[str, int]) -> None: ...

    async with broker:
        await broker.start()
        deadline: typing.Final = asyncio.get_running_loop().time() + 20
        committed: dict[int, int] = {}
        while not committed and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.5)
            committed = await _committed_offsets(bootstrap_servers, group)
        return committed


async def test_real_kafka_attached_listener_commits_on_rebalance(kafka_bootstrap_servers: str) -> None:
    """The listener attached by initialize_concurrent_processing flushes finished work when a member joins.

    The batch size and timeout are far out of reach, so the only thing that can commit the offset
    while both brokers are running is the revoke callback.
    """
    topic: typing.Final = _topic("rebalance")
    group: typing.Final = f"rebalance-group-{uuid.uuid4().hex[:6]}"
    processed: typing.Final = asyncio.Event()
    broker: typing.Final = _broker(kafka_bootstrap_servers)
    FastStream(broker)

    @broker.subscriber(topic, group_id=group, auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL)
    async def handler(_msg: dict[str, int]) -> None:
        processed.set()

    await _create_topic(kafka_bootstrap_servers, topic)
    async with broker:
        await initialize_concurrent_processing(
            context=broker.context, commit_batch_size=100, commit_batch_timeout_sec=600, concurrency_limit=5
        )
        try:
            await broker.start()
            await asyncio.sleep(CONSUMER_READY_SLEEP)
            await broker.publish({"id": 1}, topic=topic)
            await asyncio.wait_for(processed.wait(), timeout=POLL_SLEEP)
            assert await _committed_offsets(kafka_bootstrap_servers, group) == {}

            # A separate task keeps Python 3.11's coverage tracer on this frame once the second broker stops.
            joined: typing.Final = asyncio.create_task(
                _join_group_and_wait_for_commit(kafka_bootstrap_servers, topic, group)
            )
            assert await joined == {0: 1}
        finally:
            await stop_concurrent_processing(broker.context)


@pytest.mark.parametrize("rebalance", [False, True])
async def test_real_kafka_nack_replays_fenced_record(  # noqa: C901, PLR0915
    kafka_bootstrap_servers: str, monkeypatch: pytest.MonkeyPatch, rebalance: bool
) -> None:
    topic = _topic("nack-replay")
    group = topic
    dlq = _topic("nack-replay-dlq")
    release_failure = asyncio.Event()
    fetched = asyncio.Event()
    recovery_started = asyncio.Event()
    release_recovery = asyncio.Event()
    other_partition_processed = asyncio.Event()
    attempts: list[int] = []
    source_revoked = asyncio.Event()
    source_assigned = asyncio.Event()
    source_partition = TopicPartition(topic, 0)

    class ObserveRebalance(ConsumerRebalanceListener):
        async def on_partitions_revoked(self, revoked: set[TopicPartition]) -> None:
            if source_partition in revoked:
                source_revoked.set()
                source_assigned.clear()

        async def on_partitions_assigned(self, assigned: set[TopicPartition]) -> None:
            if source_partition in assigned:
                source_assigned.set()

    class ObserveFetch(BaseMiddleware):
        async def on_receive(self) -> None:
            if getattr(self.msg, "offset", None) == 1:
                fetched.set()

    broker = KafkaBroker(kafka_bootstrap_servers, middlewares=[ObserveFetch, KafkaConcurrentProcessingMiddleware])
    subscriber = broker.subscriber(
        topic, group_id=group, auto_offset_reset="earliest", ack_policy=AckPolicy.MANUAL, listener=ObserveRebalance()
    )

    @subscriber
    async def handler(offset: int) -> None:
        if offset == -1:
            other_partition_processed.set()
            return
        attempts.append(offset)
        if offset == 0:
            try:
                payload = b"retry"
                if attempts == [0]:
                    await release_failure.wait()
                    payload *= 4096
                await broker.publish(payload, topic=dlq, no_confirm=False)
            except MessageSizeTooLargeError as exc:
                raise NackMessage from exc
            raise AckMessage

    await _create_topic(kafka_bootstrap_servers, topic, partitions=2)
    await _create_topic(kafka_bootstrap_servers, dlq, {"max.message.bytes": "1024"})
    async with broker, asyncio.timeout(35):
        await initialize_concurrent_processing(broker.context, concurrency_limit=1, commit_batch_size=1)
        try:
            await broker.start()
            consumer = subscriber.consumer
            assert isinstance(consumer, AIOKafkaConsumer)
            original_committed = consumer.committed

            async def hold_recovery(partition: TopicPartition) -> int | None:
                recovery_started.set()
                await release_recovery.wait()
                return await original_committed(partition)

            monkeypatch.setattr(consumer, "committed", hold_recovery)
            for offset in range(2):
                await broker.publish(offset, topic=topic, partition=0)
            await fetched.wait()
            assert attempts == [0]
            release_failure.set()
            await recovery_started.wait()
            assert attempts == [0]
            await broker.publish(-1, topic=topic, partition=1)
            await other_partition_processed.wait()
            await _wait_for_committed_offsets(kafka_bootstrap_servers, group, {1: 1})

            if rebalance:
                async with AIOKafkaConsumer(
                    topic,
                    bootstrap_servers=kafka_bootstrap_servers,
                    group_id=group,
                    enable_auto_commit=False,
                    auto_offset_reset="earliest",
                ):
                    await source_revoked.wait()
                await source_assigned.wait()
            release_recovery.set()
            await _wait_for_committed_offsets(kafka_bootstrap_servers, group, {0: 2, 1: 1})
            assert attempts == [0, 0, 1]
            async with AIOKafkaConsumer(bootstrap_servers=kafka_bootstrap_servers) as observer:
                assert await observer.end_offsets([TopicPartition(dlq, 0)]) == {TopicPartition(dlq, 0): 1}
        finally:
            await stop_concurrent_processing(broker.context)


async def test_real_kafka_commit_retry_cannot_skip_replay(  # noqa: PLR0915
    kafka_bootstrap_servers: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    topic = _topic("commit-retry")
    partition = TopicPartition(topic, 0)
    await _create_topic(kafka_bootstrap_servers, topic)
    async with AIOKafkaProducer(bootstrap_servers=kafka_bootstrap_servers) as producer:
        await producer.send_and_wait(topic, b"replay", partition=0)

    options = {
        "bootstrap_servers": kafka_bootstrap_servers,
        "group_id": topic,
        "enable_auto_commit": False,
        "auto_offset_reset": "earliest",
    }
    consumer = AIOKafkaConsumer(topic, **options)
    commit_started = asyncio.Event()
    commit_requests = 0
    release_commit = asyncio.Event()
    committer = KafkaBatchCommitter(commit_batch_size=1, commit_timeout_sec=25)

    async def finish_record(offset: int) -> None:
        subscription = consumer._subscription.subscription  # noqa: SLF001
        assert subscription is not None
        assignment = subscription.assignment
        assert assignment is not None
        task = asyncio.create_task(asyncio.sleep(0))
        await task
        await committer.send_task(
            KafkaCommitTask(
                asyncio_task=task,
                topic_partition=partition,
                offset=offset,
                consumer=consumer,
                redelivery=RedeliveryBoundary(is_current=lambda: assignment.active),
            )
        )

    async with consumer, asyncio.timeout(35):
        coordinator = consumer._coordinator  # noqa: SLF001
        assert isinstance(coordinator, GroupCoordinator)
        send_request = coordinator._send_req  # noqa: SLF001

        async def hold_first_commit(request: typing.Any) -> typing.Any:  # noqa: ANN401
            nonlocal commit_requests
            if isinstance(request, OffsetCommitRequest):
                commit_requests += 1
                if commit_requests == 1:
                    commit_started.set()
                    await release_commit.wait()
                    return OffsetCommitResponse_v2([(topic, [(partition.partition, GroupLoadInProgressError.errno)])])
            return await send_request(request)

        monkeypatch.setattr(coordinator, "_send_req", hold_first_commit)
        committer.spawn()
        try:
            original = await consumer.getone(partition)
            generation = coordinator.generation
            await finish_record(original.offset)
            await commit_started.wait()

            async with AIOKafkaConsumer(topic, **options):
                assert coordinator.generation > generation
                peer_generation = coordinator.generation
            while True:
                await asyncio.sleep(0.05)
                if coordinator.generation > peer_generation and partition in consumer.assignment():
                    break

            subscription = consumer._subscription.subscription  # noqa: SLF001
            assert subscription is not None
            reassignment = subscription.assignment
            assert reassignment is not None

            release_commit.set()
            await committer.wait_for_inflight_commit(consumer, reassignment.unassign_future)
            await committer.commit_all()
            assert commit_requests == 1
            assert await consumer.committed(partition) is None
            replay = await consumer.getone(partition)
            assert replay.offset == original.offset == 0
            assert replay.value == original.value
            await finish_record(replay.offset)
            await committer.commit_all()
            assert commit_requests == 2
            assert await consumer.committed(partition) == 1
        finally:
            release_commit.set()
            await committer.close()
