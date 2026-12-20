import asyncio
import dataclasses
import functools
import inspect
import logging
import typing

from aiokafka import AIOKafkaConsumer
from aiokafka.consumer.group_coordinator import GroupCoordinator
from aiokafka.consumer.subscription_state import Assignment
from aiokafka.errors import KafkaError
from aiokafka.structs import TopicPartition
from faststream.exceptions import (
    AckMessage,
    IgnoredException,
    NackMessage,
    RejectMessage,
    SkipMessage,
    StopApplication,
    StopConsume,
)
from faststream.kafka import ConsumerRecord
from faststream.kafka.message import KafkaAckableMessage

from faststream_concurrent_aiokafka import batch_committer, consts
from faststream_concurrent_aiokafka._pending_state import RedeliveryBoundary
from faststream_concurrent_aiokafka.batch_committer import KafkaBatchCommitter
from faststream_concurrent_aiokafka.metrics import MetricsRecorder, _consumer_group, _noop_recorder, _safe_emit
from faststream_concurrent_aiokafka.rebalance import ConsumerRebalanceListener


logger = logging.getLogger(__name__)


async def _absorb_control_signal(
    coroutine: typing.Awaitable[typing.Any], redelivery: RedeliveryBoundary, offset: int
) -> typing.Any:  # noqa: ANN401
    """Run the user coroutine, absorbing any FastStream control signal raised inside it.

    A middleware registered *after* `KafkaConcurrentProcessingMiddleware` runs inside this
    coroutine, so a signal it raises would otherwise end the asyncio task. That costs three
    things no log level can fix. The task keeps the exception, its traceback, and every frame
    the traceback references - including the message body - alive until the committer commits
    the offset. Asyncio task-factory wrappers such as `sentry_sdk`'s `AsyncioIntegration` see
    it inside the task and report it as an unhandled error. And `StopApplication` subclasses
    `SystemExit`, which asyncio's `Task.__step` re-raises into the event loop, killing the
    application outright with in-flight offsets uncommitted.

    Nack records a redelivery boundary before the task completes. The other signals keep
    their existing offset behavior.
    """
    try:
        return await coroutine
    except (AckMessage, RejectMessage, SkipMessage) as exc:
        # Honoured: committing is what each asks for. For Kafka a reject is an ack, and a
        # skip means move on.
        logger.debug("Kafka middleware. Task signalled %s; the offset commits", type(exc).__name__)
    except NackMessage:
        redelivery.request(offset)
        logger.error(  # noqa: TRY400
            "Kafka middleware. Task signalled NackMessage at offset %d; offset advancement is fenced", offset
        )
    except (StopConsume, StopApplication) as exc:
        # Neither stop signal can reach the subscriber or the application.
        # logger.error, not logger.exception - a traceback here is the noise we are removing.
        logger.error(  # noqa: TRY400
            "Kafka middleware. Task signalled %s, which concurrent processing cannot honour; "
            "the offset commits and execution continues",
            type(exc).__name__,
        )
    except IgnoredException as exc:
        # Absorbed too. Letting an unknown signal reach the task is never the better default:
        # StopApplication proves it, subclassing SystemExit which asyncio re-raises into the
        # event loop. The name is the only diagnostic left, so it goes in the message.
        logger.error(  # noqa: TRY400
            "Kafka middleware. Task raised an unrecognised FastStream control signal %s; "
            "it was absorbed and the offset commits",
            type(exc).__name__,
        )
    return None


def _assignment(consumer: AIOKafkaConsumer) -> Assignment | None:
    subscription = consumer._subscription.subscription  # noqa: SLF001
    return None if subscription is None else subscription.assignment


@dataclasses.dataclass(slots=True)
class _PartitionWork:
    assignment: Assignment | None
    redelivery: RedeliveryBoundary
    first_offset: int
    tasks: set[asyncio.Task[typing.Any]] = dataclasses.field(default_factory=set)
    recovering: bool = False


class KafkaConcurrentHandler:
    def __init__(
        self,
        committer: KafkaBatchCommitter,
        concurrency_limit: int = consts.DEFAULT_CONCURRENCY_LIMIT,
        metrics_recorder: MetricsRecorder = _noop_recorder,
    ) -> None:
        if concurrency_limit < 1:
            msg = f"concurrency_limit must be >= 1, got {concurrency_limit}"
            raise ValueError(msg)

        self._metrics = metrics_recorder
        self._limiter = asyncio.Semaphore(concurrency_limit)
        # Tracked only so stop() can cancel them. The committer is the source of truth for
        # offset progress; this set just lets us reach in-flight tasks at shutdown.
        self._tracked_tasks: set[asyncio.Task[typing.Any]] = set()
        self._partitions: dict[tuple[object, TopicPartition], _PartitionWork] = {}
        self._recoveries: set[asyncio.Task[None]] = set()
        self._is_running: bool = False
        self._committer: KafkaBatchCommitter = committer

    def _finish_task(
        self, coroutine: typing.Awaitable[typing.Any], task: asyncio.Task[typing.Any], *, consumer_group: str = ""
    ) -> None:
        self._limiter.release()
        self._tracked_tasks.discard(task)
        _safe_emit(self._metrics, "in_flight", {"consumer_group": consumer_group, "delta": -1})
        if task.cancelled():
            # stop() can cancel the _absorb_control_signal shield before its first step, so the
            # shield never awaited `coroutine`. Close it here: an un-awaited coroutine emits a
            # RuntimeWarning through sys.unraisablehook, which lands in the app's logs and
            # error reporter. Before the shield existed the Task owned `coroutine` directly
            # and closed it on cancellation; this preserves that.
            if inspect.iscoroutine(coroutine) and inspect.getcoroutinestate(coroutine) == inspect.CORO_CREATED:
                coroutine.close()
            return
        exc: typing.Final[BaseException | None] = task.exception()
        if exc:
            logger.error("Kafka middleware. Task has failed with the exception", exc_info=exc)

    def _partition_work(self, consumer: object, partition: TopicPartition, offset: int) -> _PartitionWork:
        key = (consumer, partition)
        assignment = _assignment(consumer) if isinstance(consumer, AIOKafkaConsumer) else None
        work = self._partitions.get(key)
        if work is not None and work.assignment is assignment:
            return work

        coordinator = consumer._coordinator if isinstance(consumer, AIOKafkaConsumer) else None  # noqa: SLF001
        membership = (
            (coordinator.generation, coordinator.member_id) if isinstance(coordinator, GroupCoordinator) else None
        )

        def is_current() -> bool:
            return (
                assignment is not None
                and assignment.active
                and partition in assignment.tps
                and (
                    not isinstance(coordinator, GroupCoordinator)
                    or membership == (coordinator.generation, coordinator.member_id)
                )
            )

        boundary = RedeliveryBoundary(is_current=is_current if isinstance(consumer, AIOKafkaConsumer) else None)
        work = _PartitionWork(assignment, boundary, offset)
        self._partitions[key] = work
        if assignment is not None:
            assignment.unassign_future.add_done_callback(functools.partial(self._forget_partition, key, assignment))
        return work

    def _forget_partition(
        self, key: tuple[object, TopicPartition], assignment: Assignment, _event: asyncio.Future[None]
    ) -> None:
        work = self._partitions.get(key)
        if work is not None and work.assignment is assignment:
            del self._partitions[key]
            for task in work.tasks:
                task.cancel()

    async def _recover(self, consumer: AIOKafkaConsumer, partition: TopicPartition, work: _PartitionWork) -> None:
        boundary = work.redelivery
        assignment = work.assignment
        if assignment is None or not boundary.valid():
            return
        tags = {"consumer_group": _consumer_group(consumer), "topic": partition.topic, "partition": partition.partition}
        consumer.pause(partition)
        boundary.retired = True
        for task in work.tasks:
            task.cancel()
        await asyncio.gather(*work.tasks, return_exceptions=True)
        await self._committer.wait_for_inflight_commit(consumer, assignment.unassign_future)
        while boundary.owned() and self._is_running:
            try:
                committed = await consumer.committed(partition)
                if not boundary.owned() or not self._is_running:
                    return
                failed_offset = typing.cast("int", boundary.offset)
                offset = work.first_offset if committed is None else min(committed, failed_offset)
                consumer.seek(partition, offset)
                consumer.resume(partition)
                self._partitions[consumer, partition] = _PartitionWork(
                    assignment, RedeliveryBoundary(is_current=boundary.is_current), offset
                )
            except KafkaError as exc:
                _safe_emit(self._metrics, "partition_recovery_error", {**tags, "exception_type": type(exc).__name__})
                logger.warning("Kafka middleware. Cannot recover %s yet", partition, exc_info=True)
                await asyncio.sleep(1)
            else:
                _safe_emit(self._metrics, "partition_replayed", tags)
                return

    async def _run_partition_task(
        self,
        coroutine: typing.Awaitable[typing.Any],
        consumer: object,
        partition: TopicPartition,
        work: _PartitionWork,
        offset: int,
    ) -> typing.Any:  # noqa: ANN401
        result = await _absorb_control_signal(coroutine, work.redelivery, offset)
        if work.redelivery.offset is not None and not work.recovering and isinstance(consumer, AIOKafkaConsumer):
            work.recovering = True
            recovery = asyncio.create_task(self._recover(consumer, partition, work))
            self._recoveries.add(recovery)
            recovery.add_done_callback(self._recoveries.discard)
        return result

    async def handle_task(
        self,
        coroutine: typing.Awaitable[typing.Any],
        record: ConsumerRecord,
        kafka_message: KafkaAckableMessage,
    ) -> None:
        consumer = kafka_message.consumer
        partition = TopicPartition(topic=record.topic, partition=record.partition)
        work = self._partition_work(consumer, partition, record.offset)
        try:
            await self._limiter.acquire()
        except asyncio.CancelledError:
            if inspect.iscoroutine(coroutine):
                coroutine.close()
            raise
        if isinstance(consumer, AIOKafkaConsumer) and (
            not self._is_running or not work.redelivery.valid() or work.redelivery.offset is not None
        ):
            self._limiter.release()
            if inspect.iscoroutine(coroutine):
                coroutine.close()
            return
        task: typing.Final = asyncio.ensure_future(
            self._run_partition_task(coroutine, consumer, partition, work, record.offset)
        )
        self._tracked_tasks.add(task)
        consumer_group = _consumer_group(consumer)
        _safe_emit(self._metrics, "in_flight", {"consumer_group": consumer_group, "delta": 1})
        work.tasks.add(task)
        task.add_done_callback(work.tasks.discard)
        task.add_done_callback(functools.partial(self._finish_task, coroutine, consumer_group=consumer_group))
        try:
            await self._committer.send_task(
                batch_committer.KafkaCommitTask(
                    asyncio_task=task,
                    offset=record.offset,
                    consumer=kafka_message.consumer,
                    topic_partition=partition,
                    redelivery=work.redelivery,
                )
            )
        except batch_committer.CommitterIsDeadError:
            logger.exception("Kafka middleware. Committer is dead")
            await self.stop()
            raise

    async def start(self) -> None:
        if self._is_running:
            return

        logger.info("Kafka middleware. Start middleware handler")
        self._is_running = True

        self._committer.spawn()
        logger.info("Kafka middleware is ready to process messages.")

    async def stop(self) -> None:
        if not self._is_running:
            return
        logger.info("Kafka middleware. Shutting down middleware handler")
        self._is_running = False

        # Cancel in-flight user tasks. The committer treats cancelled tasks as a hard
        # offset boundary (_pending_state.extract_ready_prefixes / map_offsets_per_partition):
        # cancelled-and-after offsets stay uncommitted and get redelivered on restart.
        # Task.cancel() is a no-op on already-done tasks.
        for task in list(self._tracked_tasks):
            task.cancel()

        for recovery in self._recoveries:
            recovery.cancel()
        await asyncio.gather(*self._recoveries, return_exceptions=True)
        await self._committer.close()
        self._partitions.clear()

        logger.info("Kafka middleware. Complete shutting down middleware handler")

    def create_rebalance_listener(
        self, flush_timeout_sec: float = consts.DEFAULT_REBALANCE_FLUSH_TIMEOUT_SEC
    ) -> ConsumerRebalanceListener:
        """Return a ConsumerRebalanceListener that flushes pending commits on partition revocation.

        ``flush_timeout_sec`` bounds how long the revoke callback waits for in-flight
        handlers to finish before returning (keeps a slow handler from stalling the
        rebalance past max.poll.interval.ms). Pass the returned listener to
        ``@broker.subscriber(..., listener=listener)``.
        """
        return ConsumerRebalanceListener(self._committer, flush_timeout_sec)

    @property
    def committer(self) -> KafkaBatchCommitter:
        return self._committer

    @property
    def is_healthy(self) -> bool:
        return self._is_running and self._committer.is_healthy

    @property
    def is_running(self) -> bool:
        return self._is_running

    @property
    def commit_stall_sec(self) -> float:
        return self._committer.commit_stall_sec
