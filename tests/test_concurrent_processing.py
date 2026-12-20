# ruff: noqa: SLF001
import asyncio
import contextlib
import functools
import inspect
import logging
import typing
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
import pytest_asyncio
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaTimeoutError
from aiokafka.structs import TopicPartition
from aiokafka.util import commit_structure_validate
from faststream.exceptions import (
    AckMessage,
    IgnoredException,
    NackMessage,
    RejectMessage,
    SkipMessage,
    StopApplication,
    StopConsume,
)

from faststream_concurrent_aiokafka.batch_committer import CommitterIsDeadError, KafkaBatchCommitter
from faststream_concurrent_aiokafka.processing import KafkaConcurrentHandler
from faststream_concurrent_aiokafka.rebalance import ConsumerRebalanceListener
from tests.mocks import MockConsumerRecord, MockKafkaBatchCommitter, MockKafkaMessage


@pytest_asyncio.fixture
async def handler() -> typing.AsyncIterator[KafkaConcurrentHandler]:
    handler: typing.Final = KafkaConcurrentHandler(committer=MockKafkaBatchCommitter())  # ty: ignore[invalid-argument-type]
    yield handler
    if handler._is_running:
        await handler.stop()


@pytest_asyncio.fixture
async def handler_with_limit() -> typing.AsyncIterator[KafkaConcurrentHandler]:
    h: typing.Final = KafkaConcurrentHandler(committer=MockKafkaBatchCommitter(), concurrency_limit=2)  # ty: ignore[invalid-argument-type]
    yield h


@pytest.fixture
def sample_message() -> MockKafkaMessage:
    return MockKafkaMessage()


@pytest.fixture
def sample_record() -> MockConsumerRecord:
    return MockConsumerRecord()


def test_concurrent_init_zero_concurrency_limit_raises() -> None:
    with pytest.raises(ValueError, match="concurrency_limit must be >= 1"):
        KafkaConcurrentHandler(committer=MockKafkaBatchCommitter(), concurrency_limit=0)  # ty: ignore[invalid-argument-type]


def test_concurrent_init_negative_concurrency_limit_raises() -> None:
    with pytest.raises(ValueError, match="concurrency_limit must be >= 1"):
        KafkaConcurrentHandler(committer=MockKafkaBatchCommitter(), concurrency_limit=-1)  # ty: ignore[invalid-argument-type]


async def test_concurrent_releases_limiter_on_completion(handler_with_limit: KafkaConcurrentHandler) -> None:
    expected_value: typing.Final = 2

    assert handler_with_limit._limiter
    await handler_with_limit._limiter.acquire()
    assert handler_with_limit._limiter._value == 1
    mock_task: typing.Final = MagicMock()
    mock_task.cancelled.return_value = False
    mock_task.exception.return_value = None
    handler_with_limit._finish_task(None, mock_task)  # ty: ignore[invalid-argument-type]
    assert handler_with_limit._limiter._value == expected_value


async def test_concurrent_failed_task_exception(
    handler_with_limit: KafkaConcurrentHandler, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.ERROR)

    mock_task: typing.Final = MagicMock()
    mock_task.cancelled.return_value = False
    mock_task.exception.return_value = ValueError("Task failed")
    handler_with_limit._finish_task(None, mock_task)  # ty: ignore[invalid-argument-type]

    records: typing.Final = [r for r in caplog.records if r.name == "faststream_concurrent_aiokafka.processing"]
    assert "Task has failed with the exception" in records[-1].getMessage()
    # A genuine failure keeps its traceback; the control-signal branch must not widen past the family.
    assert records[-1].exc_info is not None


_ALL_SIGNALS: typing.Final = [AckMessage, RejectMessage, SkipMessage, NackMessage, StopConsume, StopApplication]


@pytest.mark.parametrize("signal_cls", _ALL_SIGNALS)
async def test_concurrent_control_signal_never_reaches_the_task(
    handler: KafkaConcurrentHandler,
    sample_message: MockKafkaMessage,
    sample_record: MockConsumerRecord,
    signal_cls: type[Exception],
) -> None:
    """Every control signal is absorbed inside the coroutine, never ending the asyncio task.

    A task ending with an exception retains that exception, its traceback, and every frame
    the traceback references - including the message body - until the committer commits the
    offset. It is also visible to asyncio task-factory wrappers such as sentry_sdk's
    AsyncioIntegration, which reports it as an unhandled error.
    """

    async def coro() -> None:
        raise signal_cls

    await handler.handle_task(coro(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]
    task: typing.Final = next(iter(handler._tracked_tasks))
    await asyncio.wait([task])

    assert not task.cancelled()
    assert task.exception() is None
    assert task.result() is None


@pytest.mark.parametrize(
    ("signal_cls", "expected_level"),
    [
        (AckMessage, logging.DEBUG),
        (RejectMessage, logging.DEBUG),
        (SkipMessage, logging.DEBUG),
        (NackMessage, logging.ERROR),
        (StopConsume, logging.ERROR),
        (StopApplication, logging.ERROR),
    ],
)
async def test_concurrent_control_signal_log_level(  # noqa: PLR0913, PLR0917
    handler: KafkaConcurrentHandler,
    sample_message: MockKafkaMessage,
    sample_record: MockConsumerRecord,
    caplog: pytest.LogCaptureFixture,
    signal_cls: type[Exception],
    expected_level: int,
) -> None:
    caplog.set_level(logging.DEBUG)

    async def coro() -> None:
        raise signal_cls

    await handler.handle_task(coro(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]
    await asyncio.wait([next(iter(handler._tracked_tasks))])

    records: typing.Final = [r for r in caplog.records if r.name == "faststream_concurrent_aiokafka.processing"]
    assert len(records) == 1
    assert records[0].levelno == expected_level
    assert records[0].exc_info is None
    assert signal_cls.__name__ in records[0].getMessage()


async def test_concurrent_unknown_control_signal_is_named_in_the_log(
    handler: KafkaConcurrentHandler,
    sample_message: MockKafkaMessage,
    sample_record: MockConsumerRecord,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An unrecognised signal is absorbed too, so the log line is the only diagnostic left."""
    caplog.set_level(logging.DEBUG)

    class FutureSignal(IgnoredException):
        """Stands in for a control signal a later FastStream release might add."""

    async def coro() -> None:
        raise FutureSignal

    await handler.handle_task(coro(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]
    await asyncio.wait([next(iter(handler._tracked_tasks))])

    records: typing.Final = [r for r in caplog.records if r.name == "faststream_concurrent_aiokafka.processing"]
    assert len(records) == 1
    assert records[0].levelno == logging.ERROR
    assert "FutureSignal" in records[0].getMessage()


async def test_concurrent_stop_application_does_not_tear_down_the_event_loop(
    handler: KafkaConcurrentHandler, sample_message: MockKafkaMessage, sample_record: MockConsumerRecord
) -> None:
    """StopApplication subclasses SystemExit, which asyncio's Task.__step re-raises into the loop.

    Absorbing it in the shield is the only thing keeping the loop alive; without it the whole
    application dies with in-flight tasks abandoned and their offsets uncommitted.
    """

    async def coro() -> None:
        raise StopApplication

    await handler.handle_task(coro(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]
    await asyncio.wait([next(iter(handler._tracked_tasks))])
    await asyncio.sleep(0)  # give the loop a tick to die if the signal escaped

    assert asyncio.get_running_loop().is_running()


async def test_concurrent_closes_user_coroutine_when_shield_cancelled_before_first_step(
    handler: KafkaConcurrentHandler, sample_message: MockKafkaMessage, sample_record: MockConsumerRecord
) -> None:
    """A shield cancelled before its first step must still close the coroutine it wraps.

    The shield never ran, so it never awaited the user coroutine. Dropping it un-awaited
    raises RuntimeWarning through sys.unraisablehook, which reaches the app's logs and
    error reporter - the exact noise this dispatch path exists to avoid.
    """
    # asyncio.sleep is a stdlib coroutine, so the never-executed body costs no coverage.
    user_coroutine: typing.Final = asyncio.sleep(0)
    await handler.handle_task(user_coroutine, sample_record, sample_message)  # ty: ignore[invalid-argument-type]
    task: typing.Final = next(iter(handler._tracked_tasks))

    task.cancel()  # cancel before the shield's first step
    await asyncio.wait([task])

    assert task.cancelled()
    assert inspect.getcoroutinestate(user_coroutine) == inspect.CORO_CLOSED


async def test_concurrent_real_exception_still_reaches_the_task(
    handler: KafkaConcurrentHandler, sample_message: MockKafkaMessage, sample_record: MockConsumerRecord
) -> None:
    """Only FastStream control signals are absorbed. A genuine failure must still end the task."""

    async def coro() -> None:
        error_message = "boom"
        raise ValueError(error_message)

    await handler.handle_task(coro(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]
    task: typing.Final = next(iter(handler._tracked_tasks))
    await asyncio.wait([task])

    assert isinstance(task.exception(), ValueError)


async def test_concurrent_finish_task_discards_from_tracked_set(handler: KafkaConcurrentHandler) -> None:
    real_task: typing.Final = asyncio.create_task(asyncio.sleep(0))
    await real_task
    handler._tracked_tasks.add(real_task)

    handler._finish_task(None, real_task)  # ty: ignore[invalid-argument-type]

    assert real_task not in handler._tracked_tasks


async def test_concurrent_handle_task_dispatches(
    handler: KafkaConcurrentHandler, sample_message: MockKafkaMessage, sample_record: MockConsumerRecord
) -> None:
    async def coro() -> str:
        return "result"

    await handler.handle_task(coro(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]

    assert len(handler._tracked_tasks) == 1
    sent_commit_task: typing.Final = handler._committer.send_task.call_args[0][0]  # ty: ignore[missing-attribute]
    assert isinstance(sent_commit_task.asyncio_task, asyncio.Task)
    assert len(sent_commit_task.asyncio_task._callbacks) > 0


async def test_commit_task_partition_is_the_type_the_client_library_commits(
    handler: KafkaConcurrentHandler, sample_message: MockKafkaMessage, sample_record: MockConsumerRecord
) -> None:
    """INVARIANT: the partition on a commit task is a partition `AIOKafkaConsumer.commit` accepts.

    `commit` gates its offsets dict on `isinstance(key, aiokafka.structs.TopicPartition)` and raises
    on anything else, so a wrong key type loses the whole batch to redelivery rather than degrading.
    Importing `TopicPartition` from `faststream.kafka` breaks it: since FastStream 0.7.6 that name is
    FastStream's own NamedTuple rather than a re-export, and it compares, hashes and unpacks equal to
    aiokafka's, so every dict lookup in this package still works and only the isinstance gate fails.
    The gate is invoked here rather than restated so an aiokafka change is caught on a bump.
    """

    async def coro() -> str:
        return "result"

    await handler.handle_task(coro(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]

    sent_commit_task: typing.Final = handler._committer.send_task.call_args[0][0]  # ty: ignore[missing-attribute]
    assert commit_structure_validate({sent_commit_task.topic_partition: 0})


async def test_concurrent_acquires_limiter_when_limited(
    handler_with_limit: KafkaConcurrentHandler, sample_message: MockKafkaMessage, sample_record: MockConsumerRecord
) -> None:
    async def coro() -> str:
        return "result"

    await handler_with_limit.handle_task(coro(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]
    assert handler_with_limit._limiter
    assert handler_with_limit._limiter._value == 1


async def test_concurrent_sends_to_committer_when_enabled(
    handler: KafkaConcurrentHandler, sample_message: MockKafkaMessage, sample_record: MockConsumerRecord
) -> None:
    await handler.start()

    async def coro() -> str:
        return "result"

    await handler.handle_task(coro(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]
    handler._committer.send_task.assert_called_once()  # ty: ignore[missing-attribute]


async def test_concurrent_handles_committer_dead_error(
    handler: KafkaConcurrentHandler, sample_message: MockKafkaMessage, sample_record: MockConsumerRecord
) -> None:
    await handler.start()
    handler._committer.send_task.side_effect = CommitterIsDeadError("Dead")  # ty: ignore[missing-attribute]

    with pytest.raises(CommitterIsDeadError):
        await handler.handle_task(asyncio.sleep(0), sample_record, sample_message)  # ty: ignore[invalid-argument-type]

    assert not handler._is_running


async def test_concurrent_start_sets_running(handler: KafkaConcurrentHandler) -> None:
    await handler.start()
    assert handler.is_running
    assert handler.is_healthy


async def test_concurrent_start_creates_committer_when_enabled(handler: KafkaConcurrentHandler) -> None:
    await handler.start()
    handler._committer.spawn.assert_called_once()  # ty: ignore[missing-attribute]
    assert handler.is_healthy


async def test_concurrent_start_skips_when_already_running(
    handler: KafkaConcurrentHandler, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)

    await handler.start()
    await handler.start()
    assert caplog.text.count("Start middleware handler") == 1


async def test_concurrent_stop_base(handler: KafkaConcurrentHandler) -> None:
    await handler.start()
    await handler.stop()

    assert not handler.is_running


async def test_concurrent_stop_closes_committer(handler: KafkaConcurrentHandler) -> None:
    await handler.start()
    await handler.stop()
    handler._committer.close.assert_called_once()  # ty: ignore[missing-attribute]


async def test_concurrent_stop_when_not_running(
    handler: KafkaConcurrentHandler, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    await handler.stop()
    assert "Shutting down" not in caplog.text


async def test_concurrent_stop_cancels_in_flight_tasks(handler: KafkaConcurrentHandler) -> None:
    await handler.start()
    sample_record: typing.Final = MockConsumerRecord()
    sample_message: typing.Final = MockKafkaMessage()

    started: typing.Final = asyncio.Event()

    async def slow() -> None:
        started.set()
        await asyncio.sleep(60)

    await handler.handle_task(slow(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]
    await started.wait()

    assert len(handler._tracked_tasks) == 1
    in_flight: typing.Final = next(iter(handler._tracked_tasks))

    await handler.stop()

    # MockKafkaBatchCommitter.close() is an AsyncMock and returns instantly without
    # giving the event loop a chance to deliver the cancellation. Await the task so
    # the CancelledError propagates and observable state settles.
    with contextlib.suppress(asyncio.CancelledError):
        await in_flight
    assert in_flight.cancelled()
    assert handler._tracked_tasks == set()


async def test_concurrent_stop_returns_quickly_with_slow_handlers(handler: KafkaConcurrentHandler) -> None:
    """Cancelling in-flight tasks lets stop() return well under any per-task latency."""
    await handler.start()
    sample_record: typing.Final = MockConsumerRecord()
    sample_message: typing.Final = MockKafkaMessage()

    async def slow() -> None:
        await asyncio.sleep(60)

    for _ in range(5):
        await handler.handle_task(slow(), sample_record, sample_message)  # ty: ignore[invalid-argument-type]

    # Yield so scheduled slow() coroutines reach their sleep before stop() cancels them.
    await asyncio.sleep(0)

    loop: typing.Final = asyncio.get_running_loop()
    started: typing.Final = loop.time()
    await handler.stop()
    elapsed: typing.Final = loop.time() - started

    assert elapsed < 1.0, f"stop() took {elapsed:.3f}s with slow handlers"


async def test_concurrent_finish_task_does_not_crash_on_cancelled_task(
    handler_with_limit: KafkaConcurrentHandler,
) -> None:
    task: typing.Final = asyncio.create_task(asyncio.sleep(10))
    handler_with_limit._tracked_tasks.add(task)
    task.add_done_callback(functools.partial(handler_with_limit._finish_task, None))  # ty: ignore[invalid-argument-type]
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    assert task not in handler_with_limit._tracked_tasks


async def test_concurrent_full_lifecycle() -> None:
    handler: typing.Final = KafkaConcurrentHandler(committer=MockKafkaBatchCommitter(), concurrency_limit=2)  # ty: ignore[invalid-argument-type]

    await handler.start()
    assert handler.is_healthy

    processed: typing.Final = []

    async def process_msg(msg_id: int) -> None:
        await asyncio.sleep(0.01)
        processed.append(msg_id)

    msg: typing.Final = MockKafkaMessage()
    record: typing.Final = MockConsumerRecord()

    for i in range(5):
        await handler.handle_task(process_msg(i), record, msg)  # ty: ignore[invalid-argument-type]

    # Let tasks complete naturally before stop, then assert lifecycle is clean.
    await asyncio.gather(*list(handler._tracked_tasks), return_exceptions=True)

    await handler.stop()

    assert not handler.is_running
    assert len(processed) == 5


def test_concurrent_create_rebalance_listener(handler: KafkaConcurrentHandler) -> None:
    listener: typing.Final = handler.create_rebalance_listener()
    assert isinstance(listener, ConsumerRebalanceListener)


def test_concurrent_reports_the_committer_stall(handler: KafkaConcurrentHandler) -> None:
    handler._committer.commit_stall_sec = 42.0  # ty: ignore[invalid-assignment]
    assert handler.commit_stall_sec == 42.0


@pytest.mark.parametrize("retry_commit", [False, True])
async def test_nack_keeps_later_offsets_uncommitted(retry_commit: bool) -> None:
    committer = KafkaBatchCommitter(commit_batch_size=1)
    handler = KafkaConcurrentHandler(committer)
    message = MockKafkaMessage()
    partition = TopicPartition(message.topic, message.partition)
    other_group = MockKafkaMessage(group_id="independent-group")
    later_finished = asyncio.Event()
    commit_attempted = asyncio.Event()
    if retry_commit:

        def fail_first_commit(_offsets: dict[TopicPartition, int]) -> None:
            if not commit_attempted.is_set():
                commit_attempted.set()
                raise KafkaTimeoutError

        message.consumer.commit.side_effect = fail_first_commit

    async def nack() -> None:
        await later_finished.wait()
        raise NackMessage

    async def succeed() -> None:
        later_finished.set()

    await handler.start()
    try:
        for offset, work in [(99, asyncio.sleep(0)), (100, nack()), (101, succeed())]:
            record = MockConsumerRecord(topic=partition.topic, partition=partition.partition, offset=offset)
            await handler.handle_task(work, record, message)  # ty: ignore[invalid-argument-type]
            if retry_commit and offset == 99:
                async with asyncio.timeout(2):
                    await commit_attempted.wait()
        await committer.commit_all()
        record = MockConsumerRecord(topic=partition.topic, partition=partition.partition, offset=102)
        await handler.handle_task(succeed(), record, message)  # ty: ignore[invalid-argument-type]
        await handler.handle_task(succeed(), record, other_group)  # ty: ignore[invalid-argument-type]
        await committer.commit_all()
    finally:
        await handler.stop()

    commits = [call.args[0][partition] for call in message.consumer.commit.await_args_list]
    assert max(commits) == 100
    other_group.consumer.commit.assert_awaited_once_with({partition: 103})


async def test_cancelled_dispatch_closes_waiting_coroutine(handler_with_limit: KafkaConcurrentHandler) -> None:
    handler = handler_with_limit
    await handler._limiter.acquire()
    await handler._limiter.acquire()
    work = asyncio.sleep(0)
    dispatch = asyncio.create_task(handler.handle_task(work, MockConsumerRecord(), MockKafkaMessage()))  # ty: ignore[invalid-argument-type]
    await asyncio.sleep(0)
    dispatch.cancel()
    with pytest.raises(asyncio.CancelledError):
        await dispatch
    assert inspect.getcoroutinestate(work) == inspect.CORO_CLOSED


@pytest.mark.parametrize("outcome", ["retry", "shutdown"])
async def test_nack_recovery_waits_for_a_committed_offset(
    handler: KafkaConcurrentHandler, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    recorder = Mock()
    handler._metrics = recorder
    partition = TopicPartition("source", 0)
    record = MockConsumerRecord(topic=partition.topic, partition=partition.partition, offset=10)
    read_started = asyncio.Event()
    resumed = asyncio.Event()

    async def block_committed_read(_partition: TopicPartition) -> None:
        read_started.set()
        await asyncio.Event().wait()

    consumer = AIOKafkaConsumer(group_id="recovery")
    consumer.assign([partition])
    monkeypatch.setattr(consumer, "pause", Mock())
    seek = Mock()
    monkeypatch.setattr(consumer, "seek", seek)
    monkeypatch.setattr(consumer, "resume", Mock(side_effect=lambda _: resumed.set()))
    committed = (
        AsyncMock(side_effect=[KafkaTimeoutError(), 8])
        if outcome == "retry"
        else AsyncMock(side_effect=block_committed_read)
    )
    monkeypatch.setattr(consumer, "committed", committed)
    handler._committer.wait_for_inflight_commit = AsyncMock()

    async def nack() -> None:
        raise NackMessage

    try:
        await handler.start()
        await handler.handle_task(nack(), record, SimpleNamespace(consumer=consumer))  # ty: ignore[invalid-argument-type]
        async with asyncio.timeout(3):
            if outcome == "retry":
                await resumed.wait()
                assert committed.await_count == 2
                seek.assert_called_once_with(partition, 8)
                tags = {"consumer_group": "recovery", "topic": "source", "partition": 0}
                recorder.assert_any_call("partition_recovery_error", {**tags, "exception_type": "KafkaTimeoutError"})
                recorder.assert_any_call("partition_replayed", tags)
            else:
                await read_started.wait()
                await handler.stop()
                seek.assert_not_called()
    finally:
        await handler.stop()
        await consumer.stop()


async def test_revocation_cancels_user_task_and_fences_recovery(
    handler: KafkaConcurrentHandler, monkeypatch: pytest.MonkeyPatch
) -> None:
    partition = TopicPartition("source", 0)
    consumer = AIOKafkaConsumer(group_id="recovery")
    consumer.assign([partition])
    pause = Mock()
    monkeypatch.setattr(consumer, "pause", pause)
    message = SimpleNamespace(consumer=consumer)
    record = MockConsumerRecord(topic=partition.topic, partition=partition.partition, offset=10)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def process() -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    async def nack_after_revocation() -> None:
        consumer._subscription.unsubscribe()
        raise NackMessage

    try:
        await handler.start()
        await handler.handle_task(process(), record, message)  # ty: ignore[invalid-argument-type]
        await started.wait()
        later = MockConsumerRecord(topic=partition.topic, partition=partition.partition, offset=11)
        await handler.handle_task(nack_after_revocation(), later, message)  # ty: ignore[invalid-argument-type]
        async with asyncio.timeout(1):
            await cancelled.wait()
        pause.assert_not_called()
    finally:
        await handler.stop()
        await consumer.stop()
