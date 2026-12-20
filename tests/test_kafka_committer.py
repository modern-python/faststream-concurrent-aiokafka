# ruff: noqa: SLF001
import asyncio
import contextlib
import logging
import typing
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
import pytest_asyncio
from aiokafka.errors import (
    CommitFailedError,
    GroupAuthorizationFailedError,
    IllegalStateError,
    KafkaConnectionError,
    KafkaError,
    KafkaTimeoutError,
    TopicAuthorizationFailedError,
)
from aiokafka.structs import TopicPartition

from faststream_concurrent_aiokafka import _pending_state, consts
from faststream_concurrent_aiokafka.batch_committer import (
    CommitterIsDeadError,
    KafkaBatchCommitter,
    KafkaCommitTask,
)
from tests.mocks import MockAIOKafkaConsumer, MockAsyncioTask


@pytest.fixture
def mock_consumer() -> MockAIOKafkaConsumer:
    return MockAIOKafkaConsumer()


@pytest.fixture
def sample_task(mock_consumer: MockAIOKafkaConsumer) -> KafkaCommitTask:
    mock_task: typing.Final = MockAsyncioTask(result="success")
    return KafkaCommitTask(
        asyncio_task=mock_task,  # ty: ignore[invalid-argument-type]
        offset=100,
        consumer=mock_consumer,
        topic_partition=TopicPartition(topic="test-topic", partition=0),
    )


@pytest_asyncio.fixture
async def committer() -> typing.AsyncIterator[KafkaBatchCommitter]:
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.1, commit_batch_size=3)
    yield committer
    if committer._commit_task and not committer._commit_task.done():
        committer._commit_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await committer._commit_task


# ---------- _check_is_commit_task_running ----------


def test_committer_raises_when_not_spawned(committer: KafkaBatchCommitter) -> None:
    with pytest.raises(CommitterIsDeadError, match="Committer main task is not running"):
        committer._check_is_commit_task_running()


async def test_committer_raises_when_done(committer: KafkaBatchCommitter) -> None:
    committer._commit_task = asyncio.create_task(asyncio.sleep(100))
    committer._commit_task.cancel()
    await asyncio.sleep(0)

    with pytest.raises(CommitterIsDeadError):
        committer._check_is_commit_task_running()


async def test_committer_passes_when_running(committer: KafkaBatchCommitter) -> None:
    committer._commit_task = asyncio.create_task(asyncio.sleep(100))
    committer._check_is_commit_task_running()


# ---------- spawn / send_task / is_healthy / close ----------


async def test_committer_spawn_creates_task(committer: KafkaBatchCommitter) -> None:
    committer.spawn()

    assert committer._commit_task is not None
    assert not committer._commit_task.done()

    committer.spawn()
    assert committer.is_healthy


async def test_committer_send_task_adds_to_queue(committer: KafkaBatchCommitter, sample_task: KafkaCommitTask) -> None:
    committer.spawn()

    await committer.send_task(sample_task)

    assert not committer._messages_queue.empty()
    queued_task: typing.Final = await committer._messages_queue.get()
    assert queued_task == sample_task


async def test_committer_send_task_raises_when_dead(
    committer: KafkaBatchCommitter, sample_task: KafkaCommitTask
) -> None:
    with pytest.raises(CommitterIsDeadError):
        await committer.send_task(sample_task)


async def test_committer_close_graceful_shutdown() -> None:
    """close() drives the streaming loop to drain pending and exit cleanly."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=10)

    async def quick_handler() -> str:
        return "ok"

    real_task: typing.Final = asyncio.create_task(quick_handler())
    commit_task: typing.Final = KafkaCommitTask(
        asyncio_task=real_task,
        offset=100,
        consumer=consumer,
        topic_partition=TopicPartition(topic="t", partition=0),
    )

    committer.spawn()
    await committer.send_task(commit_task)
    await committer.close()

    assert committer._commit_task
    assert committer._commit_task.done()
    consumer.commit.assert_called_once()


async def test_committer_close_handles_not_running(
    committer: KafkaBatchCommitter, caplog: pytest.LogCaptureFixture
) -> None:
    await committer.close()
    assert "Committer main task is not running" in caplog.text


async def test_committer_is_healthy(committer: KafkaBatchCommitter) -> None:
    assert not committer.is_healthy

    committer.spawn()
    assert committer.is_healthy

    committer._commit_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await committer._commit_task

    assert not committer.is_healthy


async def test_committer_uses_shutdown_timeout_kwarg() -> None:
    committer: typing.Final = KafkaBatchCommitter(shutdown_timeout_sec=0.05)
    assert committer._shutdown_timeout == 0.05


async def test_committer_close_is_a_noop_when_the_task_already_died() -> None:
    """close() on an already-dead committer returns quietly; the death was reported when it happened."""
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.1, commit_batch_size=10)

    async def crashing() -> typing.Never:
        msg: typing.Final = "boom"
        raise RuntimeError(msg)

    committer._commit_task = asyncio.create_task(crashing())
    with contextlib.suppress(RuntimeError):
        await committer._commit_task

    await committer.close()
    assert committer._commit_task.done()


async def test_committer_close_but_timeout_error(caplog: pytest.LogCaptureFixture) -> None:
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.1, commit_batch_size=10000)
    committer._commit_task = asyncio.create_task(asyncio.sleep(30))
    committer._shutdown_timeout = 0.1
    await committer.close()
    await asyncio.sleep(0)
    assert "Committer main task shutdown timed out, forcing cancellation" in caplog.text
    assert not committer.is_healthy


async def test_committer_close_but_unexpected_error() -> None:
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.1, commit_batch_size=10)
    mock_task: typing.Final = MagicMock()
    mock_task.done.return_value = False
    mock_task.cancelled.return_value = False
    committer._commit_task = mock_task

    original_exception: typing.Final = RuntimeError("Original error")

    with patch("asyncio.wait_for", side_effect=original_exception), pytest.raises(RuntimeError) as exc_info:
        await committer.close()

    assert exc_info.value is original_exception


# ---------- _call_committer ----------


async def test_committer_returns_true_on_empty_offsets(
    committer: KafkaBatchCommitter, mock_consumer: MockAIOKafkaConsumer, sample_task: KafkaCommitTask
) -> None:
    rc = _pending_state.ReadyCommit(consumer=mock_consumer, offsets={}, tasks=[sample_task])
    result: typing.Final = await committer._call_committer(rc)
    assert result is True


async def test_committer_commits_to_kafka(committer: KafkaBatchCommitter, mock_consumer: MockAIOKafkaConsumer) -> None:
    mock_task: typing.Final = MockAsyncioTask(result="success")
    sample_task: typing.Final = KafkaCommitTask(
        asyncio_task=mock_task,  # ty: ignore[invalid-argument-type]
        offset=100,
        consumer=mock_consumer,
        topic_partition=TopicPartition(topic="test-topic", partition=0),
    )
    partitions_to_offsets: typing.Final = {sample_task.topic_partition: 101}
    rc = _pending_state.ReadyCommit(consumer=mock_consumer, offsets=partitions_to_offsets, tasks=[sample_task])
    result: typing.Final = await committer._call_committer(rc)

    assert result is True
    mock_consumer.commit.assert_called_once()
    call_args: typing.Final = mock_consumer.commit.call_args[0][0]
    assert call_args == partitions_to_offsets


async def test_call_committer_returns_a_transient_error(
    committer: KafkaBatchCommitter, mock_consumer: MockAIOKafkaConsumer
) -> None:
    """KafkaError is handed back to _commit_ready, which holds the batch; nothing is re-queued."""
    mock_task: typing.Final = MockAsyncioTask(result="success")
    sample_task: typing.Final = KafkaCommitTask(
        asyncio_task=mock_task,  # ty: ignore[invalid-argument-type]
        offset=100,
        consumer=mock_consumer,
        topic_partition=TopicPartition(topic="test-topic", partition=0),
    )
    error: typing.Final = KafkaError("transient broker error")
    mock_consumer.commit.side_effect = error

    partitions_to_offsets: typing.Final = {sample_task.topic_partition: 101}
    rc = _pending_state.ReadyCommit(consumer=mock_consumer, offsets=partitions_to_offsets, tasks=[sample_task])
    result: typing.Final = await committer._call_committer(rc)

    assert result is error
    assert committer._messages_queue.empty()


async def test_committer_ignores_commit_failed_error(
    committer: KafkaBatchCommitter, mock_consumer: MockAIOKafkaConsumer, sample_task: KafkaCommitTask
) -> None:
    """CommitFailedError (rebalance in progress) is discarded, not held for retry."""
    recorder = Mock()
    committer._metrics = recorder
    mock_consumer.commit.side_effect = CommitFailedError()
    partitions_to_offsets: typing.Final = {sample_task.topic_partition: 101}
    rc = _pending_state.ReadyCommit(consumer=mock_consumer, offsets=partitions_to_offsets, tasks=[sample_task])
    result: typing.Final = await committer._call_committer(rc)

    assert result is False
    assert committer._messages_queue.empty()
    recorder.assert_called_once_with(
        "commit_error", {"consumer_group": "test-group", "exception_type": "CommitFailedError"}
    )


async def test_committer_commits_only_assigned_partitions(committer: KafkaBatchCommitter) -> None:
    """A revoked partition in the batch must not stop the still-assigned partitions from committing."""
    assigned_tp: typing.Final = TopicPartition(topic="t", partition=0)
    revoked_tp: typing.Final = TopicPartition(topic="t", partition=10)
    consumer: typing.Final = MockAIOKafkaConsumer(assigned={assigned_tp})
    rc = _pending_state.ReadyCommit(consumer=consumer, offsets={assigned_tp: 11, revoked_tp: 21}, tasks=[])

    result: typing.Final = await committer._call_committer(rc)

    assert result is False
    consumer.commit.assert_called_once_with({assigned_tp: 11})


async def test_committer_skips_commit_when_no_partition_is_assigned(committer: KafkaBatchCommitter) -> None:
    revoked_tp: typing.Final = TopicPartition(topic="t", partition=10)
    consumer: typing.Final = MockAIOKafkaConsumer(assigned=set())
    rc = _pending_state.ReadyCommit(consumer=consumer, offsets={revoked_tp: 21}, tasks=[])

    result: typing.Final = await committer._call_committer(rc)

    assert result is False
    consumer.commit.assert_not_called()
    assert committer._messages_queue.empty()


async def test_committer_logs_revoked_partitions_as_warning(
    committer: KafkaBatchCommitter, caplog: pytest.LogCaptureFixture
) -> None:
    """Revocation is routine during rebalances, so it must not reach error reporters as an ERROR."""
    revoked_tp: typing.Final = TopicPartition(topic="t", partition=10)
    consumer: typing.Final = MockAIOKafkaConsumer(assigned=set())
    rc = _pending_state.ReadyCommit(consumer=consumer, offsets={revoked_tp: 21}, tasks=[])

    with caplog.at_level(logging.WARNING):
        await committer._call_committer(rc)

    records: typing.Final = [r for r in caplog.records if r.name == "faststream_concurrent_aiokafka.batch_committer"]
    assert [r.levelno for r in records] == [logging.WARNING]
    assert str(revoked_tp) in records[0].getMessage()


@pytest.mark.parametrize("error", [CommitFailedError(), IllegalStateError()])
async def test_committer_logs_rebalance_commit_errors_as_warning(
    committer: KafkaBatchCommitter,
    mock_consumer: MockAIOKafkaConsumer,
    sample_task: KafkaCommitTask,
    caplog: pytest.LogCaptureFixture,
    error: Exception,
) -> None:
    mock_consumer.commit.side_effect = error
    rc = _pending_state.ReadyCommit(consumer=mock_consumer, offsets={sample_task.topic_partition: 101}, tasks=[])

    with caplog.at_level(logging.WARNING):
        await committer._call_committer(rc)

    records: typing.Final = [r for r in caplog.records if r.name == "faststream_concurrent_aiokafka.batch_committer"]
    assert [r.levelno for r in records] == [logging.WARNING]


# ---------- map_offsets_per_partition ----------


def test_committer_map_offsets_skips_cancelled_tasks(mock_consumer: MockAIOKafkaConsumer) -> None:
    """Offset must not advance past a cancelled task — that message was never processed."""
    tp: typing.Final = TopicPartition(topic="t1", partition=0)
    ok_task: typing.Final = MockAsyncioTask(result="ok")
    cancelled_task: typing.Final = MockAsyncioTask(cancelled=True)
    later_ok_task: typing.Final = MockAsyncioTask(result="ok")

    tasks: typing.Final = [
        KafkaCommitTask(
            asyncio_task=ok_task,  # ty: ignore[invalid-argument-type]
            offset=10,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
        KafkaCommitTask(
            asyncio_task=cancelled_task,  # ty: ignore[invalid-argument-type]
            offset=11,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
        KafkaCommitTask(
            asyncio_task=later_ok_task,  # ty: ignore[invalid-argument-type]
            offset=12,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
    ]

    offsets: typing.Final = _pending_state.map_offsets_per_partition(id(mock_consumer), tasks, {})
    # Only offset 10 is safe to commit; 11 was cancelled, 12 is beyond it.
    assert offsets[tp] == 11  # max safe offset (10) + 1


def test_committer_map_offsets_skips_partition_when_all_cancelled(mock_consumer: MockAIOKafkaConsumer) -> None:
    """If all tasks on a partition are cancelled, that partition is omitted from the commit map."""
    tp: typing.Final = TopicPartition(topic="t1", partition=0)
    cancelled_task: typing.Final = MockAsyncioTask(cancelled=True)
    task: typing.Final = KafkaCommitTask(
        asyncio_task=cancelled_task,  # ty: ignore[invalid-argument-type]
        offset=5,
        consumer=mock_consumer,
        topic_partition=tp,
    )

    offsets: typing.Final = _pending_state.map_offsets_per_partition(id(mock_consumer), [task], {})
    assert tp not in offsets


# ---------- cancellation watermark ----------


def test_map_offsets_records_cancellation_watermark(mock_consumer: MockAIOKafkaConsumer) -> None:
    """A cancelled task records its offset as the partition's watermark."""
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    cancelled_offset: typing.Final = 11
    task: typing.Final = KafkaCommitTask(
        asyncio_task=MockAsyncioTask(cancelled=True),  # ty: ignore[invalid-argument-type]
        offset=cancelled_offset,
        consumer=mock_consumer,
        topic_partition=tp,
    )

    watermarks: dict[tuple[int, TopicPartition], int] = {}
    _pending_state.map_offsets_per_partition(id(mock_consumer), [task], watermarks)

    assert watermarks == {(id(mock_consumer), tp): cancelled_offset}


def test_map_offsets_blocks_partition_when_watermark_present(mock_consumer: MockAIOKafkaConsumer) -> None:
    """A successful task whose offset would advance past the watermark is dropped."""
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    new_task: typing.Final = KafkaCommitTask(
        asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
        offset=20,
        consumer=mock_consumer,
        topic_partition=tp,
    )

    watermarks: dict[tuple[int, TopicPartition], int] = {(id(mock_consumer), tp): 11}
    offsets: typing.Final = _pending_state.map_offsets_per_partition(id(mock_consumer), [new_task], watermarks)

    assert tp not in offsets
    assert watermarks == {(id(mock_consumer), tp): 11}  # unchanged


def test_map_offsets_keeps_earliest_watermark(mock_consumer: MockAIOKafkaConsumer) -> None:
    """When a partition sees a second cancellation at a higher offset, the earlier wins."""
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    later_cancelled: typing.Final = KafkaCommitTask(
        asyncio_task=MockAsyncioTask(cancelled=True),  # ty: ignore[invalid-argument-type]
        offset=50,
        consumer=mock_consumer,
        topic_partition=tp,
    )

    watermarks: dict[tuple[int, TopicPartition], int] = {(id(mock_consumer), tp): 11}
    _pending_state.map_offsets_per_partition(id(mock_consumer), [later_cancelled], watermarks)

    assert watermarks == {(id(mock_consumer), tp): 11}


def test_map_offsets_commits_max_before_cancellation_records_watermark(
    mock_consumer: MockAIOKafkaConsumer,
) -> None:
    """The pre-cancellation max is still committed in the same batch the watermark is recorded."""
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    successful_offset: typing.Final = 9
    cancelled_offset: typing.Final = 10
    tasks: typing.Final = [
        KafkaCommitTask(
            asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
            offset=successful_offset,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
        KafkaCommitTask(
            asyncio_task=MockAsyncioTask(cancelled=True),  # ty: ignore[invalid-argument-type]
            offset=cancelled_offset,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
    ]

    watermarks: dict[tuple[int, TopicPartition], int] = {}
    offsets: typing.Final = _pending_state.map_offsets_per_partition(id(mock_consumer), tasks, watermarks)

    assert offsets == {tp: successful_offset + 1}
    assert watermarks == {(id(mock_consumer), tp): cancelled_offset}


def test_map_offsets_watermark_isolated_per_consumer() -> None:
    """A cancelled task on one consumer must not block commits on another consumer.

    Regression: previously the watermark dict was keyed by partition only, so a single
    handler shared across consumer groups subscribing to the same (topic, partition)
    would have one group's cancellation block the other group's commit.
    """
    consumer_a: typing.Final = MockAIOKafkaConsumer(group_id="group-a")
    consumer_b: typing.Final = MockAIOKafkaConsumer(group_id="group-b")
    tp: typing.Final = TopicPartition(topic="shared", partition=0)

    cancelled_on_a: typing.Final = KafkaCommitTask(
        asyncio_task=MockAsyncioTask(cancelled=True),  # ty: ignore[invalid-argument-type]
        offset=5,
        consumer=consumer_a,
        topic_partition=tp,
    )
    success_on_b: typing.Final = KafkaCommitTask(
        asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
        offset=20,
        consumer=consumer_b,
        topic_partition=tp,
    )

    watermarks: dict[tuple[int, TopicPartition], int] = {}
    _pending_state.map_offsets_per_partition(id(consumer_a), [cancelled_on_a], watermarks)
    assert watermarks == {(id(consumer_a), tp): 5}

    offsets: typing.Final = _pending_state.map_offsets_per_partition(id(consumer_b), [success_on_b], watermarks)
    assert offsets == {tp: 21}, "Consumer B's commit must not be blocked by consumer A's watermark"
    # Consumer A's watermark stays intact for consumer A.
    assert watermarks == {(id(consumer_a), tp): 5}


def test_clear_cancellation_watermarks_delegates_to_pending(committer: KafkaBatchCommitter) -> None:
    """clear_cancellation_watermarks forwards its partitions argument verbatim to PendingCommits."""
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    # Verify the wiring (the right argument is passed through); the clear logic itself is
    # covered against PendingCommits in test_pending_commits.py.
    with patch.object(committer._pending, "clear_watermarks") as mock_clear:
        committer.clear_cancellation_watermarks([tp])
        committer.clear_cancellation_watermarks()
    assert mock_clear.call_count == 2
    assert mock_clear.call_args_list[0].args == ([tp],)
    assert mock_clear.call_args_list[1].args == (None,)


def test_committer_map_offsets_advances_to_max_per_partition(mock_consumer: MockAIOKafkaConsumer) -> None:
    """Offset advances to (max processed + 1) per partition."""
    first_offset: typing.Final = 100
    second_offset: typing.Final = 999
    partition: typing.Final = 1

    tasks: typing.Final[list[KafkaCommitTask]] = []
    # partition 0: offsets 100, 110 (two tasks)
    for off in (first_offset, first_offset + 10):
        tasks.append(
            KafkaCommitTask(
                asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
                offset=off,
                consumer=mock_consumer,
                topic_partition=TopicPartition(topic="t1", partition=0),
            )
        )
    # partition 1: offsets 100, 110, 999 (three tasks; max=999)
    for off in (first_offset, first_offset + 10, second_offset):
        tasks.append(
            KafkaCommitTask(
                asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
                offset=off,
                consumer=mock_consumer,
                topic_partition=TopicPartition(topic="t1", partition=partition),
            )
        )

    offsets: typing.Final = _pending_state.map_offsets_per_partition(id(mock_consumer), tasks, {})
    assert offsets[TopicPartition(topic="t1", partition=0)] == first_offset + 10 + 1
    assert offsets[TopicPartition(topic="t1", partition=partition)] == second_offset + 1


# ---------- extract_ready_prefixes ----------


def test_extract_ready_prefixes_empty_pending() -> None:
    pending: dict[_pending_state.OwnerKey, list[KafkaCommitTask]] = {}
    ready, ready_count = _pending_state.extract_ready_prefixes(pending)
    assert ready == {}
    assert ready_count == 0
    assert pending == {}


def test_extract_ready_prefixes_all_done(mock_consumer: MockAIOKafkaConsumer) -> None:
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    owner: typing.Final = (id(mock_consumer), tp)
    tasks: typing.Final = [
        KafkaCommitTask(
            asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
            offset=offset,
            consumer=mock_consumer,
            topic_partition=tp,
        )
        for offset in (10, 11, 12)
    ]
    pending: dict[_pending_state.OwnerKey, list[KafkaCommitTask]] = {owner: list(tasks)}

    ready, ready_count = _pending_state.extract_ready_prefixes(pending)

    assert ready == {owner: tasks}
    assert ready_count == 3
    assert pending == {}  # partition emptied


def test_extract_ready_prefixes_blocks_on_first_pending(mock_consumer: MockAIOKafkaConsumer) -> None:
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    owner: typing.Final = (id(mock_consumer), tp)
    pending_task: typing.Final = MockAsyncioTask(done=False)
    tasks: typing.Final = [
        KafkaCommitTask(
            asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
            offset=10,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
        KafkaCommitTask(
            asyncio_task=pending_task,  # ty: ignore[invalid-argument-type]
            offset=11,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
        KafkaCommitTask(
            asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
            offset=12,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
    ]
    pending: dict[_pending_state.OwnerKey, list[KafkaCommitTask]] = {owner: list(tasks)}

    ready, ready_count = _pending_state.extract_ready_prefixes(pending)

    assert ready == {owner: [tasks[0]]}  # only the prefix before offset 11
    assert ready_count == 1
    assert pending[owner] == [tasks[1], tasks[2]]


def test_extract_ready_prefixes_cancelled_drops_partition(mock_consumer: MockAIOKafkaConsumer) -> None:
    """Cancelled task drops cancelled + everything after from pending into ready.

    task_done() balances messages_queue.join() that way. map_offsets_per_partition
    separately stops the offset advance at the cancelled task so it gets redelivered.
    """
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    owner: typing.Final = (id(mock_consumer), tp)
    tasks: typing.Final = [
        KafkaCommitTask(
            asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
            offset=10,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
        KafkaCommitTask(
            asyncio_task=MockAsyncioTask(cancelled=True),  # ty: ignore[invalid-argument-type]
            offset=11,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
        KafkaCommitTask(
            asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
            offset=12,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
    ]
    pending: dict[_pending_state.OwnerKey, list[KafkaCommitTask]] = {owner: list(tasks)}

    ready, ready_count = _pending_state.extract_ready_prefixes(pending)

    assert ready == {owner: tasks}  # all three included in ready
    assert ready_count == 3
    assert pending == {}  # partition emptied


def test_insert_sorted_appends_in_order(mock_consumer: MockAIOKafkaConsumer) -> None:
    """In-order arrivals (the common case) just append — no bisect cost."""
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    pending: list[KafkaCommitTask] = []
    for offset in (10, 11, 12):
        _pending_state.insert_sorted(
            pending,
            KafkaCommitTask(
                asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
                offset=offset,
                consumer=mock_consumer,
                topic_partition=tp,
            ),
        )
    assert [t.offset for t in pending] == [10, 11, 12]


def test_insert_sorted_bisects_out_of_order(mock_consumer: MockAIOKafkaConsumer) -> None:
    """An out-of-order task with a lower offset slides into the right position."""
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    pending: list[KafkaCommitTask] = []
    for offset in (10, 11):
        _pending_state.insert_sorted(
            pending,
            KafkaCommitTask(
                asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
                offset=offset,
                consumer=mock_consumer,
                topic_partition=tp,
            ),
        )
    _pending_state.insert_sorted(
        pending,
        KafkaCommitTask(
            asyncio_task=MockAsyncioTask(done=True),  # ty: ignore[invalid-argument-type]
            offset=5,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
    )
    assert [t.offset for t in pending] == [5, 10, 11]


# ---------- _commit_ready ----------


async def test_commit_ready_calls_commit_per_partition_max(
    committer: KafkaBatchCommitter, mock_consumer: MockAIOKafkaConsumer
) -> None:
    """All-done tasks → one commit call with max offset per partition (next-to-fetch = max + 1)."""
    expected_offset: typing.Final = 100

    tp: typing.Final = TopicPartition(topic="t1", partition=0)
    tasks: typing.Final = [
        KafkaCommitTask(
            asyncio_task=MockAsyncioTask(result="ok", done=True),  # ty: ignore[invalid-argument-type]
            offset=offset,
            consumer=mock_consumer,
            topic_partition=tp,
        )
        for offset in (expected_offset, expected_offset + 1)
    ]
    for t in tasks:
        await committer._messages_queue.put(t)
    [await committer._messages_queue.get() for _ in tasks]

    rc = _pending_state.ReadyCommit(
        consumer=mock_consumer,
        offsets=_pending_state.map_offsets_per_partition(id(mock_consumer), tasks, {}),
        tasks=tasks,
    )
    await committer._commit_ready([rc])

    mock_consumer.commit.assert_called_once_with({tp: expected_offset + 2})


async def test_commit_ready_partial_failure_still_commits_offset(
    committer: KafkaBatchCommitter, mock_consumer: MockAIOKafkaConsumer
) -> None:
    """One task raising still commits the partition's max offset.

    Per-task exception logging is owned by the handler's _finish_task callback,
    not the committer.
    """
    failing: typing.Final = MockAsyncioTask(done=True)
    succeeding: typing.Final = MockAsyncioTask(result="ok", done=True)
    tp: typing.Final = TopicPartition(topic="t1", partition=0)

    tasks: typing.Final = [
        KafkaCommitTask(
            asyncio_task=failing,  # ty: ignore[invalid-argument-type]
            offset=100,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
        KafkaCommitTask(
            asyncio_task=succeeding,  # ty: ignore[invalid-argument-type]
            offset=101,
            consumer=mock_consumer,
            topic_partition=tp,
        ),
    ]
    for t in tasks:
        await committer._messages_queue.put(t)
    [await committer._messages_queue.get() for _ in tasks]

    rc = _pending_state.ReadyCommit(
        consumer=mock_consumer,
        offsets=_pending_state.map_offsets_per_partition(id(mock_consumer), tasks, {}),
        tasks=tasks,
    )
    await committer._commit_ready([rc])

    mock_consumer.commit.assert_called_once_with({tp: 102})


async def test_commit_ready_handles_multiple_consumers(committer: KafkaBatchCommitter) -> None:
    """Each consumer's commit is called with only its own partitions — no cross-consumer commits."""
    consumer_a: typing.Final = MockAIOKafkaConsumer()
    consumer_b: typing.Final = MockAIOKafkaConsumer()

    tp_a: typing.Final = TopicPartition(topic="topic-a", partition=0)
    tp_b: typing.Final = TopicPartition(topic="topic-b", partition=0)

    task_a: typing.Final = KafkaCommitTask(
        asyncio_task=MockAsyncioTask(result="ok"),  # ty: ignore[invalid-argument-type]
        offset=10,
        consumer=consumer_a,
        topic_partition=tp_a,
    )
    task_b: typing.Final = KafkaCommitTask(
        asyncio_task=MockAsyncioTask(result="ok"),  # ty: ignore[invalid-argument-type]
        offset=20,
        consumer=consumer_b,
        topic_partition=tp_b,
    )
    for t in (task_a, task_b):
        await committer._messages_queue.put(t)
    [await committer._messages_queue.get() for _ in range(2)]

    rc_a = _pending_state.ReadyCommit(
        consumer=consumer_a,
        offsets=_pending_state.map_offsets_per_partition(id(consumer_a), [task_a], {}),
        tasks=[task_a],
    )
    rc_b = _pending_state.ReadyCommit(
        consumer=consumer_b,
        offsets=_pending_state.map_offsets_per_partition(id(consumer_b), [task_b], {}),
        tasks=[task_b],
    )
    await committer._commit_ready([rc_a, rc_b])

    consumer_a.commit.assert_called_once_with({tp_a: 11})
    consumer_b.commit.assert_called_once_with({tp_b: 21})


async def test_commit_ready_discarded_commit_is_not_a_transient_error(
    committer: KafkaBatchCommitter, mock_consumer: MockAIOKafkaConsumer
) -> None:
    """A commit _call_committer discards is finished, not held for retry."""
    task: typing.Final = MockAsyncioTask(result="ok")
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    commit_task: typing.Final = KafkaCommitTask(
        asyncio_task=task,  # ty: ignore[invalid-argument-type]
        offset=1,
        consumer=mock_consumer,
        topic_partition=tp,
    )
    await committer._messages_queue.put(commit_task)
    await committer._messages_queue.get()

    rc = _pending_state.ReadyCommit(consumer=mock_consumer, offsets={tp: 2}, tasks=[commit_task])
    with patch.object(committer, "_call_committer", new_callable=AsyncMock, return_value=False):
        result: typing.Final = await committer._commit_ready([rc])

    assert result is False
    assert len(committer._pending) == 0


async def test_commit_ready_holds_only_the_consumer_that_hit_a_transient_error(
    committer: KafkaBatchCommitter,
) -> None:
    """One consumer's transient error holds its commit; the other consumer still commits."""
    consumer_a: typing.Final = MockAIOKafkaConsumer()
    consumer_b: typing.Final = MockAIOKafkaConsumer()
    consumer_a.commit.side_effect = KafkaError("transient")  # consumer_a fails

    tp_a: typing.Final = TopicPartition(topic="t", partition=0)
    tp_b: typing.Final = TopicPartition(topic="t", partition=1)
    task_a: typing.Final = KafkaCommitTask(
        asyncio_task=MockAsyncioTask(result="ok"),  # ty: ignore[invalid-argument-type]
        offset=1,
        consumer=consumer_a,
        topic_partition=tp_a,
    )
    task_b: typing.Final = KafkaCommitTask(
        asyncio_task=MockAsyncioTask(result="ok"),  # ty: ignore[invalid-argument-type]
        offset=2,
        consumer=consumer_b,
        topic_partition=tp_b,
    )
    # Both go through the queue once so task_done() balance is maintained.
    for t in (task_a, task_b):
        await committer._messages_queue.put(t)
    [await committer._messages_queue.get() for _ in range(2)]

    rc_a = _pending_state.ReadyCommit(
        consumer=consumer_a,
        offsets=_pending_state.map_offsets_per_partition(id(consumer_a), [task_a], {}),
        tasks=[task_a],
    )
    rc_b = _pending_state.ReadyCommit(
        consumer=consumer_b,
        offsets=_pending_state.map_offsets_per_partition(id(consumer_b), [task_b], {}),
        tasks=[task_b],
    )
    result: typing.Final = await committer._commit_ready([rc_a, rc_b])

    assert result is True
    consumer_b.commit.assert_called_once()
    assert committer._pending.take_ready() == [rc_a]


async def test_commit_ready_cancelled_task_not_logged_as_error(
    committer: KafkaBatchCommitter, mock_consumer: MockAIOKafkaConsumer, caplog: pytest.LogCaptureFixture
) -> None:
    """A cancelled task is not an error — it must not produce an error log line."""
    caplog.set_level(logging.ERROR)
    cancelled: typing.Final = MockAsyncioTask(cancelled=True)
    tp: typing.Final = TopicPartition(topic="t", partition=0)
    commit_task: typing.Final = KafkaCommitTask(
        asyncio_task=cancelled,  # ty: ignore[invalid-argument-type]
        offset=5,
        consumer=mock_consumer,
        topic_partition=tp,
    )
    await committer._messages_queue.put(commit_task)
    await committer._messages_queue.get()

    rc = _pending_state.ReadyCommit(
        consumer=mock_consumer,
        offsets=_pending_state.map_offsets_per_partition(id(mock_consumer), [commit_task], {}),
        tasks=[commit_task],
    )
    await committer._commit_ready([rc])

    assert "Task has finished with an exception" not in caplog.text


# ---------- streaming loop end-to-end ----------


async def _drive_until(predicate: typing.Callable[[], bool], deadline_sec: float = 1.0, poll: float = 0.01) -> None:
    """Yield to the event loop until ``predicate()`` returns True or ``deadline_sec`` elapses."""
    deadline: typing.Final = asyncio.get_event_loop().time() + deadline_sec
    while asyncio.get_event_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(poll)
    msg: typing.Final = "predicate did not become true in time"  # pragma: no cover - only when the predicate times out
    raise AssertionError(msg)  # pragma: no cover - only when the predicate times out


async def test_streaming_commits_when_batch_size_reached() -> None:
    """When total pending crosses commit_batch_size, the loop commits the contiguous-done prefix."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=3)
    committer.spawn()

    async def quick() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    tasks: typing.Final = [asyncio.create_task(quick()) for _ in range(3)]
    for index, task in enumerate(tasks):
        await committer.send_task(
            KafkaCommitTask(
                asyncio_task=task,
                offset=10 + index,
                consumer=consumer,
                topic_partition=tp,
            )
        )

    await _drive_until(lambda: consumer.commit.called)
    consumer.commit.assert_called_once_with({tp: 13})  # offsets 10,11,12 → next-to-fetch 13
    await committer.close()


async def test_streaming_commits_on_timeout() -> None:
    """When timeout fires before batch_size, the loop commits whatever's ready."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.05, commit_batch_size=100)
    committer.spawn()

    async def quick() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    real_task: typing.Final = asyncio.create_task(quick())
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=real_task,
            offset=42,
            consumer=consumer,
            topic_partition=tp,
        )
    )

    await _drive_until(lambda: consumer.commit.called, deadline_sec=2.0)
    consumer.commit.assert_called_once_with({tp: 43})
    await committer.close()


async def test_streaming_commits_on_flush_event_without_stop() -> None:
    """commit_all() must flush without shutting down the committer (for rebalance use)."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()

    async def quick() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    real_task: typing.Final = asyncio.create_task(quick())
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=real_task,
            offset=1,
            consumer=consumer,
            topic_partition=tp,
        )
    )

    await committer.commit_all()

    consumer.commit.assert_called_once_with({tp: 2})
    assert committer.is_healthy  # still running after flush

    await committer.close()


async def test_streaming_commits_on_close_flush() -> None:
    """close() sets _stop_requested → flush triggers commit + shutdown."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()

    async def quick() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=asyncio.create_task(quick()),
            offset=99,
            consumer=consumer,
            topic_partition=tp,
        )
    )

    await committer.close()

    consumer.commit.assert_called_once_with({tp: 100})
    assert not committer.is_healthy


async def test_streaming_clears_flush_event_after_commit_all() -> None:
    """After commit_all(), the flush event must be cleared so subsequent triggers work."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()

    async def quick() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=asyncio.create_task(quick()),
            offset=1,
            consumer=consumer,
            topic_partition=tp,
        )
    )
    await committer.commit_all()
    assert not committer._flush_batch_event.is_set()
    await committer.close()


async def test_streaming_handles_cancelled_error_in_loop(committer: KafkaBatchCommitter) -> None:
    """Re-raise CancelledError from the loop without leaking pending tasks."""
    committer.spawn()
    await asyncio.sleep(0.02)  # let loop reach asyncio.wait

    assert committer._commit_task is not None
    committer._commit_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await committer._commit_task

    assert not committer.is_healthy


async def test_streaming_cancel_with_active_timeout() -> None:
    """Cancelling the loop while a timeout_task is ticking cleans up via finally."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()

    async def gated() -> None:
        await asyncio.sleep(30)

    real_task: typing.Final = asyncio.create_task(gated())
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=real_task,
            offset=10,
            consumer=consumer,
            topic_partition=TopicPartition(topic="t", partition=0),
        )
    )
    await asyncio.sleep(0.02)  # let the loop absorb and start timeout_task

    assert committer._commit_task is not None
    committer._commit_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await committer._commit_task

    assert not committer.is_healthy
    real_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await real_task


async def test_streaming_skips_cancelled_head_in_wait_set() -> None:
    """A cancelled task at the head of pending is not added to the wait set (avoids busy-loop)."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.05, commit_batch_size=100)
    committer.spawn()

    cancelled_task: typing.Final = asyncio.get_event_loop().create_future()
    cancelled_task.cancel()

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=cancelled_task,  # ty: ignore[invalid-argument-type]
            offset=10,
            consumer=consumer,
            topic_partition=tp,
        )
    )

    # Timeout fires → loop's _pending_head_tasks sees the cancelled head and skips it; the
    # subsequent commit drops the cancelled task without advancing offsets.
    await committer.close()
    # No commit was issued for this partition — map_offsets_per_partition produced an empty
    # map (cancelled task), and _call_committer returns early when the offsets dict is empty.
    consumer.commit.assert_not_called()


async def test_streaming_idle_loop_blocks_without_busy_spin(committer: KafkaBatchCommitter) -> None:
    """An idle committer with no pending must not busy-loop on already-done heads."""
    committer.spawn()
    await asyncio.sleep(0.01)

    # No task work, no flush, no shutdown — the loop should be blocked on queue.get / flush.
    assert committer.is_healthy


# ---------- pipelining (the streaming win) ----------


async def test_committer_absorbs_queue_during_slow_handler() -> None:
    """A slow task on one partition must not stall queue absorption for other partitions.

    Today this is the across-batch fix: with the old populate-then-commit loop the queue
    would grow while one batch waits on a slow handler.
    """
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=2)
    committer.spawn()

    slow_event: typing.Final = asyncio.Event()

    async def slow_handler() -> None:
        await slow_event.wait()

    async def fast_handler() -> None:
        return None

    slow_partition: typing.Final = TopicPartition(topic="t", partition=0)
    fast_partition: typing.Final = TopicPartition(topic="t", partition=1)

    # 1) Send the slow task first — it goes into pending and stays not-done.
    slow_task: typing.Final = asyncio.create_task(slow_handler())
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=slow_task,
            offset=1000,
            consumer=consumer,
            topic_partition=slow_partition,
        )
    )

    # 2) Send several fast tasks for a different partition. The streaming committer must
    #    absorb these into pending despite the slow task being in flight, then commit the
    #    fast partition's prefix once batch_size is reached.
    fast_tasks: typing.Final[list[asyncio.Task[None]]] = [asyncio.create_task(fast_handler()) for _ in range(2)]
    for index, t in enumerate(fast_tasks):
        await committer.send_task(
            KafkaCommitTask(
                asyncio_task=t,
                offset=10 + index,
                consumer=consumer,
                topic_partition=fast_partition,
            )
        )

    # The fast partition committed without waiting on the slow one. Wait for the fast
    # partition to actually reach offset 12 — depending on scheduling, the loop may
    # issue a partial commit at 11 first, which is still correct (across-batch pipelining
    # streams whatever's done) but the test asserts the final outcome.
    await _drive_until(
        lambda: any(c.args[0] == {fast_partition: 12} for c in consumer.commit.call_args_list),
        deadline_sec=1.0,
    )
    consumer.commit.assert_any_call({fast_partition: 12})

    slow_event.set()
    await committer.close()
    # After close, the slow partition also commits.
    assert consumer.commit.call_args_list[-1].args[0] == {slow_partition: 1001}


async def test_committer_streaming_drains_on_close() -> None:
    """close() must commit every already-done task before exiting.

    In-flight tasks are dropped (asyncio.wait_for inside close() bounds the wait
    via _shutdown_timeout).
    """
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()

    async def quick() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    done_tasks: typing.Final = [asyncio.create_task(quick()) for _ in range(5)]
    for index, t in enumerate(done_tasks):
        await committer.send_task(
            KafkaCommitTask(
                asyncio_task=t,
                offset=100 + index,
                consumer=consumer,
                topic_partition=tp,
            )
        )

    await committer.close()
    # All five commits collapsed into one call (max offset 104 → next-to-fetch 105).
    consumer.commit.assert_called_once_with({tp: 105})


async def test_commit_all_times_out_on_hung_handler(caplog: pytest.LogCaptureFixture) -> None:
    """commit_all returns within flush_timeout_sec even if an in-flight task never completes."""
    caplog.set_level(logging.WARNING)
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()

    async def hangs() -> None:
        await asyncio.sleep(30)

    hung_task: typing.Final = asyncio.create_task(hangs())
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=hung_task,
            offset=1,
            consumer=consumer,
            topic_partition=TopicPartition(topic="t", partition=0),
        )
    )

    loop: typing.Final = asyncio.get_running_loop()
    started: typing.Final = loop.time()
    await committer.commit_all(flush_timeout_sec=0.1)
    elapsed: typing.Final = loop.time() - started

    assert elapsed < 1.0, f"commit_all blocked on the hung task ({elapsed:.2f}s)"
    assert "flush timed out" in caplog.text
    assert committer.is_healthy  # loop still running after a timed-out flush

    hung_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await hung_task
    await committer.close()


async def test_committer_streaming_merges_held_batch_with_later_offsets() -> None:
    """A batch held after a transient KafkaError merges with higher-offset arrivals.

    The final commit must reflect the max offset across the held batch and the new tasks.
    """
    consumer: typing.Final = MockAIOKafkaConsumer()
    # First commit attempt: transient KafkaError → held. Second attempt: succeeds.
    consumer.commit.side_effect = [KafkaError("transient"), None, None]

    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=2)
    committer.spawn()

    async def quick() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)

    # Send two tasks that trigger the (failing) first commit.
    early_tasks: typing.Final[list[asyncio.Task[None]]] = [asyncio.create_task(quick()) for _ in range(2)]
    for index, t in enumerate(early_tasks):
        await committer.send_task(
            KafkaCommitTask(
                asyncio_task=t,
                offset=100 + index,
                consumer=consumer,
                topic_partition=tp,
            )
        )

    # Wait until the failing commit attempt has occurred and the batch is held.
    await _drive_until(lambda: consumer.commit.call_count >= 1, deadline_sec=1.0)

    # Now send a task with a higher offset while the batch is held.
    late_task: typing.Final = asyncio.create_task(quick())
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=late_task,
            offset=200,  # much higher than the held 100/101
            consumer=consumer,
            topic_partition=tp,
        )
    )

    await committer.close()

    # The final commit must reflect the max processed offset (200 → next-to-fetch 201)
    # merged with the held 100/101.
    final_call: typing.Final = consumer.commit.call_args_list[-1]
    assert final_call.args[0] == {tp: 201}


async def test_send_task_blocks_when_uncommitted_ceiling_reached() -> None:
    """send_task blocks once the uncommitted ceiling is hit, then unblocks as commits drain it."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(
        commit_batch_timeout_sec=10.0, commit_batch_size=100, max_uncommitted_tasks=2
    )
    commit_gate: typing.Final = asyncio.Event()

    async def gated_commit(_offsets: object) -> None:
        await commit_gate.wait()

    consumer.commit.side_effect = gated_commit
    committer.spawn()

    async def done() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)

    async def send(offset: int) -> None:
        await committer.send_task(
            KafkaCommitTask(
                asyncio_task=asyncio.create_task(done()),
                offset=offset,
                consumer=consumer,
                topic_partition=tp,
            )
        )

    await send(1)
    await send(2)  # count now at ceiling (2)

    third: typing.Final = asyncio.create_task(send(3))
    await asyncio.sleep(0.05)
    assert not third.done(), "send_task should block at the uncommitted ceiling"

    # Let the stalled commit complete → count drops → blocked send_task proceeds.
    commit_gate.set()
    await asyncio.wait_for(third, timeout=1.0)
    assert third.done()

    await committer.close()


async def test_send_task_unbounded_when_ceiling_is_none() -> None:
    """max_uncommitted_tasks=None preserves unbounded admission (no blocking)."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(
        commit_batch_timeout_sec=10.0, commit_batch_size=100, max_uncommitted_tasks=None
    )
    consumer.commit.side_effect = lambda _o: asyncio.sleep(30)  # never drains
    committer.spawn()

    async def done() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    for offset in range(5):
        await asyncio.wait_for(
            committer.send_task(
                KafkaCommitTask(
                    asyncio_task=asyncio.create_task(done()),
                    offset=offset,
                    consumer=consumer,
                    topic_partition=tp,
                )
            ),
            timeout=1.0,
        )  # never blocks

    commit_task: typing.Final = committer._commit_task
    assert commit_task is not None
    commit_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await commit_task


async def test_send_task_unblocks_with_dead_committer_error() -> None:
    """A send_task blocked on the ceiling raises CommitterIsDeadError if the loop dies."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(
        commit_batch_timeout_sec=10.0, commit_batch_size=100, max_uncommitted_tasks=1
    )

    async def never_drains(_offsets: object) -> None:
        await asyncio.sleep(30)  # never drains

    consumer.commit.side_effect = never_drains
    committer.spawn()

    async def done() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=asyncio.create_task(done()),
            offset=1,
            consumer=consumer,
            topic_partition=tp,
        )
    )  # count now at ceiling (1)

    blocked: typing.Final = asyncio.create_task(
        committer.send_task(
            KafkaCommitTask(
                asyncio_task=asyncio.create_task(done()),
                offset=2,
                consumer=consumer,
                topic_partition=tp,
            )
        )
    )
    await asyncio.sleep(0.05)
    assert not blocked.done()

    commit_task: typing.Final = committer._commit_task
    assert commit_task is not None
    commit_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await commit_task

    with pytest.raises(CommitterIsDeadError):
        await asyncio.wait_for(blocked, timeout=1.0)


# ---------- close() with already-finished-cleanly task (exception is None) ----------


async def test_committer_close_when_task_already_finished_cleanly(caplog: pytest.LogCaptureFixture) -> None:
    """close() on a committer whose task already completed normally (not crashed, not cancelled).

    Must report nothing — exercise the done-callback's exc-is-None branch.
    """
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.01, commit_batch_size=10)
    committer.spawn()
    # Let the loop run and then let it exit cleanly by requesting shutdown with no pending work.
    committer._stop_requested = True
    committer._flush_batch_event.set()
    # Wait for the task to finish naturally (it has no pending items so is_finished fires quickly).
    assert committer._commit_task is not None
    await asyncio.wait_for(committer._commit_task, timeout=1.0)
    assert committer._commit_task.done()
    assert not committer._commit_task.cancelled()
    assert committer._commit_task.exception() is None  # normal exit, not a crash

    await committer.close()
    assert not _death_records(caplog)


# ---------- _streaming_iteration: accepts_new_work() is False (post-shutdown loop) ----------


async def test_streaming_skips_queue_task_when_shutdown_in_progress() -> None:
    """After shutdown is triggered, the streaming iteration must not include queue_get in the wait set.

    (accepts_new_work() → False).  Exercised by a slow in-flight task that keeps the loop alive
    through at least one post-shutdown iteration.
    """
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()

    # A slow task keeps pending non-empty across the shutdown flush, forcing the loop to
    # re-enter _streaming_iteration with accepts_new_work()=False.
    slow_event: typing.Final = asyncio.Event()

    async def slow() -> None:
        await slow_event.wait()

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    slow_task: typing.Final = asyncio.create_task(slow())
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=slow_task,
            offset=1,
            consumer=consumer,
            topic_partition=tp,
        )
    )

    # Trigger shutdown — sets stop_requested + flush, so the next evaluate() call produces
    # drain_queue_now=True and marks should_shutdown=True.  Loop will re-enter with
    # accepts_new_work()=False while slow_task is still pending.
    close_task: typing.Final = asyncio.create_task(committer.close())
    await asyncio.sleep(0.02)  # let the loop enter the post-shutdown iteration

    # Unblock the slow task so pending drains and the loop can exit.
    slow_event.set()
    await asyncio.wait_for(close_task, timeout=2.0)

    assert not committer.is_healthy
    consumer.commit.assert_called_once_with({tp: 2})


# ---------- committer death is reported at the moment it happens ----------


def _death_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if record.name == "faststream_concurrent_aiokafka.batch_committer" and record.levelno == logging.ERROR
    ]


async def test_committer_reports_the_cause_when_the_main_task_dies(caplog: pytest.LogCaptureFixture) -> None:
    """INVARIANT: the exception that kills the streaming loop is logged at ERROR, carrying itself.

    `_call_committer` handles only `CommitFailedError`, `IllegalStateError` and `KafkaError`;
    anything else ends `_run_commit_process` and the committer never commits again. Every later
    message then hits the `send_task` guard and raises `CommitterIsDeadError`, which names the
    symptom and not the cause. An error reporter that promotes ERROR to an event and keeps lower
    levels as breadcrumbs would otherwise capture only the guard, which is how a released
    `TypeError` from `AIOKafkaConsumer.commit` reached production with no cause attached.
    """
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = TypeError("Key should be TopicPartition instance")
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.05, commit_batch_size=1)
    committer.spawn()

    async def quick() -> None:
        return None

    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=asyncio.create_task(quick()),
            offset=10,
            consumer=consumer,
            topic_partition=TopicPartition(topic="t", partition=0),
        )
    )

    assert committer._commit_task is not None
    await _drive_until(committer._commit_task.done)

    records: typing.Final = _death_records(caplog)
    assert len(records) == 1
    exc_info: typing.Final = records[0].exc_info
    assert exc_info
    assert isinstance(exc_info[1], TypeError)


async def test_committer_death_is_reported_before_any_later_message(caplog: pytest.LogCaptureFixture) -> None:
    """The cause is on the record before the first CommitterIsDeadError, not after it."""
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = TypeError("Key should be TopicPartition instance")
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.05, commit_batch_size=1)
    committer.spawn()

    async def quick() -> None:
        return None

    tp: typing.Final = TopicPartition(topic="t", partition=0)
    await committer.send_task(
        KafkaCommitTask(asyncio_task=asyncio.create_task(quick()), offset=10, consumer=consumer, topic_partition=tp)
    )

    assert committer._commit_task is not None
    await _drive_until(committer._commit_task.done)

    assert _death_records(caplog)
    assert not committer.is_healthy
    with pytest.raises(CommitterIsDeadError):
        await committer.send_task(
            KafkaCommitTask(asyncio_task=asyncio.create_task(quick()), offset=11, consumer=consumer, topic_partition=tp)
        )


async def test_committer_cancellation_is_not_reported_as_a_death(caplog: pytest.LogCaptureFixture) -> None:
    """Shutdown cancels the loop; that is not a failure and must not reach an error reporter."""
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.05, commit_batch_size=1)
    committer.spawn()

    assert committer._commit_task is not None
    committer._commit_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await committer._commit_task
    await asyncio.sleep(0)

    assert not _death_records(caplog)


# ---------- transient commit errors ----------


async def _never_finishes() -> None:
    await asyncio.Event().wait()


async def _finishes() -> None:
    return None


def _commit_task(consumer: MockAIOKafkaConsumer, partition: int, task: asyncio.Task[None]) -> KafkaCommitTask:
    return KafkaCommitTask(
        asyncio_task=task, offset=100, consumer=consumer, topic_partition=TopicPartition(topic="t", partition=partition)
    )


async def _cancel_all(committer: KafkaBatchCommitter, *tasks: asyncio.Task[typing.Any]) -> None:
    assert committer._commit_task is not None
    for task in (committer._commit_task, *tasks):
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_commit_all_retries_a_transient_error_within_the_flush_timeout(caplog: pytest.LogCaptureFixture) -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = [KafkaError("blip"), None]
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.5, commit_batch_size=100)
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))

    await committer.commit_all(flush_timeout_sec=0.5)

    assert "commit_all flush timed out" not in caplog.text
    assert consumer.commit.call_args_list[-1].args[0] == {TopicPartition(topic="t", partition=0): 101}
    await committer.close()


async def test_commit_retries_back_off_during_a_flush() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = KafkaError("outage")
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()
    in_flight: typing.Final = asyncio.create_task(_never_finishes())
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))
    await committer.send_task(_commit_task(consumer, 1, in_flight))
    await _drive_until(lambda: len(committer._pending) == 2)

    await committer.commit_all(flush_timeout_sec=0.5)

    assert consumer.commit.call_count <= 4  # attempts at about 0, 0.1 and 0.3s
    await _cancel_all(committer, in_flight)


async def test_flush_urgency_ends_when_commit_all_times_out() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = KafkaError("outage")
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()
    in_flight: typing.Final = asyncio.create_task(_never_finishes())
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))
    await committer.send_task(_commit_task(consumer, 1, in_flight))
    await _drive_until(lambda: len(committer._pending) == 2)

    await committer.commit_all(flush_timeout_sec=0.25)
    calls_when_flush_ended: typing.Final = consumer.commit.call_count
    await asyncio.sleep(0.5)

    assert consumer.commit.call_count == calls_when_flush_ended
    await _cancel_all(committer, in_flight)


async def test_one_commit_all_timing_out_keeps_the_flush_for_another_waiter() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = [KafkaError("blip"), None]
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()
    in_flight: typing.Final = asyncio.create_task(_never_finishes())
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))
    await committer.send_task(_commit_task(consumer, 1, in_flight))
    await _drive_until(lambda: len(committer._pending) == 2)

    long_wait: typing.Final = asyncio.create_task(committer.commit_all(flush_timeout_sec=1.0))
    await committer.commit_all(flush_timeout_sec=0.05)
    await _drive_until(lambda: consumer.commit.call_count >= 2, deadline_sec=0.5)

    assert consumer.commit.call_args_list[1].args[0] == {TopicPartition(topic="t", partition=0): 101}
    await _cancel_all(committer, in_flight, long_wait)


async def test_close_retries_a_transient_error_before_exiting() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = [KafkaError("blip"), None]
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))

    await committer.close()

    assert consumer.commit.call_count == 2
    assert consumer.commit.call_args_list[-1].args[0] == {TopicPartition(topic="t", partition=0): 101}


async def test_transient_error_outside_a_flush_retries_after_the_batch_timeout() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = [KafkaError("blip"), None]
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.2, commit_batch_size=100)
    committer.spawn()
    loop: typing.Final = asyncio.get_running_loop()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))

    await _drive_until(lambda: consumer.commit.call_count >= 1)
    failed_at: typing.Final = loop.time()
    await _drive_until(lambda: consumer.commit.call_count >= 2)

    assert loop.time() - failed_at >= 0.15
    await committer.close()


async def test_a_streak_of_transient_errors_logs_one_error(caplog: pytest.LogCaptureFixture) -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = [KafkaError("a"), KafkaError("b"), KafkaError("c"), None]
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))

    with caplog.at_level(logging.INFO, logger="faststream_concurrent_aiokafka.batch_committer"):
        await committer.commit_all(flush_timeout_sec=2.0)

    records: typing.Final = [r for r in caplog.records if r.name == "faststream_concurrent_aiokafka.batch_committer"]
    errors: typing.Final = [r for r in records if r.levelno == logging.ERROR]
    warnings: typing.Final = [r for r in records if r.levelno == logging.WARNING]
    infos: typing.Final = [r for r in records if r.levelno == logging.INFO]
    assert len(errors) == 1
    assert errors[0].exc_info is not None
    assert len(warnings) == 2
    assert all(r.exc_info is None for r in warnings)
    assert len(infos) == 1
    await committer.close()


def _committer_errors(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r
        for r in caplog.records
        if r.name == "faststream_concurrent_aiokafka.batch_committer" and r.levelno == logging.ERROR
    ]


def _exc_type(record: logging.LogRecord) -> type[BaseException] | None:
    assert isinstance(record.exc_info, tuple)
    return record.exc_info[0]


async def test_a_non_retriable_commit_error_is_logged_as_needing_a_fix(caplog: pytest.LogCaptureFixture) -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = [GroupAuthorizationFailedError("group"), None]
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))

    with caplog.at_level(logging.ERROR, logger="faststream_concurrent_aiokafka.batch_committer"):
        await committer.commit_all(flush_timeout_sec=1.0)

    errors: typing.Final = _committer_errors(caplog)
    assert len(errors) == 1
    assert "non-retriable" in errors[0].getMessage()
    assert _exc_type(errors[0]) is GroupAuthorizationFailedError
    await committer.close()


async def test_a_non_retriable_error_mid_streak_logs_its_own_error(caplog: pytest.LogCaptureFixture) -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = [
        KafkaConnectionError("down"),
        TopicAuthorizationFailedError({"t"}),
        TopicAuthorizationFailedError({"t"}),
        None,
    ]
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))

    with caplog.at_level(logging.WARNING, logger="faststream_concurrent_aiokafka.batch_committer"):
        await committer.commit_all(flush_timeout_sec=2.0)

    errors: typing.Final = _committer_errors(caplog)
    assert [_exc_type(r) for r in errors] == [KafkaConnectionError, TopicAuthorizationFailedError]
    assert "non-retriable" not in errors[0].getMessage()
    assert "non-retriable" in errors[1].getMessage()
    assert len([r for r in caplog.records if r.levelno == logging.WARNING]) == 1
    await committer.close()


async def test_a_commit_timeout_is_not_reported_as_non_retriable(caplog: pytest.LogCaptureFixture) -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = [KafkaTimeoutError("slow"), None]
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))

    with caplog.at_level(logging.ERROR, logger="faststream_concurrent_aiokafka.batch_committer"):
        await committer.commit_all(flush_timeout_sec=1.0)

    errors: typing.Final = _committer_errors(caplog)
    assert len(errors) == 1
    assert "non-retriable" not in errors[0].getMessage()
    await committer.close()


async def test_a_non_retriable_error_is_reported_again_in_a_later_streak(caplog: pytest.LogCaptureFixture) -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = [
        GroupAuthorizationFailedError("group"),
        None,
        GroupAuthorizationFailedError("group"),
        None,
    ]
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()

    with caplog.at_level(logging.ERROR, logger="faststream_concurrent_aiokafka.batch_committer"):
        await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))
        await committer.commit_all(flush_timeout_sec=1.0)
        await committer.send_task(_commit_task(consumer, 1, asyncio.create_task(_finishes())))
        await committer.commit_all(flush_timeout_sec=1.0)

    assert len([r for r in _committer_errors(caplog) if "non-retriable" in r.getMessage()]) == 2
    await committer.close()


async def test_a_non_retriable_error_holds_the_batch_and_keeps_the_committer_alive() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = [GroupAuthorizationFailedError("group"), GroupAuthorizationFailedError("group"), None]
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))

    await committer.commit_all(flush_timeout_sec=1.0)

    assert committer.is_healthy
    assert consumer.commit.call_count == 3
    assert consumer.commit.call_args_list[-1].args[0] == {TopicPartition(topic="t", partition=0): 101}
    await committer.close()


async def test_another_consumer_groups_in_flight_task_does_not_delay_a_commit() -> None:
    group_a: typing.Final = MockAIOKafkaConsumer(group_id="a")
    group_b: typing.Final = MockAIOKafkaConsumer(group_id="b")
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=0.05, commit_batch_size=100)
    committer.spawn()
    in_flight: typing.Final = asyncio.create_task(_never_finishes())
    await committer.send_task(_commit_task(group_a, 0, in_flight))
    await committer.send_task(
        KafkaCommitTask(
            asyncio_task=asyncio.create_task(_finishes()),
            offset=101,
            consumer=group_b,
            topic_partition=TopicPartition(topic="t", partition=0),
        )
    )

    await _drive_until(lambda: group_b.commit.call_count >= 1, deadline_sec=0.5)

    assert group_b.commit.call_args.args[0] == {TopicPartition(topic="t", partition=0): 102}
    group_a.commit.assert_not_called()
    await _cancel_all(committer, in_flight)


def _ready_commit(consumer: MockAIOKafkaConsumer, offset: int) -> _pending_state.ReadyCommit:
    task: typing.Final = KafkaCommitTask(
        asyncio_task=MockAsyncioTask(result="ok"),  # ty: ignore[invalid-argument-type]
        offset=offset - 1,
        consumer=consumer,
        topic_partition=TopicPartition(topic="t", partition=0),
    )
    return _pending_state.ReadyCommit(
        consumer=consumer, offsets={TopicPartition(topic="t", partition=0): offset}, tasks=[task]
    )


def _commit_blocked_until(release: asyncio.Event, events: list[str]) -> typing.Callable[..., typing.Awaitable[None]]:
    async def commit(offsets: dict[TopicPartition, int]) -> None:
        offset: typing.Final = next(iter(offsets.values()))
        events.append(f"start {offset}")
        if len(events) == 1:
            await release.wait()
        events.append(f"done {offset}")

    return commit


async def test_a_commit_that_outlives_the_timeout_is_a_transient_error() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    release: typing.Final = asyncio.Event()
    consumer.commit.side_effect = _commit_blocked_until(release, [])
    committer: typing.Final = KafkaBatchCommitter(commit_timeout_sec=0.05)

    result: typing.Final = await committer._call_committer(_ready_commit(consumer, 101))

    assert isinstance(result, KafkaTimeoutError)
    release.set()


async def test_no_second_commit_is_sent_while_one_is_outstanding() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    release: typing.Final = asyncio.Event()
    consumer.commit.side_effect = _commit_blocked_until(release, [])
    committer: typing.Final = KafkaBatchCommitter(commit_timeout_sec=0.05)
    await committer._call_committer(_ready_commit(consumer, 101))

    result: typing.Final = await committer._call_committer(_ready_commit(consumer, 102))

    assert isinstance(result, KafkaTimeoutError)
    assert consumer.commit.call_count == 1
    release.set()


async def test_commits_resume_in_order_once_the_outstanding_commit_finishes() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    release: typing.Final = asyncio.Event()
    events: typing.Final[list[str]] = []
    consumer.commit.side_effect = _commit_blocked_until(release, events)
    committer: typing.Final = KafkaBatchCommitter(commit_timeout_sec=0.05)
    await committer._call_committer(_ready_commit(consumer, 101))
    release.set()

    result: typing.Final = await committer._call_committer(_ready_commit(consumer, 102))

    assert result is True
    assert events == ["start 101", "done 101", "start 102", "done 102"]


async def test_commit_all_drains_after_a_commit_outlived_its_timeout(caplog: pytest.LogCaptureFixture) -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    release: typing.Final = asyncio.Event()
    events: typing.Final[list[str]] = []
    consumer.commit.side_effect = _commit_blocked_until(release, events)
    committer: typing.Final = KafkaBatchCommitter(
        commit_batch_timeout_sec=10.0, commit_batch_size=100, commit_timeout_sec=0.05
    )
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))
    asyncio.get_running_loop().call_later(0.2, release.set)

    await committer.commit_all(flush_timeout_sec=1.0)

    assert "commit_all flush timed out" not in caplog.text
    assert events[:2] == ["start 101", "done 101"]
    await committer.close()


async def test_a_commit_timeout_is_logged_as_a_transient_error(caplog: pytest.LogCaptureFixture) -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    release: typing.Final = asyncio.Event()
    consumer.commit.side_effect = _commit_blocked_until(release, [])
    committer: typing.Final = KafkaBatchCommitter(
        commit_batch_timeout_sec=10.0, commit_batch_size=100, commit_timeout_sec=0.05
    )
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))
    asyncio.get_running_loop().call_later(0.2, release.set)

    with caplog.at_level(logging.ERROR, logger="faststream_concurrent_aiokafka.batch_committer"):
        await committer.commit_all(flush_timeout_sec=1.0)

    errors: typing.Final = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    exc_info: typing.Final = errors[0].exc_info
    assert isinstance(exc_info, tuple)
    assert exc_info[0] is KafkaTimeoutError
    await committer.close()


async def test_commit_timeout_none_waits_for_a_slow_commit() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    release: typing.Final = asyncio.Event()
    consumer.commit.side_effect = _commit_blocked_until(release, [])
    committer: typing.Final = KafkaBatchCommitter(commit_timeout_sec=None)
    asyncio.get_running_loop().call_later(0.1, release.set)

    result: typing.Final = await committer._call_committer(_ready_commit(consumer, 101))

    assert result is True


async def test_close_cancels_a_commit_still_outstanding_at_shutdown() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = _commit_blocked_until(asyncio.Event(), [])
    committer: typing.Final = KafkaBatchCommitter(
        commit_batch_timeout_sec=0.05, commit_batch_size=100, commit_timeout_sec=0.05, shutdown_timeout_sec=0.2
    )
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))
    await _drive_until(lambda: consumer in committer._outstanding_commits)
    outstanding: typing.Final = committer._outstanding_commits[consumer]

    await committer.close()
    await asyncio.sleep(0)

    assert outstanding.cancelled()


async def test_commit_stall_sec_is_zero_while_commits_succeed() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    assert committer.commit_stall_sec == 0.0
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))

    await committer.commit_all(flush_timeout_sec=1.0)

    assert committer.commit_stall_sec == 0.0
    await committer.close()


async def test_commit_stall_sec_counts_from_the_first_failure_until_a_commit_succeeds() -> None:
    consumer: typing.Final = MockAIOKafkaConsumer()
    consumer.commit.side_effect = KafkaError("outage")
    committer: typing.Final = KafkaBatchCommitter(commit_batch_timeout_sec=10.0, commit_batch_size=100)
    committer.spawn()
    await committer.send_task(_commit_task(consumer, 0, asyncio.create_task(_finishes())))
    flush: typing.Final = asyncio.create_task(committer.commit_all(flush_timeout_sec=2.0))
    await _drive_until(lambda: consumer.commit.call_count >= 2)
    stalled_early: typing.Final = committer.commit_stall_sec
    await asyncio.sleep(0.2)

    assert stalled_early > 0.0
    assert committer.commit_stall_sec >= stalled_early + 0.15

    consumer.commit.side_effect = None
    await flush
    assert committer.commit_stall_sec == 0.0
    await committer.close()


def test_committer_uses_the_default_commit_timeout() -> None:
    assert KafkaBatchCommitter()._commit_timeout == consts.DEFAULT_COMMIT_TIMEOUT_SEC


async def test_commit_rechecks_boundary_after_scheduling(mock_consumer: MockAIOKafkaConsumer) -> None:
    partition = TopicPartition("source", 0)
    boundary = _pending_state.RedeliveryBoundary()
    ready = _pending_state.ReadyCommit(
        consumer=mock_consumer, offsets={partition: 1}, tasks=[], boundaries={partition: boundary}
    )
    committer = KafkaBatchCommitter()
    outstanding = asyncio.get_running_loop().create_future()
    committer._outstanding_commits[mock_consumer] = outstanding

    attempt = asyncio.create_task(committer._call_committer(ready))
    await asyncio.sleep(0)
    boundary.retired = True
    outstanding.set_result(None)

    assert await attempt is True
    mock_consumer.commit.assert_not_awaited()
