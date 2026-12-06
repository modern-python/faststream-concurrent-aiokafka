"""Pins aiokafka behaviour the committer's commit timeout is built around.

Cancelling `consumer.commit()` releases aiokafka's commit lock while the shielded request keeps
running, so a retry can land before the request it replaced. If this test starts failing, aiokafka
has changed that behaviour and the outstanding-commit bookkeeping in `KafkaBatchCommitter` may no
longer be needed.
"""

import asyncio
import functools
import typing
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiokafka import AIOKafkaConsumer
from aiokafka.consumer.group_coordinator import GroupCoordinator
from aiokafka.errors import GroupLoadInProgressError
from aiokafka.protocol.commit import OffsetCommitRequest, OffsetCommitRequest_v2, OffsetCommitResponse_v2
from aiokafka.structs import TopicPartition

from faststream_concurrent_aiokafka._pending_state import ReadyCommit, RedeliveryBoundary
from faststream_concurrent_aiokafka.batch_committer import KafkaBatchCommitter, KafkaCommitTask


class _Coordinator:
    def __init__(self) -> None:
        self._commit_lock = asyncio.Lock()
        self._retry_backoff_ms = 100
        self.release_first = asyncio.Event()
        self.events: list[str] = []

    async def ensure_coordinator_known(self) -> None:
        return None

    async def _do_commit_offsets(self, _assignment: object, offsets: dict[str, int]) -> None:
        self.events.append(f"start {offsets['p']}")
        if offsets["p"] == 101:
            await self.release_first.wait()
        self.events.append(f"done {offsets['p']}")


async def test_a_cancelled_commit_can_land_after_its_retry() -> None:
    coordinator: typing.Final = _Coordinator()
    first: typing.Final = asyncio.ensure_future(GroupCoordinator.commit_offsets(coordinator, None, {"p": 101}))  # ty: ignore[invalid-argument-type]
    await asyncio.sleep(0.01)
    first.cancel()
    await asyncio.sleep(0)

    await GroupCoordinator.commit_offsets(coordinator, None, {"p": 102})  # ty: ignore[invalid-argument-type]
    coordinator.release_first.set()
    await asyncio.sleep(0.01)

    assert coordinator.events == ["start 101", "start 102", "done 102", "done 101"]


async def test_commit_retry_after_reassignment_cannot_skip_replay(monkeypatch: pytest.MonkeyPatch) -> None:
    partition = TopicPartition("source", 0)
    consumer = AIOKafkaConsumer(partition.topic, group_id="replay", enable_auto_commit=False)
    subscription = consumer._subscription  # noqa: SLF001
    subscription.assign_from_subscribed({partition})
    coordinator = MagicMock(
        spec=GroupCoordinator,
        _commit_lock=asyncio.Lock(),
        _retry_backoff_ms=0,
        group_id="replay",
        member_id="member",
        generation=1,
        coordinator_id=0,
        ensure_coordinator_known=AsyncMock(),
        close=AsyncMock(),
    )
    coordinator.commit_offsets = functools.partial(GroupCoordinator.commit_offsets, coordinator)
    coordinator._do_commit_offsets = functools.partial(GroupCoordinator._do_commit_offsets, coordinator)  # noqa: SLF001

    committed = 100
    requests: list[tuple[int, int]] = []

    async def send_commit(request: OffsetCommitRequest | OffsetCommitRequest_v2) -> OffsetCommitResponse_v2:
        nonlocal committed
        build = getattr(request, "build", None)
        wire_request: typing.Any = build(OffsetCommitRequest_v2) if callable(build) else request
        generation = wire_request.consumer_group_generation_id
        offset = wire_request.topics[0][1][0][1]
        requests.append((generation, offset))
        if generation == 1:
            subscription.begin_reassignment()
            subscription.assign_from_subscribed({partition})
            coordinator.generation = 2
            return OffsetCommitResponse_v2([(partition.topic, [(partition.partition, GroupLoadInProgressError.errno)])])
        committed = offset
        return OffsetCommitResponse_v2([(partition.topic, [(partition.partition, 0)])])

    coordinator._send_req = send_commit  # noqa: SLF001
    monkeypatch.setattr(consumer, "_coordinator", coordinator)

    committer = KafkaBatchCommitter(commit_batch_size=1)
    committer.spawn()

    async def process(offset: int) -> None:
        assert subscription.subscription is not None
        assignment = subscription.subscription.assignment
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

    try:
        await process(101)
        await committer.commit_all(flush_timeout_sec=1)
        assert requests == [(1, 102)]
        assert committed == 100

        replayed = list(range(committed, 102))
        assert replayed == [100, 101]
        for offset in replayed:
            await process(offset)
        await committer.commit_all(flush_timeout_sec=1)
        assert requests[-1] == (2, 102)
        assert committed == 102
    finally:
        await committer.close()
        await consumer.stop()


@pytest.mark.parametrize("assigned", [False, True])
async def test_commit_drops_assignment_lost_before_sending(monkeypatch: pytest.MonkeyPatch, assigned: bool) -> None:
    partition = TopicPartition("source", 0)
    consumer = AIOKafkaConsumer(group_id="replay", enable_auto_commit=False)
    if assigned:
        consumer.assign([partition])
    coordinator = MagicMock(
        spec=GroupCoordinator,
        generation=1,
        member_id="member",
        _commit_lock=asyncio.Lock(),
        _do_commit_offsets=AsyncMock(),
        ensure_coordinator_known=AsyncMock(side_effect=consumer.unsubscribe),
        close=AsyncMock(),
    )
    monkeypatch.setattr(consumer, "_coordinator", coordinator)
    ready = ReadyCommit(consumer=consumer, offsets={partition: 1}, tasks=[])
    try:
        assert await KafkaBatchCommitter()._call_committer(ready) is False  # noqa: SLF001
        coordinator._do_commit_offsets.assert_not_awaited()  # noqa: SLF001
    finally:
        await consumer.stop()
