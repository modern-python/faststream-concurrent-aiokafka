import asyncio
import bisect
import dataclasses
import operator
import typing
from collections.abc import Callable

from aiokafka.structs import TopicPartition


_OFFSET_KEY: typing.Final = operator.attrgetter("offset")
# (id(consumer), partition): one owner of a partition. Pending lists and watermarks share it.
OwnerKey: typing.TypeAlias = tuple[int, TopicPartition]


@dataclasses.dataclass(slots=True)
class RedeliveryBoundary:
    offset: int | None = None
    is_current: Callable[[], bool] | None = None
    retired: bool = False

    def owned(self) -> bool:
        return self.is_current is None or self.is_current()

    def valid(self) -> bool:
        return not self.retired and self.owned()

    def request(self, offset: int) -> None:
        self.offset = offset if self.offset is None else min(self.offset, offset)


@dataclasses.dataclass(frozen=True, kw_only=True, slots=True)
class KafkaCommitTask:
    asyncio_task: asyncio.Task[typing.Any]
    topic_partition: TopicPartition
    offset: int
    consumer: typing.Any
    redelivery: RedeliveryBoundary | None = None


def insert_sorted(partition_pending: list[KafkaCommitTask], new_ct: KafkaCommitTask) -> None:
    # Common case: tasks arrive from the broker in offset order, so append is correct and
    # the list stays sorted; bisect handles a rare out-of-order arrival in O(log N).
    if not partition_pending or partition_pending[-1].offset <= new_ct.offset:
        partition_pending.append(new_ct)
    else:
        bisect.insort(partition_pending, new_ct, key=_OFFSET_KEY)


def extract_ready_prefixes(
    pending: dict[OwnerKey, list[KafkaCommitTask]],
) -> tuple[dict[OwnerKey, list[KafkaCommitTask]], int]:
    # Pending lists are maintained in offset order by insert_sorted. Per owner, find
    # the first not-done task; tasks before it form the contiguous-done prefix and become
    # "ready". A cancelled task is treated as a hard boundary: cancelled + everything after
    # is dropped from pending and added to ready (so task_done() balances
    # messages_queue.join), while map_offsets_per_partition stops the offset advance at
    # the cancelled task so the uncommitted offsets get redelivered on restart
    # (at-least-once). Returns (ready, count) so the caller can update its cached
    # pending_count without re-summing list lengths.
    ready: dict[OwnerKey, list[KafkaCommitTask]] = {}
    ready_count = 0
    empty_owners: list[OwnerKey] = []
    for owner, partition_pending in pending.items():
        invalid = [task for task in partition_pending if task.redelivery is not None and not task.redelivery.valid()]
        if invalid:
            ready[owner] = invalid
            ready_count += len(invalid)
            partition_pending[:] = [
                task for task in partition_pending if task.redelivery is None or task.redelivery.valid()
            ]
        prefix_end = 0
        for index, task in enumerate(partition_pending):
            if task.asyncio_task.cancelled():
                prefix_end = len(partition_pending)
                break
            if not task.asyncio_task.done():
                prefix_end = index
                break
            prefix_end = index + 1

        if prefix_end > 0:
            ready.setdefault(owner, []).extend(partition_pending[:prefix_end])
            ready_count += prefix_end
            del partition_pending[:prefix_end]
        if not partition_pending:
            empty_owners.append(owner)

    for owner in empty_owners:
        del pending[owner]
    return ready, ready_count


def map_offsets_per_partition(
    consumer_id: int,
    consumer_tasks: list[KafkaCommitTask],
    watermarks: dict[OwnerKey, int],
) -> dict[TopicPartition, int]:
    # `watermarks` is mutated: any cancelled task seen here records (or lowers) the
    # (consumer, partition) watermark. Subsequent batches for the same consumer will see
    # it and skip advancing past it. Other consumers (different group, same partition)
    # have their own keys and are unaffected. Caller (the committer) owns the dict.
    by_partition: dict[TopicPartition, list[KafkaCommitTask]] = {}
    for task in consumer_tasks:
        by_partition.setdefault(task.topic_partition, []).append(task)

    partitions_to_offsets: dict[TopicPartition, int] = {}
    for partition, tasks in by_partition.items():
        wm_key: OwnerKey = (consumer_id, partition)
        max_offset: int | None = None
        for task in sorted(tasks, key=_OFFSET_KEY):
            if task.redelivery is not None and not task.redelivery.valid():
                continue
            boundary = task.redelivery.offset if task.redelivery is not None else None
            if boundary is not None and task.offset >= boundary:
                break
            if task.asyncio_task.cancelled():
                # Earliest cancelled wins: a later batch may not see the earlier
                # cancellation, so without min() we could forget it and accidentally
                # advance past the boundary.
                existing = watermarks.get(wm_key)
                if existing is None or task.offset < existing:
                    watermarks[wm_key] = task.offset
                break
            max_offset = task.offset
        if max_offset is None:
            continue
        wm = watermarks.get(wm_key)
        if wm is not None and (max_offset + 1) > wm:
            # Advancing would jump past the cancelled boundary — skip this partition
            # until the watermark is cleared on rebalance.
            continue
        # Kafka commits the *next* offset to fetch, so committed = processed_max + 1
        partitions_to_offsets[partition] = max_offset + 1
    return partitions_to_offsets


@dataclasses.dataclass(frozen=True, slots=True)
class ReadyCommit:
    # consumer typed Any to match KafkaCommitTask.consumer (avoids importing aiokafka at runtime)
    consumer: typing.Any
    offsets: dict[TopicPartition, int]
    tasks: list[KafkaCommitTask]
    boundaries: dict[TopicPartition, RedeliveryBoundary] = dataclasses.field(default_factory=dict)

    def valid_offsets(self) -> dict[TopicPartition, int]:
        return {
            partition: offset
            for partition, offset in self.offsets.items()
            if (boundary := self.boundaries.get(partition)) is None
            or (boundary.valid() and (boundary.offset is None or offset <= boundary.offset))
        }


class PendingCommits:
    """Owns per-owner pending commit tasks, held failed commits, pending count, and cancellation watermarks.

    Synchronous and single-owner: the committer's streaming loop is the sole
    mutator, so no locking is needed. Reads asyncio task state (done/cancelled)
    but never awaits and never performs I/O.
    """

    def __init__(self) -> None:
        self._pending: dict[OwnerKey, list[KafkaCommitTask]] = {}
        self._count: int = 0
        self._watermarks: dict[OwnerKey, int] = {}
        # Commits that hit a transient error; take_ready() returns them again, merged per consumer.
        self._held: list[ReadyCommit] = []

    def __len__(self) -> int:
        return self._count

    def absorb(self, ct: KafkaCommitTask) -> None:
        insert_sorted(self._pending.setdefault((id(ct.consumer), ct.topic_partition), []), ct)
        self._count += 1

    def hold(self, rc: ReadyCommit) -> None:
        self._held.append(rc)
        self._count += len(rc.tasks)

    def take_ready(self) -> list[ReadyCommit]:
        # Extract each partition's contiguous-done prefix (cancelled = hard
        # boundary), then group by consumer and apply the watermark floor.
        # Atomic and synchronous: pending + watermark mutation both happen here,
        # before any I/O the committer performs on the returned offsets.
        ready, ready_count = extract_ready_prefixes(self._pending)
        self._count -= ready_count
        flat: list[KafkaCommitTask] = [t for tasks in ready.values() for t in tasks]
        by_consumer: dict[int, list[KafkaCommitTask]] = {}
        for task in flat:
            by_consumer.setdefault(id(task.consumer), []).append(task)
        fresh: list[ReadyCommit] = []
        for consumer_id, tasks in by_consumer.items():
            offsets = map_offsets_per_partition(consumer_id, tasks, self._watermarks)
            boundaries = {
                task.topic_partition: task.redelivery
                for task in tasks
                if task.redelivery is not None
                and task.redelivery.valid()
                and offsets.get(task.topic_partition) == task.offset + 1
            }
            fresh.append(ReadyCommit(consumer=tasks[0].consumer, offsets=offsets, tasks=tasks, boundaries=boundaries))
        held, self._held = self._held, []
        self._count -= sum(len(rc.tasks) for rc in held)
        merged: dict[int, ReadyCommit] = {}
        for batch in (*held, *fresh):
            rc = dataclasses.replace(batch, offsets=batch.valid_offsets())
            prior = merged.get(id(rc.consumer))
            if prior is None:
                merged[id(rc.consumer)] = rc
                continue
            offsets = dict(prior.offsets)
            boundaries = dict(prior.boundaries)
            for partition, offset in rc.offsets.items():
                if partition not in offsets or offset >= offsets[partition]:
                    offsets[partition] = offset
                    if partition in rc.boundaries:
                        boundaries[partition] = rc.boundaries[partition]
                    else:
                        boundaries.pop(partition, None)
            merged[id(rc.consumer)] = ReadyCommit(
                consumer=rc.consumer, offsets=offsets, tasks=[*prior.tasks, *rc.tasks], boundaries=boundaries
            )
        return list(merged.values())

    def clear_watermarks(self, partitions: typing.Iterable[TopicPartition] | None = None) -> None:
        # Drops every consumer's floor for the given partitions, not just one owner's. This
        # is safe because cancellation watermarks are only ever written during handler.stop()
        # — the sole path that cancels user tasks — when every consumer sharing this
        # PendingCommits is torn down together. There is therefore no live consumer whose
        # floor could be wrongly cleared here and then advance past its cancelled offset. If a
        # non-shutdown task-cancellation path is ever added, scope this to the revoked
        # consumer's id instead (see test_clear_cancellation_watermarks_delegates_to_pending).
        if partitions is None:
            self._watermarks.clear()
            return
        target: typing.Final = set(partitions)
        for key in [k for k in self._watermarks if k[1] in target]:
            del self._watermarks[key]
