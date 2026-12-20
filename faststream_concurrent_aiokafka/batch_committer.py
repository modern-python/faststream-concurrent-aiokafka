import asyncio
import contextlib
import dataclasses
import logging
import typing
from collections import Counter

from aiokafka import AIOKafkaConsumer
from aiokafka.consumer.group_coordinator import GroupCoordinator
from aiokafka.errors import (
    CommitFailedError,
    IllegalGenerationError,
    IllegalStateError,
    KafkaError,
    KafkaTimeoutError,
    RebalanceInProgressError,
    UnknownMemberIdError,
)
from aiokafka.structs import OffsetAndMetadata, TopicPartition

from faststream_concurrent_aiokafka import _commit_scheduler, _pending_state, consts
from faststream_concurrent_aiokafka._pending_state import KafkaCommitTask
from faststream_concurrent_aiokafka.metrics import MetricsRecorder, _consumer_group, _noop_recorder, _safe_emit


logger = logging.getLogger(__name__)


class CommitterIsDeadError(Exception): ...


@dataclasses.dataclass(kw_only=True, slots=True)
class _LoopTasks:
    """The three asyncio wait-tasks the streaming select multiplexes."""

    queue_get_task: asyncio.Task[KafkaCommitTask]
    flush_wait_task: asyncio.Task[bool]
    task_completed_wait_task: asyncio.Task[bool]

    def cancel_outstanding(self) -> None:
        for task in (self.queue_get_task, self.flush_wait_task, self.task_completed_wait_task):
            if not task.done():
                task.cancel()


class KafkaBatchCommitter:
    def __init__(  # noqa: PLR0913
        self,
        commit_batch_timeout_sec: float = consts.DEFAULT_COMMIT_BATCH_TIMEOUT_SEC,
        commit_batch_size: int = consts.DEFAULT_COMMIT_BATCH_SIZE,
        shutdown_timeout_sec: float = consts.DEFAULT_SHUTDOWN_TIMEOUT_SEC,
        max_uncommitted_tasks: int | None = consts.DEFAULT_MAX_UNCOMMITTED_TASKS,
        commit_timeout_sec: float | None = consts.DEFAULT_COMMIT_TIMEOUT_SEC,
        *,
        metrics_recorder: MetricsRecorder = _noop_recorder,
    ) -> None:
        self._metrics = metrics_recorder
        self._uncommitted_by_group: Counter[str] = Counter()
        self._messages_queue: asyncio.Queue[KafkaCommitTask] = asyncio.Queue()
        self._commit_task: asyncio.Task[typing.Any] | None = None
        self._flush_batch_event = asyncio.Event()
        # Set from each user task's done-callback (registered in handle_task). Wakes the
        # streaming loop without us having to add per-task callbacks via asyncio.wait every
        # iteration. Fan-in cost is O(1) regardless of partition count or pending depth.
        self._task_completed_event = asyncio.Event()
        self._stop_requested: bool = False
        # commit_all callers still awaiting the flush; when the last one gives up, the flush is released.
        self._flush_waiters: int = 0
        self._flush_released: bool = False

        self._shutdown_timeout = shutdown_timeout_sec
        self._non_retriable_error_reported: bool = False
        self._commit_timeout = commit_timeout_sec
        # Never cancelled while running: aiokafka would release its commit lock and let a retry overtake it.
        self._outstanding_commits: dict[typing.Any, asyncio.Future[typing.Any]] = {}
        # Owns per-partition pending commit tasks, count, and cancellation watermarks.
        self._pending: typing.Final = _pending_state.PendingCommits()
        self._scheduler: typing.Final = _commit_scheduler.CommitScheduler(
            commit_batch_size=commit_batch_size,
            commit_batch_timeout_sec=commit_batch_timeout_sec,
        )

        # Backpressure: count of tasks admitted via send_task but not yet finally
        # committed/dropped (in _messages_queue + pending). When it reaches the
        # ceiling, send_task blocks so the consume path stalls and the consumer stops
        # fetching until commits catch up. None disables the bound.
        self._max_uncommitted_tasks = max_uncommitted_tasks
        self._uncommitted_count: int = 0
        # Set whenever the count drops (a commit round) or the loop exits; wakes a
        # send_task blocked at the ceiling so it re-checks.
        self._uncommitted_drained = asyncio.Event()
        self._uncommitted_drained.set()

    def _on_user_task_done(self, _task: asyncio.Future[typing.Any]) -> None:
        """Done-callback target for user tasks; wakes the streaming loop."""
        self._task_completed_event.set()

    def _track_user_task(self, ct: KafkaCommitTask) -> None:
        # If the task is already done by the time we absorb it, add_done_callback still
        # schedules _on_user_task_done via loop.call_soon — it fires on the next tick and
        # wakes the streaming loop, so a task that completed between create_task and
        # absorb still triggers the wakeup.
        ct.asyncio_task.add_done_callback(self._on_user_task_done)

    def _check_is_commit_task_running(self) -> None:
        if not self._commit_task or self._commit_task.done():
            msg: typing.Final = "Committer main task is not running"
            raise CommitterIsDeadError(msg)

    async def _finished_in_time(self, commit: asyncio.Future[typing.Any]) -> bool:
        await asyncio.wait({commit}, timeout=self._commit_timeout)
        return commit.done()

    def _commit_timeout_error(self) -> KafkaTimeoutError:
        return KafkaTimeoutError(f"Kafka commit did not complete within {self._commit_timeout}s")

    async def _await_outstanding_commit(self, consumer: typing.Any) -> None:  # noqa: ANN401
        outstanding: typing.Final = self._outstanding_commits.get(consumer)
        if outstanding is not None:
            if not await self._finished_in_time(outstanding):
                raise self._commit_timeout_error()
            del self._outstanding_commits[consumer]
            # Its outcome is moot (the new offsets are the same or later); retrieve it so asyncio does not log it.
            if not outstanding.cancelled():
                outstanding.exception()

    async def wait_for_inflight_commit(self, consumer: object, unassigned: asyncio.Future[None]) -> None:
        commit = self._outstanding_commits.get(consumer)
        if commit is not None:
            await asyncio.wait({commit, unassigned}, return_when=asyncio.FIRST_COMPLETED)

    async def _commit_group_offsets(
        self, rc: _pending_state.ReadyCommit, consumer: AIOKafkaConsumer, coordinator: GroupCoordinator
    ) -> bool:
        subscription = consumer._subscription.subscription  # noqa: SLF001
        assignment = subscription.assignment if subscription is not None else None
        if assignment is None:
            return False
        membership = (coordinator.generation, coordinator.member_id)
        await coordinator.ensure_coordinator_known()
        async with coordinator._commit_lock:  # noqa: SLF001
            if not assignment.active or membership != (coordinator.generation, coordinator.member_id):
                return False
            offsets = rc.valid_offsets()
            assigned_offsets = {
                tp: OffsetAndMetadata(offset, "") for tp, offset in offsets.items() if tp in assignment.tps
            }
            if assigned_offsets:
                # AIOKafkaConsumer.commit retries internally with the coordinator's current generation.
                await coordinator._do_commit_offsets(assignment, assigned_offsets)  # noqa: SLF001
            return len(assigned_offsets) == len(offsets)

    async def _commit_valid_offsets(self, rc: _pending_state.ReadyCommit) -> bool:
        consumer = rc.consumer
        if isinstance(consumer, AIOKafkaConsumer):
            coordinator = consumer._coordinator  # noqa: SLF001
            if isinstance(coordinator, GroupCoordinator):
                return await self._commit_group_offsets(rc, consumer, coordinator)

        offsets = rc.valid_offsets()
        if not offsets:
            return True
        assigned = rc.consumer.assignment()
        assigned_offsets = {tp: offset for tp, offset in offsets.items() if tp in assigned}
        revoked = [tp for tp in offsets if tp not in assigned]
        if revoked:
            logger.warning(
                "Skipping commit for partitions no longer assigned to this consumer, "
                "their messages will be redelivered to the new owner: %s",
                revoked,
            )
        if not assigned_offsets:
            return False
        await rc.consumer.commit(assigned_offsets)
        return not revoked

    async def _call_committer(self, rc: _pending_state.ReadyCommit) -> bool | KafkaError:
        if not rc.valid_offsets():
            return True
        try:
            await self._await_outstanding_commit(rc.consumer)
            commit = asyncio.create_task(self._commit_valid_offsets(rc))
            self._outstanding_commits[rc.consumer] = commit
            if not await self._finished_in_time(commit):
                raise self._commit_timeout_error()
            del self._outstanding_commits[rc.consumer]
            return commit.result()
        except (
            CommitFailedError,
            IllegalGenerationError,
            IllegalStateError,
            RebalanceInProgressError,
            UnknownMemberIdError,
        ) as exc:
            # Partition no longer assigned (rebalance/revocation) — discard batch, not retryable
            _safe_emit(
                self._metrics,
                "commit_error",
                {"consumer_group": _consumer_group(rc.consumer), "exception_type": type(exc).__name__},
            )
            logger.warning("Cannot commit due to partition loss or rebalancing, ignoring batch: %r", exc)
            return False
        except KafkaError as exc:
            _safe_emit(
                self._metrics,
                "commit_error",
                {"consumer_group": _consumer_group(rc.consumer), "exception_type": type(exc).__name__},
            )
            return exc

    async def _commit_ready(self, ready_commits: list[_pending_state.ReadyCommit]) -> bool:
        # One commit per consumer, concurrently — each AIOKafkaConsumer commits its
        # own partitions. A commit that hit a transient error stays pending, so its
        # tasks are neither task_done() nor uncounted. Returns whether any did.
        started = asyncio.get_running_loop().time()
        results: typing.Final = await asyncio.gather(*(self._call_committer(rc) for rc in ready_commits))
        transient_errors: typing.Final[list[KafkaError]] = []
        finished_count = 0
        _safe_emit(self._metrics, "commit_round", {"duration_seconds": asyncio.get_running_loop().time() - started})
        for rc, result in zip(ready_commits, results, strict=True):
            status = "retry" if isinstance(result, KafkaError) else ("resolved" if result else "discarded")
            group = _consumer_group(rc.consumer)
            _safe_emit(self._metrics, "commit", {"consumer_group": group, "status": status})
            if isinstance(result, KafkaError):
                transient_errors.append(result)
                self._pending.hold(rc)
                continue
            finished_count += len(rc.tasks)
            self._record_uncommitted(group, -len(rc.tasks))
            for _ in rc.tasks:
                self._messages_queue.task_done()
        self._uncommitted_count -= finished_count
        self._uncommitted_drained.set()
        self._log_transient_errors(transient_errors)
        return bool(transient_errors)

    def _log_transient_errors(self, errors: list[KafkaError]) -> None:
        if not errors:
            if self._scheduler.retrying:
                logger.info("Commit to kafka succeeded after transient errors")
            self._non_retriable_error_reported = False
            return
        for index, exc in enumerate(errors):
            if not (exc.retriable or isinstance(exc, KafkaTimeoutError)) and not self._non_retriable_error_reported:
                self._non_retriable_error_reported = True
                logger.error(
                    "Kafka rejected the commit with a non-retriable error, retrying the batch until it is "
                    "resolved (for example, the consumer group or topic ACLs)",
                    exc_info=exc,
                )
            elif index == 0 and not self._scheduler.retrying:
                logger.error("Error during commit to kafka, retrying the batch", exc_info=exc)
            else:
                logger.warning("Commit to kafka still failing, retrying the batch: %r", exc)

    async def _run_commit_process(self) -> None:
        tasks: typing.Final = _LoopTasks(
            queue_get_task=asyncio.create_task(self._messages_queue.get()),
            flush_wait_task=asyncio.create_task(self._flush_batch_event.wait()),
            task_completed_wait_task=asyncio.create_task(self._task_completed_event.wait()),
        )
        try:
            while not self._scheduler.is_finished(pending_empty=not self._pending):
                await self._streaming_iteration(tasks)
        finally:
            tasks.cancel_outstanding()
            for group, count in self._uncommitted_by_group.items():
                _safe_emit(self._metrics, "uncommitted", {"consumer_group": group, "delta": -count})
            self._uncommitted_by_group.clear()
            for commit in self._outstanding_commits.values():
                commit.cancel()
            self._uncommitted_drained.set()

    async def _streaming_iteration(self, tasks: "_LoopTasks") -> None:
        loop: typing.Final = asyncio.get_running_loop()

        wait_targets: list[asyncio.Future[typing.Any]] = [
            tasks.flush_wait_task,
            tasks.task_completed_wait_task,
        ]
        if self._scheduler.accepts_new_work():
            wait_targets.append(tasks.queue_get_task)

        remaining: typing.Final = self._scheduler.wait_timeout(loop.time())
        await asyncio.wait(wait_targets, return_when=asyncio.FIRST_COMPLETED, timeout=remaining)

        # Capture once after the wait — used for both the deadline arm and timeout_fired.
        now: typing.Final = loop.time()

        absorbed: typing.Final = self._scheduler.accepts_new_work() and tasks.queue_get_task.done()
        if absorbed:
            new_ct = tasks.queue_get_task.result()
            self._track_user_task(new_ct)
            self._pending.absorb(new_ct)
            tasks.queue_get_task = asyncio.create_task(self._messages_queue.get())

        # Re-arm the completion event before deciding, so a task finishing during this
        # iteration is captured next time instead of being lost between clear and re-wait.
        if tasks.task_completed_wait_task.done():
            self._task_completed_event.clear()
            tasks.task_completed_wait_task = asyncio.create_task(self._task_completed_event.wait())

        flush_fired: typing.Final = tasks.flush_wait_task.done()

        if self._flush_released:
            self._flush_released = False
            self._scheduler.release_flush()

        decision: typing.Final = self._scheduler.evaluate(
            now=now,
            absorbed=absorbed,
            flush_fired=flush_fired,
            stop_requested=self._stop_requested,
            pending_len=len(self._pending),
        )

        if flush_fired:
            self._handle_flush_fired(tasks, drain_queue=decision.drain_queue_now)

        committed = False
        transient_error = False
        if decision.should_commit:
            ready = self._pending.take_ready()
            if ready:
                transient_error = await self._commit_ready(ready)
                committed = True

        self._scheduler.note_committed(
            now=loop.time(),
            committed=committed,
            timeout_fired=decision.timeout_fired,
            pending_empty=not self._pending,
            transient_error=transient_error,
        )

    def _handle_flush_fired(self, tasks: "_LoopTasks", *, drain_queue: bool) -> None:
        if drain_queue:
            # Drain anything still buffered in messages_queue into pending so close()
            # can commit it. Without this, items put before close() but not yet
            # absorbed by queue_get would be silently dropped (offsets stay
            # uncommitted; redelivered on restart, but close() callers expect
            # everything enqueued to be processed).
            while True:
                try:
                    ct = self._messages_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                self._track_user_task(ct)
                self._pending.absorb(ct)
            # Drop the outstanding queue_get; we will not read more items while shutting
            # down. cancel() is a harmless no-op if it already completed.
            tasks.queue_get_task.cancel()
        self._flush_batch_event.clear()
        tasks.flush_wait_task = asyncio.create_task(self._flush_batch_event.wait())

    async def commit_all(self, flush_timeout_sec: float = consts.DEFAULT_REBALANCE_FLUSH_TIMEOUT_SEC) -> None:
        """Flush and commit pending tasks without stopping the committer loop.

        Bounded by ``flush_timeout_sec``: on timeout, already-completed offsets are
        committed and any still-in-flight tasks stay uncommitted (redelivered after
        reassignment — at-least-once). Safe to call during rebalance
        (on_partitions_revoked); the committer keeps running after this returns.
        """
        started = asyncio.get_running_loop().time()
        self._flush_waiters += 1
        self._flush_released = False
        self._flush_batch_event.set()
        drained = False
        try:
            await asyncio.wait_for(self._messages_queue.join(), timeout=flush_timeout_sec)
            drained = True
        except TimeoutError:
            logger.warning(
                "Kafka middleware. commit_all flush timed out after %.1fs; "
                "in-flight offsets will be redelivered on restart/reassignment",
                flush_timeout_sec,
            )
        finally:
            _safe_emit(
                self._metrics,
                "rebalance_flush",
                {
                    "status": "drained" if drained else "incomplete",
                    "duration_seconds": asyncio.get_running_loop().time() - started,
                },
            )
            self._flush_waiters -= 1
            if not drained and self._flush_waiters == 0:
                self._flush_released = True

    def clear_cancellation_watermarks(self, partitions: typing.Iterable[TopicPartition] | None = None) -> None:
        """Forget cancellation watermarks for ``partitions`` (or all if ``None``).

        Called on partition revocation by the rebalance listener — the partition's
        next assignment starts fresh, with no inherited "do not advance" floor.
        """
        self._pending.clear_watermarks(partitions)

    def _record_uncommitted(self, group: str, delta: int) -> None:
        self._uncommitted_by_group[group] += delta
        if self._uncommitted_by_group[group] == 0:
            del self._uncommitted_by_group[group]
        _safe_emit(self._metrics, "uncommitted", {"consumer_group": group, "delta": delta})

    async def send_task(self, new_task: KafkaCommitTask) -> None:
        self._check_is_commit_task_running()
        while self._max_uncommitted_tasks is not None and self._uncommitted_count >= self._max_uncommitted_tasks:
            self._uncommitted_drained.clear()
            # Re-check liveness before parking: if the loop died we must raise, not hang.
            self._check_is_commit_task_running()
            # Signal the committer loop to flush now so it can drain the count and unblock us.
            self._flush_batch_event.set()
            await self._uncommitted_drained.wait()
        self._uncommitted_count += 1
        self._record_uncommitted(_consumer_group(new_task.consumer), 1)
        await self._messages_queue.put(new_task)

    def _on_committer_done(self, task: asyncio.Task[typing.Any]) -> None:
        """Report the exception that ended the streaming loop, at the moment it ends it.

        Without this the only ERROR a dead committer produces is the `send_task` guard's
        `CommitterIsDeadError`, raised whenever the next message arrives. That names the symptom
        and not the cause, so an error reporter that promotes ERROR to an event and keeps lower
        levels as breadcrumbs captures a committer death with nothing attached explaining it.
        """
        if task.cancelled():
            return
        exc: typing.Final = task.exception()
        if exc is not None:
            logger.error("Committer main task died; offsets will no longer be committed", exc_info=exc)

    def spawn(self) -> None:
        if not self._commit_task:
            self._commit_task = asyncio.create_task(self._run_commit_process())
            self._commit_task.add_done_callback(self._on_committer_done)
        else:
            logger.error("Committer main task already running")

    async def close(self) -> None:
        """Flush all pending tasks and shut down the committer."""
        if not self._commit_task:
            logger.error("Committer main task is not running, cannot close committer properly")
            return

        if self._commit_task.done():
            # Nothing to wait on. _on_committer_done already reported any exception.
            return

        self._stop_requested = True
        self._flush_batch_event.set()
        try:
            await asyncio.wait_for(self._commit_task, timeout=self._shutdown_timeout)
        except TimeoutError:
            logger.exception("Committer main task shutdown timed out, forcing cancellation")
            self._commit_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._commit_task
        except Exception:
            logger.exception("Committer task failed during shutdown")
            raise

    @property
    def is_healthy(self) -> bool:
        return self._commit_task is not None and not self._commit_task.done()

    @property
    def commit_stall_sec(self) -> float:
        """Seconds since the first failed commit round in the current streak; 0.0 when commits succeed."""
        started: typing.Final = self._scheduler.stall_started_at
        if started is None or self._commit_task is None:
            return 0.0
        return self._commit_task.get_loop().time() - started
