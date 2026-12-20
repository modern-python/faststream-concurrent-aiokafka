<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)"  srcset="https://raw.githubusercontent.com/modern-python/.github/main/brand/projects/faststream-concurrent-aiokafka/lockup-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/modern-python/.github/main/brand/projects/faststream-concurrent-aiokafka/lockup-light.svg">
    <img alt="faststream-concurrent-aiokafka" src="https://raw.githubusercontent.com/modern-python/.github/main/brand/projects/faststream-concurrent-aiokafka/lockup.png" width="420">
  </picture>
</p>

[![PyPI version](https://img.shields.io/pypi/v/faststream-concurrent-aiokafka.svg)](https://pypi.org/project/faststream-concurrent-aiokafka/)
[![Supported Python versions](https://img.shields.io/pypi/pyversions/faststream-concurrent-aiokafka.svg)](https://pypi.org/project/faststream-concurrent-aiokafka/)
[![Downloads](https://static.pepy.tech/badge/faststream-concurrent-aiokafka/month)](https://pepy.tech/projects/faststream-concurrent-aiokafka)
[![Coverage](https://img.shields.io/badge/coverage-100%25-brightgreen.svg)](https://github.com/modern-python/faststream-concurrent-aiokafka/actions/workflows/ci.yml)
[![CI](https://github.com/modern-python/faststream-concurrent-aiokafka/actions/workflows/ci.yml/badge.svg)](https://github.com/modern-python/faststream-concurrent-aiokafka/actions/workflows/ci.yml)
[![License](https://img.shields.io/github/license/modern-python/faststream-concurrent-aiokafka.svg)](https://github.com/modern-python/faststream-concurrent-aiokafka/blob/main/LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/modern-python/faststream-concurrent-aiokafka)](https://github.com/modern-python/faststream-concurrent-aiokafka/stargazers)
[![Context7](https://img.shields.io/badge/Context7-docs-blue)](https://context7.com/modern-python/faststream-concurrent-aiokafka)
[![uv](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json)](https://github.com/astral-sh/uv)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![ty](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ty/main/assets/badge/v0.json)](https://github.com/astral-sh/ty)

Concurrent message processing middleware for [FastStream](https://faststream.ag2.ai/) with aiokafka.

By default FastStream processes Kafka messages sequentially, one message at a time per subscriber. This library turns each incoming message into an asyncio task so multiple messages are handled concurrently, while keeping offset commits correct and shutdown graceful.

## Features

- Concurrent message processing via asyncio tasks
- Configurable concurrency limit (semaphore-based)
- Batch offset committing per partition after each task completes
- Rebalance-safe: pending offsets are flushed on partition revocation via `ConsumerRebalanceListener`
- Fast shutdown: cancels in-flight tasks; uncommitted offsets are redelivered on restart (at-least-once)
- Does not register SIGTERM/SIGINT handlers; stop it from your lifespan.
- Handler exceptions are logged but do not crash the consumer
- Health check helpers: one for liveness, one that reports when offset commits have stalled

<p align="center">
  <img src="docs/assets/faststream-concurrent-aiokafka-sticker.png" alt="faststream-concurrent-aiokafka sticker" width="240">
</p>

## Installation

```bash
pip install faststream-concurrent-aiokafka
```

## Quick start

`ack_policy=AckPolicy.MANUAL` is required for concurrent processing.
Without it, FastStream would commit offsets before processing tasks complete, causing silent message loss on crash.
Subscribers on any other ack policy (`ACK_FIRST`, `ACK`, `REJECT_ON_ERROR`, `NACK_ON_ERROR`) pass through without concurrent processing
and behave exactly as they would if this middleware were not registered, so a single broker-level registration is safe across a mix of subscribers.

> With `AsgiFastStream`, the lifespan receives an app-level `ContextRepo` separate from `broker.context`. Pass `broker.context` explicitly instead of the injected argument.

```python
from contextlib import asynccontextmanager
from faststream import ContextRepo
from faststream.asgi import AsgiFastStream
from faststream.kafka import KafkaBroker
from faststream.middlewares import AckPolicy
from faststream_concurrent_aiokafka import (
    KafkaConcurrentProcessingMiddleware,
    initialize_concurrent_processing,
    stop_concurrent_processing,
)

broker = KafkaBroker(...)
# Register KCM on the broker before any other middleware (see DI note below)
broker.add_middleware(KafkaConcurrentProcessingMiddleware)


@asynccontextmanager
async def lifespan(_context: ContextRepo):
    await initialize_concurrent_processing(
        context=broker.context,
        concurrency_limit=20,  # max concurrent tasks (minimum: 1)
        commit_batch_size=100,  # commit after this many pending tasks
        commit_batch_timeout_sec=5.0,  # or after this many seconds
    )
    try:
        yield
    finally:
        await stop_concurrent_processing(broker.context)


app = AsgiFastStream(broker, lifespan=lifespan)


@broker.subscriber("my-topic", group_id="my-group", ack_policy=AckPolicy.MANUAL)
async def handle(msg: str) -> None: ...


# Any non-MANUAL policy (ACK_FIRST is FastStream's default) is passed through
# unchanged, not processed concurrently
@broker.subscriber("other-topic", group_id="other-group", ack_policy=AckPolicy.ACK_FIRST)
async def handle_other(msg: str) -> None: ...
```

## Core concepts

`KafkaConcurrentHandler` and `KafkaBatchCommitter` are internal: they are not exported from the package and are described here only to explain the behavior.

### KafkaConcurrentProcessingMiddleware

A FastStream `BaseMiddleware` subclass. Add it to your broker to enable concurrent processing. It wraps each incoming message in an asyncio task submitted to `KafkaConcurrentHandler`.

### KafkaConcurrentHandler

The processing engine. It manages:
- An `asyncio.Semaphore` to enforce `concurrency_limit`
- In-flight task tracking via a `set[asyncio.Task]`; each task's done-callback releases the semaphore, removes the task from the set, and logs any non-cancellation exception at ERROR with a traceback
- FastStream control signals raised by a middleware registered *after* this one are absorbed before they can end the task, so they neither pin the message body via a traceback nor reach error reporters that wrap asyncio tasks. See [Limitations](#faststream-control-signals-from-a-middleware-registered-after-this-one) for which are honoured and which only log
- A `KafkaBatchCommitter` for offset commits
- A `ConsumerRebalanceListener` on every concurrent subscriber that flushes pending commits when partitions are revoked. `initialize_concurrent_processing` attaches it automatically, including to subscribers declared on routers; see [Rebalance handling](#rebalance-handling)

This library does not install signal handlers. Shutdown is driven by your lifespan or process manager calling `stop_concurrent_processing`.

### KafkaBatchCommitter

Runs as a background asyncio task. A streaming loop absorbs `KafkaCommitTask` objects into pending state per consumer and partition and commits each one's contiguous-done prefix when total pending crosses `commit_batch_size`, when `commit_batch_timeout_sec` fires, or when `commit_all`/`close` sets the flush event. Cancelled tasks are a hard boundary: the offset advance stops at the cancelled task so it gets redelivered on restart (at-least-once). If the committer's task dies, `CommitterIsDeadError` is raised to callers.

## API reference

### `initialize_concurrent_processing(context, ...)`

Create and start the concurrent processing handler; store it in FastStream's context; attach a rebalance listener to every concurrent subscriber. Call it before the broker starts.

| Parameter | Default | Description |
|---|---|---|
| `context` | required | FastStream `ContextRepo` instance |
| `concurrency_limit` | `10` | Max concurrent asyncio tasks (minimum: 1) |
| `commit_batch_size` | `10` | Number of pending tasks that triggers a commit; a commit can include more |
| `commit_batch_timeout_sec` | `10.0` | Max seconds before flushing a batch |
| `shutdown_timeout_sec` | `20.0` | Max seconds the batch committer waits for its background task to drain before forcing cancellation |
| `max_uncommitted_tasks` | `10000` | Max tasks accepted but not yet committed before the consume path blocks (backpressure). `None` disables the bound. |
| `rebalance_flush_timeout_sec` | `10.0` | Max seconds the attached rebalance listener waits for in-flight tasks when partitions are revoked |
| `commit_timeout_sec` | `5.0` | Max seconds to wait for one `consumer.commit()` before treating it as a failed attempt and retrying with backoff. `None` waits indefinitely. See [Commit failures and broker outages](#commit-failures-and-broker-outages) |

Returns the `KafkaConcurrentHandler` instance.

Each uncommitted entry holds only commit metadata (a task reference, its `TopicPartition`, offset, and consumer reference), not the message payload, so the default `max_uncommitted_tasks` of `10000` is on the order of a few MB. Lower it to tighten the memory bound during a commit or broker outage, at the cost of stalling consumption sooner. Keep it `>= commit_batch_size` so size-based batching can still trigger (below that, commits fall back to the timeout/flush path); set it to `None` to disable the bound and allow unbounded buffering.

### `stop_concurrent_processing(context)`

Cancel all in-flight tasks, flush completed offsets via the committer, then stop the handler. Uncommitted offsets (from cancelled tasks or anything queued past a cancelled offset) are redelivered on restart (at-least-once).

### `is_kafka_handler_healthy(context)`

Returns `True` if the `KafkaConcurrentHandler` stored in `context` is running and its committer task is alive, `False` otherwise (not initialized, stopped, or committer task dead). Use it for a liveness probe: `False` means the process can no longer commit offsets and a restart is the fix. It stays `True` during a Kafka outage, because restarting the consumer does not bring the brokers back.

### `is_kafka_commit_stalled(context, threshold_sec=30.0)`

Returns `True` if the running handler's offset commits have been failing for longer than `threshold_sec`, `False` otherwise, including when no handler is running. The clock starts when a commit attempt first fails, which for a call that hangs is `commit_timeout_sec` after it began, and resets on the next successful commit. Use it for alerting or a readiness probe. Keep it out of liveness probes: a stall usually means the brokers or the group coordinator are unreachable, and a restart would only add a rebalance once they return. `KafkaConcurrentHandler.commit_stall_sec` exposes the raw number of seconds (`0.0` while commits succeed).

### `KafkaConcurrentProcessingMiddleware`

FastStream middleware class. Register it via `broker.add_middleware(...)`. See [Quick start](#quick-start) for usage examples.

> This middleware must be the outermost one. `consume_scope` fires the handler as a background task and returns `None` immediately, so any middleware that wraps it on the outside sees that premature return and misfires: wrong timing, early cleanup, or missed exceptions. The `consume_scope` of a middleware registered after it runs inside the background task. FastStream still controls the timing of `after_processed`.

#### DI framework compatibility (`modern-di-faststream` and similar)

DI frameworks like `modern-di-faststream` register a broker-level middleware that creates a REQUEST-scoped dependency container around each message. If that middleware is outer to `KafkaConcurrentProcessingMiddleware`, its scope closes as soon as `consume_scope` returns (before the background task runs), so any dependencies resolved inside the task (database sessions, repositories, …) are created from an already-closed container. Their finalizers never run, leaving connections unreturned to the pool.

To avoid this, call `broker.add_middleware(KafkaConcurrentProcessingMiddleware)` before `setup_di(...)` (or any equivalent DI bootstrap call). FastStream stacks broker middlewares so the first registered is outermost. Adding KCM first makes it wrap the DI middleware, so the DI middleware runs inside KCM's background task and can manage the scope lifetime correctly.

```python
broker = KafkaBroker(...)
broker.add_middleware(KafkaConcurrentProcessingMiddleware)  # registered first → outermost
modern_di_faststream.setup_di(app, container=container)  # registered after → inner to KCM
```

## How it works

### OpenTelemetry

If your application already registers FastStream's `KafkaTelemetryMiddleware` after
`KafkaConcurrentProcessingMiddleware`, `initialize_concurrent_processing` automatically
keeps its consumer process spans open through background processing. Initialize in the
FastStream application lifespan before the broker starts, as shown in the quick start.
Applications without telemetry can use the base package.

Register FastStream's `KafkaPrometheusMiddleware` after
`KafkaConcurrentProcessingMiddleware` as well, so its processing duration
and in-process metrics cover the background user task.

### Concurrent processing metrics

Install `faststream-concurrent-aiokafka[prometheus]` or
`faststream-concurrent-aiokafka[opentelemetry]` to record concurrency and offset
commit metrics alongside FastStream's Kafka telemetry. Pass a recorder when
initializing concurrent processing in the application lifespan.

```python
from prometheus_client import REGISTRY
from faststream_concurrent_aiokafka.metrics.prometheus import PrometheusRecorder

recorder = PrometheusRecorder(registry=REGISTRY, app_name="worker")
await initialize_concurrent_processing(context, metrics_recorder=recorder)
```

For OpenTelemetry, use
`faststream_concurrent_aiokafka.metrics.opentelemetry.OpenTelemetryRecorder()`
with the application's meter provider.

| Metric suffix (Prometheus prefix `faststream_kafka_concurrent_`) | Meaning |
| --- | --- |
| `in_flight` | User tasks currently tracked by the handler |
| `uncommitted` | Admitted tasks awaiting a commit or discard |
| `commits_total` | Consumer batch outcomes, labelled `resolved`, `retry` or `discarded` by status |
| `commit_errors_total` | Commit exceptions, labelled by exception type |
| `commit_round_seconds` | Duration of a round of concurrent consumer commits |
| `rebalance_flush_seconds` | Flush duration, labelled `drained` or `incomplete` by status |
| `partition_replays_total` | Successful recovery seeks, labelled by topic and partition |
| `partition_recovery_errors_total` | Failed recovery attempts, labelled by topic, partition and exception type |

The corresponding OpenTelemetry instruments use the `messaging.kafka.concurrent`
prefix. A consumer batch can resolve without sending an offset commit if its
offsets have been fenced. An incomplete flush may time out or be cancelled.
Task, commit outcome, commit error and partition recovery metrics are labelled
by consumer group (`consumer_group` in Prometheus and
`messaging.consumer.group.name` in OpenTelemetry). An unknown group uses an
empty label. Commit round and rebalance flush durations cover the shared
committer across groups. Backlog and in-flight metrics measure local work.
For Kafka consumer group lag, use broker-side monitoring.

Custom recorders implement `faststream_concurrent_aiokafka.metrics.MetricsRecorder`,
a synchronous callable receiving an event name and a mapping of tags. Recorders
must be non-blocking. Exceptions raised by a recorder are logged at DEBUG and
do not interrupt message processing.

### Message dispatch

On each incoming message, `consume_scope` calls `handle_task()`, which acquires a semaphore slot then fires the handler coroutine as a background `asyncio.Task`.

### Concurrency control

The semaphore blocks new tasks when `concurrency_limit` is reached. The slot is released via a done-callback when the task finishes or fails.

### Offset committing

Each dispatched task is paired with its Kafka offset and consumer reference and enqueued in `KafkaBatchCommitter`. Once the task completes, the committer groups offsets by partition and calls `consumer.commit(partitions_to_offsets)` with `offset + 1` (Kafka's "next offset to fetch" convention).

### Commit failures and broker outages

aiokafka's `consumer.commit()` retries connection and coordinator errors internally and does not return until a coordinator answers, so during an outage it blocks instead of failing. The committer bounds each call with `commit_timeout_sec`. A call that runs past it counts as a failed attempt, and so does a `KafkaError` the call raises: the offsets stay pending and are retried with exponential backoff (0.1 s, doubling, capped at 2 s) until a commit succeeds. Shutdown and rebalance flushes keep retrying within their own timeouts.

The committer does not cancel a timed-out commit, because cancelling releases aiokafka's commit lock while the request is still in flight; the retry could then land first, and the late request would move the committed offset back. The committer waits for that commit to finish before sending the next one for the same consumer, so at most one commit per consumer is in flight and committed offsets only move forward. A commit still running at shutdown is cancelled once `shutdown_timeout_sec` runs out; its offsets are redelivered on restart.

A `KafkaError` that aiokafka marks non-retriable reaches the committer only when Kafka refuses the commit itself, in practice `GroupAuthorizationFailedError` or `TopicAuthorizationFailedError`. It is retried the same way: the offsets stay pending, `is_kafka_commit_stalled` reports the stall, and `is_kafka_handler_healthy` stays `True`, because a restart does not fix ACLs. The first such error in a run of failed commits is logged at ERROR, with a message saying it needs fixing, and commits resume on their own once the ACLs allow them.

### Rebalance handling

`initialize_concurrent_processing` attaches a `ConsumerRebalanceListener` to every subscriber it processes concurrently: `AckPolicy.MANUAL`, not `batch=True`, subscribed by topic or pattern, on any Kafka broker of the FastStream application in the context, including subscribers from included routers. It must run before the broker starts (in the lifespan, as above), because FastStream hands the listener to aiokafka when the consumer subscribes; if the broker has already started, or the context holds no FastStream application, it logs an ERROR and attaches nothing. A `listener=` you pass yourself is kept and called after the flush. For setups where it cannot attach, pass `listener=ConsumerRebalanceListener.from_context(broker.context)` to the subscriber. When Kafka revokes a partition, the listener calls `committer.commit_all()` to flush pending offsets before the partition is reassigned. The flush waits for in-flight tasks up to `rebalance_flush_timeout_sec` (default 10 s) so a slow handler cannot stall the rebalance past `max.poll.interval.ms`; on timeout, the remaining in-flight messages are redelivered after reassignment (at-least-once).

### Shutdown

`stop_concurrent_processing` cancels every in-flight asyncio task, then awaits `committer.close()`. The committer treats cancelled tasks as a hard offset boundary: the cancelled offset and the ones after it stay uncommitted and get redelivered on restart. Total wall-clock is sub-second in normal conditions and bounded by `shutdown_timeout_sec` only as a safety net for stuck network commits. If your handlers do non-idempotent work that is expensive to repeat, wrap them in `try/finally` so cleanup runs on `CancelledError`.

## Limitations

### FastStream control signals from a middleware registered *after* this one

A middleware you register after `KafkaConcurrentProcessingMiddleware` runs
*inside* the coroutine this library dispatches as a background task, so a
FastStream control signal it raises never reaches FastStream. Every such signal
is absorbed. The signal determines what the library does with the offset.

| raised by an inner middleware | effect | logged |
|---|---|---|
| `AckMessage` | offset commits; this *is* the ack | DEBUG |
| `RejectMessage` | offset commits (for Kafka, `reject()` is `ack()`) | DEBUG |
| `SkipMessage` | offset commits, processing moves on | DEBUG |
| `NackMessage` | fences offset advancement and requests partition replay | ERROR |
| `StopConsume` | **not honoured**: the subscriber keeps consuming | ERROR |
| `StopApplication` | **not honoured**: the application keeps running | ERROR |

A nack pauses the affected partition while the library cancels and waits for its
in-flight work. Records already fetched for that assignment are checked again
before dispatch. Recovery resumes from the committed offset or the first
observed offset when no commit exists. If ownership changes during recovery,
the next assignment replays from Kafka's committed offset. Work processed
after the last successful commit can run again.

`StopConsume` and `StopApplication` log an ERROR and execution continues.

Rationale and the rejected alternatives:
[ADR-0002](https://github.com/modern-python/faststream-concurrent-aiokafka/blob/main/docs/adr/0002-control-signals-not-honoured.md).

### Calling `msg.ack()` / `msg.nack()` / `msg.reject()` directly

On the concurrent path these calls raise `RuntimeError`. Offset control belongs
to `KafkaBatchCommitter`, and reaching around it silently loses data.

`KafkaAckableMessage.ack()` issues a bare `consumer.commit()` with no offsets,
committing the consumer's *current fetch position*, which is past every in-flight
task on every assigned partition, so those messages are never processed and never
redelivered. `reject()` is an ack for Kafka and carries the same hazard under an
opposite-sounding name. `nack()` issues `consumer.seek(...)`, rewinding the
partition underneath tasks already processing it.

Raise `NackMessage` inside the dispatched task to request partition replay.

Subscribers that pass through (a `FakeConsumer` under `TestKafkaBroker`, or any
non-`MANUAL` ack policy) are unaffected, because this library is not managing
their offsets. The guards are installed only on the concurrent dispatch path, so
a passed-through subscriber never sees them.

Reaching through the message to the raw consumer, as in `msg.consumer.commit()`
or `msg.consumer.seek(...)`, is still unguarded. The consumer is one shared
object across every message and partition, so it cannot be guarded per message.
Do not do it.

### Other

- Batch subscribers (`batch=True`) are unsupported. A `batch=True` subscriber
  declaring `AckPolicy.MANUAL` is rejected with an explicit `RuntimeError`,
  because the concurrent path is one message → one task → one offset. A
  `batch=True` subscriber on any other ack policy passes through, since
  the middleware does not manage it at all.
- `ack_policy=AckPolicy.MANUAL` is required on subscribers you want processed
  concurrently. Every other policy passes through untouched, exactly as if the
  middleware were not registered, which makes a single broker-level
  `add_middleware` call safe across a mix of subscribers. `ACK_FIRST` leaves its
  offsets to aiokafka's `enable_auto_commit`; `ACK`, `REJECT_ON_ERROR` and
  `NACK_ON_ERROR` are acknowledged by FastStream's own
  `AcknowledgementMiddleware` as soon as this middleware returns. That ack is
  safe on the pass-through path: each FastStream subscriber builds its own
  `AIOKafkaConsumer`, so it touches only that subscriber's partitions and cannot
  commit past another subscriber's in-flight work, and with no background task
  "consumed" and "processed" are the same moment.

## Requirements

- Python >= 3.11
- `faststream[kafka]`

## Links

- [PyPI](https://pypi.org/project/faststream-concurrent-aiokafka)
- [License](https://github.com/modern-python/faststream-concurrent-aiokafka/blob/main/LICENSE)

If this project saves you time, consider giving it a star on GitHub.

## Part of `modern-python`

Browse the full list of templates and libraries in
[`modern-python`](https://github.com/modern-python); the org profile has the categorized index.
