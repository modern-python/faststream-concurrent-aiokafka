import asyncio
import typing
from unittest.mock import Mock

from aiokafka.errors import KafkaTimeoutError
from faststream.kafka import KafkaBroker
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import HistogramDataPoint, InMemoryMetricReader, NumberDataPoint
from prometheus_client import CollectorRegistry

from faststream_concurrent_aiokafka import initialize_concurrent_processing, stop_concurrent_processing
from faststream_concurrent_aiokafka.metrics import _safe_emit
from faststream_concurrent_aiokafka.metrics.opentelemetry import OpenTelemetryRecorder
from faststream_concurrent_aiokafka.metrics.prometheus import PrometheusRecorder
from tests.mocks import MockConsumerRecord, MockKafkaMessage


def test_recorders() -> None:
    registry = CollectorRegistry()
    prometheus = PrometheusRecorder(registry=registry, app_name="worker")
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    otel = OpenTelemetryRecorder(meter_provider=provider)
    try:
        for recorder in (prometheus, otel):
            group = {"consumer_group": "workers"}
            partition = {**group, "topic": "events", "partition": 0}
            recorder("in_flight", {**group, "delta": 1})
            recorder("in_flight", {**group, "delta": -1})
            recorder("uncommitted", {**group, "delta": 3})
            recorder("commit", {**group, "status": "retry"})
            recorder("commit_error", {**group, "exception_type": "KafkaTimeoutError"})
            recorder("commit_round", {"duration_seconds": 0.5})
            recorder("rebalance_flush", {"status": "drained", "duration_seconds": 1.0})
            recorder("partition_replayed", partition)
            recorder("partition_recovery_error", {**partition, "exception_type": "KafkaTimeoutError"})
            recorder("unknown", {})
        prefix = "faststream_kafka_concurrent"
        labels = {"app_name": "worker"}
        group_labels = {**labels, "consumer_group": "workers"}
        partition_labels = {**group_labels, "topic": "events", "partition": "0"}
        assert registry.get_sample_value(f"{prefix}_in_flight", group_labels) == 0
        assert registry.get_sample_value(f"{prefix}_uncommitted", group_labels) == 3
        assert registry.get_sample_value(f"{prefix}_commits_total", {**group_labels, "status": "retry"}) == 1
        assert (
            registry.get_sample_value(
                f"{prefix}_commit_errors_total", {**group_labels, "exception_type": "KafkaTimeoutError"}
            )
            == 1
        )
        assert registry.get_sample_value(f"{prefix}_commit_round_seconds_sum", labels) == 0.5
        assert registry.get_sample_value(f"{prefix}_rebalance_flush_seconds_sum", {**labels, "status": "drained"}) == 1
        assert registry.get_sample_value(f"{prefix}_partition_replays_total", partition_labels) == 1
        assert (
            registry.get_sample_value(
                f"{prefix}_partition_recovery_errors_total", {**partition_labels, "exception_type": "KafkaTimeoutError"}
            )
            == 1
        )
        data = reader.get_metrics_data()
        assert data is not None
        exported = {
            metric.name: metric.data.data_points[0]
            for resource in data.resource_metrics
            for scope in resource.scope_metrics
            for metric in scope.metrics
        }
        assert len(exported) == 8
        assert typing.cast("NumberDataPoint", exported["messaging.kafka.concurrent.in_flight"]).value == 0
        assert typing.cast("NumberDataPoint", exported["messaging.kafka.concurrent.uncommitted"]).value == 3
        assert typing.cast("NumberDataPoint", exported["messaging.kafka.concurrent.commits"]).value == 1
        error = typing.cast("NumberDataPoint", exported["messaging.kafka.concurrent.commit_errors"])
        assert error.value == 1
        assert error.attributes == {
            "messaging.system": "kafka",
            "messaging.consumer.group.name": "workers",
            "error.type": "KafkaTimeoutError",
        }
        assert (
            typing.cast("HistogramDataPoint", exported["messaging.kafka.concurrent.commit_round.duration"]).sum == 0.5
        )
        assert (
            typing.cast("HistogramDataPoint", exported["messaging.kafka.concurrent.rebalance_flush.duration"]).sum == 1
        )
        assert typing.cast("NumberDataPoint", exported["messaging.kafka.concurrent.partition_replays"]).value == 1
        recovery = typing.cast("NumberDataPoint", exported["messaging.kafka.concurrent.partition_recovery_errors"])
        assert recovery.value == 1
        assert recovery.attributes == {
            **error.attributes,
            "messaging.destination.name": "events",
            "messaging.destination.partition.id": "0",
        }
    finally:
        provider.shutdown()


def test_broken_recorder_is_isolated() -> None:
    recorder = Mock(side_effect=RuntimeError)
    _safe_emit(recorder, "commit", {})
    recorder.assert_called_once_with("commit", {})


async def test_processing_metrics() -> None:
    registry = CollectorRegistry()
    recorder = PrometheusRecorder(registry=registry)
    context = KafkaBroker().context
    handler = await initialize_concurrent_processing(context, metrics_recorder=recorder)
    gate = asyncio.Event()
    message = MockKafkaMessage(group_id="first")
    other = MockKafkaMessage(group_id="second")
    message.consumer.commit.side_effect = [KafkaTimeoutError(), None]
    try:
        await handler.handle_task(gate.wait(), MockConsumerRecord(), message)  # ty: ignore[invalid-argument-type]
        await handler.handle_task(gate.wait(), MockConsumerRecord(), other)  # ty: ignore[invalid-argument-type]
        prefix = "faststream_kafka_concurrent"
        for group in ("first", "second"):
            labels = {"app_name": "", "consumer_group": group}
            assert registry.get_sample_value(f"{prefix}_in_flight", labels) == 1
            assert registry.get_sample_value(f"{prefix}_uncommitted", labels) == 1
        gate.set()
        await handler.committer.commit_all()
        for group in ("first", "second"):
            labels = {"app_name": "", "consumer_group": group}
            assert registry.get_sample_value(f"{prefix}_in_flight", labels) == 0
            assert registry.get_sample_value(f"{prefix}_uncommitted", labels) == 0
            assert registry.get_sample_value(f"{prefix}_commits_total", {**labels, "status": "resolved"}) == 1
        first = {"app_name": "", "consumer_group": "first"}
        assert registry.get_sample_value(f"{prefix}_commits_total", {**first, "status": "retry"}) == 1
        assert (
            registry.get_sample_value(f"{prefix}_commit_errors_total", {**first, "exception_type": "KafkaTimeoutError"})
            == 1
        )
        assert message.consumer.commit.await_count == 2
        other.consumer.commit.assert_awaited_once()
    finally:
        await stop_concurrent_processing(context)


async def test_uncommitted_metrics_reset_when_shutdown_times_out() -> None:
    registry = CollectorRegistry()
    recorder = PrometheusRecorder(registry=registry)
    context = KafkaBroker().context
    handler = await initialize_concurrent_processing(
        context, commit_batch_size=1, shutdown_timeout_sec=0.01, metrics_recorder=recorder
    )
    commit_started = asyncio.Event()
    stalled = MockKafkaMessage(group_id="stalled")

    async def block_commit(_offsets: object) -> None:
        commit_started.set()
        await asyncio.Event().wait()

    stalled.consumer.commit.side_effect = block_commit
    labels = {"app_name": "", "consumer_group": "stalled"}
    metric = "faststream_kafka_concurrent_uncommitted"
    try:
        await handler.handle_task(asyncio.sleep(0), MockConsumerRecord(), stalled)  # ty: ignore[invalid-argument-type]
        await asyncio.wait_for(commit_started.wait(), timeout=3)
        assert registry.get_sample_value(metric, labels) == 1
    finally:
        await stop_concurrent_processing(context)
    assert registry.get_sample_value(metric, labels) == 0
