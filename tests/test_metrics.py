import asyncio
import typing
from unittest.mock import Mock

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
            recorder("in_flight", {"delta": 1})
            recorder("in_flight", {"delta": -1})
            recorder("uncommitted", {"delta": 3})
            recorder("commit", {"status": "retry"})
            recorder("commit_round", {"duration_seconds": 0.5})
            recorder("rebalance_flush", {"status": "drained", "duration_seconds": 1.0})
            recorder("partition_replayed", {"topic": "events", "partition": 0})
            recorder("unknown", {})
        prefix = "faststream_kafka_concurrent"
        labels = {"app_name": "worker"}
        assert registry.get_sample_value(f"{prefix}_in_flight", labels) == 0
        assert registry.get_sample_value(f"{prefix}_uncommitted", labels) == 3
        assert registry.get_sample_value(f"{prefix}_commits_total", {**labels, "status": "retry"}) == 1
        assert registry.get_sample_value(f"{prefix}_commit_round_seconds_sum", labels) == 0.5
        assert registry.get_sample_value(f"{prefix}_rebalance_flush_seconds_sum", {**labels, "status": "drained"}) == 1
        assert (
            registry.get_sample_value(
                f"{prefix}_partition_replays_total", {**labels, "topic": "events", "partition": "0"}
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
        assert len(exported) == 6
        assert typing.cast("NumberDataPoint", exported["messaging.kafka.concurrent.in_flight"]).value == 0
        assert typing.cast("NumberDataPoint", exported["messaging.kafka.concurrent.uncommitted"]).value == 3
        assert typing.cast("NumberDataPoint", exported["messaging.kafka.concurrent.commits"]).value == 1
        assert (
            typing.cast("HistogramDataPoint", exported["messaging.kafka.concurrent.commit_round.duration"]).sum == 0.5
        )
        assert (
            typing.cast("HistogramDataPoint", exported["messaging.kafka.concurrent.rebalance_flush.duration"]).sum == 1
        )
        assert typing.cast("NumberDataPoint", exported["messaging.kafka.concurrent.partition_replays"]).value == 1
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
    message = MockKafkaMessage()
    try:
        await handler.handle_task(gate.wait(), MockConsumerRecord(), message)  # ty: ignore[invalid-argument-type]
        labels = {"app_name": ""}
        prefix = "faststream_kafka_concurrent"
        assert registry.get_sample_value(f"{prefix}_in_flight", labels) == 1
        assert registry.get_sample_value(f"{prefix}_uncommitted", labels) == 1
        gate.set()
        await handler.committer.commit_all()
        assert registry.get_sample_value(f"{prefix}_in_flight", labels) == 0
        assert registry.get_sample_value(f"{prefix}_uncommitted", labels) == 0
        assert registry.get_sample_value(f"{prefix}_commits_total", {**labels, "status": "resolved"}) == 1
        message.consumer.commit.assert_awaited_once()
    finally:
        await stop_concurrent_processing(context)
