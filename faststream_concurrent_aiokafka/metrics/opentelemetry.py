import typing
from collections.abc import Mapping

from opentelemetry import metrics
from opentelemetry.metrics import Meter, MeterProvider

from faststream_concurrent_aiokafka.metrics import BROKER_SYSTEM


class OpenTelemetryRecorder:
    def __init__(self, *, meter_provider: MeterProvider | None = None, meter: Meter | None = None) -> None:
        provider = meter_provider if meter_provider is not None else metrics.get_meter_provider()
        meter = meter if meter is not None else provider.get_meter(__name__)
        prefix = "messaging.kafka.concurrent"
        self._in_flight = meter.create_up_down_counter(f"{prefix}.in_flight")
        self._uncommitted = meter.create_up_down_counter(f"{prefix}.uncommitted")
        self._commits = meter.create_counter(f"{prefix}.commits")
        self._commit_errors = meter.create_counter(f"{prefix}.commit_errors")
        self._commit_round = meter.create_histogram(f"{prefix}.commit_round.duration", unit="s")
        self._flush = meter.create_histogram(f"{prefix}.rebalance_flush.duration", unit="s")
        self._replays = meter.create_counter(f"{prefix}.partition_replays")
        self._recovery_errors = meter.create_counter(f"{prefix}.partition_recovery_errors")

    def __call__(self, event: str, tags: Mapping[str, typing.Any]) -> None:
        attributes = {"messaging.system": BROKER_SYSTEM}
        group_attributes = {**attributes, "messaging.consumer.group.name": tags.get("consumer_group", "")}
        if event == "in_flight":
            self._in_flight.add(tags["delta"], group_attributes)
        elif event == "uncommitted":
            self._uncommitted.add(tags["delta"], group_attributes)
        elif event == "commit":
            self._commits.add(1, {**group_attributes, "status": tags["status"]})
        elif event == "commit_error":
            self._commit_errors.add(1, {**group_attributes, "error.type": tags["exception_type"]})
        elif event == "commit_round":
            self._commit_round.record(tags["duration_seconds"], attributes)
        elif event == "rebalance_flush":
            self._flush.record(tags["duration_seconds"], {**attributes, "status": tags["status"]})
        elif event in {"partition_replayed", "partition_recovery_error"}:
            partition_attributes = {
                **group_attributes,
                "messaging.destination.name": tags["topic"],
                "messaging.destination.partition.id": str(tags["partition"]),
            }
            if event == "partition_replayed":
                self._replays.add(1, partition_attributes)
            else:
                self._recovery_errors.add(1, {**partition_attributes, "error.type": tags["exception_type"]})
