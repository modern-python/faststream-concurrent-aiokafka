import typing
from collections.abc import Mapping

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram


class PrometheusRecorder:
    def __init__(self, *, registry: CollectorRegistry, app_name: str = "", metrics_prefix: str = "faststream") -> None:
        self._app_name = app_name
        prefix = f"{metrics_prefix}_kafka_concurrent"
        group_labels = ("app_name", "consumer_group")
        partition_labels = (*group_labels, "topic", "partition")
        self._in_flight = Gauge(f"{prefix}_in_flight", "In-flight user tasks", group_labels, registry=registry)
        self._uncommitted = Gauge(
            f"{prefix}_uncommitted", "Tasks pending offset resolution", group_labels, registry=registry
        )
        self._commits = Counter(
            f"{prefix}_commits_total", "Consumer commit batch outcomes", (*group_labels, "status"), registry=registry
        )
        self._commit_errors = Counter(
            f"{prefix}_commit_errors_total",
            "Commit errors by exception type",
            (*group_labels, "exception_type"),
            registry=registry,
        )
        self._commit_round = Histogram(
            f"{prefix}_commit_round_seconds", "Commit round duration", ("app_name",), registry=registry
        )
        self._flush = Histogram(
            f"{prefix}_rebalance_flush_seconds", "Rebalance flush duration", ("app_name", "status"), registry=registry
        )
        self._replays = Counter(
            f"{prefix}_partition_replays_total",
            "Successful partition recovery seeks",
            partition_labels,
            registry=registry,
        )
        self._recovery_errors = Counter(
            f"{prefix}_partition_recovery_errors_total",
            "Failed partition recovery attempts",
            (*partition_labels, "exception_type"),
            registry=registry,
        )

    def __call__(self, event: str, tags: Mapping[str, typing.Any]) -> None:
        group_labels = (self._app_name, tags.get("consumer_group", ""))
        if event == "in_flight":
            self._in_flight.labels(*group_labels).inc(tags["delta"])
        elif event == "uncommitted":
            self._uncommitted.labels(*group_labels).inc(tags["delta"])
        elif event == "commit":
            self._commits.labels(*group_labels, tags["status"]).inc()
        elif event == "commit_error":
            self._commit_errors.labels(*group_labels, tags["exception_type"]).inc()
        elif event == "commit_round":
            self._commit_round.labels(self._app_name).observe(tags["duration_seconds"])
        elif event == "rebalance_flush":
            self._flush.labels(self._app_name, tags["status"]).observe(tags["duration_seconds"])
        elif event == "partition_replayed":
            self._replays.labels(*group_labels, tags["topic"], tags["partition"]).inc()
        elif event == "partition_recovery_error":
            self._recovery_errors.labels(*group_labels, tags["topic"], tags["partition"], tags["exception_type"]).inc()
