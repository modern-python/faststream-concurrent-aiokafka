import typing
from collections.abc import Mapping

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram


class PrometheusRecorder:
    def __init__(self, *, registry: CollectorRegistry, app_name: str = "", metrics_prefix: str = "faststream") -> None:
        self._app_name = app_name
        prefix = f"{metrics_prefix}_kafka_concurrent"
        self._in_flight = Gauge(f"{prefix}_in_flight", "In-flight user tasks", ("app_name",), registry=registry)
        self._uncommitted = Gauge(
            f"{prefix}_uncommitted", "Tasks pending offset resolution", ("app_name",), registry=registry
        )
        self._commits = Counter(
            f"{prefix}_commits_total", "Consumer commit batch outcomes", ("app_name", "status"), registry=registry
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
            ("app_name", "topic", "partition"),
            registry=registry,
        )

    def __call__(self, event: str, tags: Mapping[str, typing.Any]) -> None:
        if event == "in_flight":
            self._in_flight.labels(self._app_name).inc(tags["delta"])
        elif event == "uncommitted":
            self._uncommitted.labels(self._app_name).inc(tags["delta"])
        elif event == "commit":
            self._commits.labels(self._app_name, tags["status"]).inc()
        elif event == "commit_round":
            self._commit_round.labels(self._app_name).observe(tags["duration_seconds"])
        elif event == "rebalance_flush":
            self._flush.labels(self._app_name, tags["status"]).observe(tags["duration_seconds"])
        elif event == "partition_replayed":
            self._replays.labels(self._app_name, tags["topic"], tags["partition"]).inc()
