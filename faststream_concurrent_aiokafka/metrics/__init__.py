import logging
import typing
from collections.abc import Callable, Mapping


BROKER_SYSTEM = "kafka"
MetricsRecorder = Callable[[str, Mapping[str, typing.Any]], None]

_logger = logging.getLogger(__name__)


def _consumer_group(consumer: object) -> str:
    group = getattr(consumer, "_group_id", None)
    return group if isinstance(group, str) else ""


def _noop_recorder(_event: str, _tags: Mapping[str, typing.Any]) -> None:
    pass


def _safe_emit(recorder: MetricsRecorder, event: str, tags: Mapping[str, typing.Any]) -> None:
    try:
        recorder(event, tags)
    except Exception:
        _logger.debug("metrics recorder raised", exc_info=True)
