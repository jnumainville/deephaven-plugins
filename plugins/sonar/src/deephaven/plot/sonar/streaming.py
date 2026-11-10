"""Validate viewport controls and normalize time spans through Deephaven core."""

from dataclasses import replace
import math

from deephaven import DHError
from .errors import Json, SonarError
from .spec import Axis


def _span(value: Json, temporal: bool | None, dtype: str) -> str | float:
    """Convert durations to exact axis units without implementing a duration parser."""
    if isinstance(value, str):
        if temporal is False:
            raise SonarError("INVALID_AXIS", "Numeric axes require numeric windows")
        from deephaven.time import to_j_duration

        try:
            duration = to_j_duration(value)
            nanos = int(duration.toNanos()) if duration is not None else 0
        except (DHError, TypeError, ValueError, OverflowError, RuntimeError) as error:
            raise SonarError(
                "INVALID_AXIS", f"Invalid Deephaven duration: {value}"
            ) from error
        unit = 86_400_000_000_000 if dtype == "java.time.LocalDate" else 1
        if nanos <= 0 or nanos % unit:
            raise SonarError(
                "INVALID_AXIS", "Windows must be positive whole axis units"
            )
        return str(nanos // unit)
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise SonarError("INVALID_AXIS", "Windows must be positive finite spans")
    if temporal:
        raise SonarError("INVALID_AXIS", "Time axes require duration strings")
    return value


def streaming_axis(axis: Axis, dtype: str = "") -> Axis:
    """Keep public inputs and add language-neutral exact spans for the renderer."""
    options = dict(axis.options)
    follow = options.get("follow", False)
    if not isinstance(follow, bool):
        raise SonarError("INVALID_AXIS", "follow must be a boolean")
    if options.get("autorange", "fit") not in ("fit", "expand"):
        raise SonarError("INVALID_AXIS", "autorange must be fit or expand")
    configured = (
        any(options.get(name) is not None for name in ("window", "range_buttons"))
        or follow
    )
    if configured and axis.type in ("log", "category"):
        raise SonarError("INVALID_AXIS", "Follow/windows require linear or time axes")
    if configured and options.get("range") is not None:
        raise SonarError("INVALID_AXIS", "Use range or streaming controls, not both")
    temporal = (
        any(
            name in dtype
            for name in ("Instant", "ZonedDateTime", "LocalDate", "LocalTime")
        )
        if axis.type == "auto" and dtype
        else None
        if axis.type == "auto"
        else axis.type == "time"
    )
    options.pop("window_span", None)
    if "fit_y_on_window" in options and not isinstance(
        options["fit_y_on_window"], bool
    ):
        raise SonarError("INVALID_AXIS", "fit_y_on_window must be a boolean")
    options.pop("range_spans", None)
    if options.get("window") is not None:
        options["window_span"] = _span(options["window"], temporal, dtype)
    buttons = options.get("range_buttons")
    if buttons is not None:
        if (
            not isinstance(buttons, list)
            or not buttons
            or len({str(v) for v in buttons}) != len(buttons)
        ):
            raise SonarError(
                "INVALID_AXIS", "range_buttons must be a nonempty unique list"
            )
        options["range_spans"] = [
            "all" if value == "all" else _span(value, temporal, dtype)
            for value in buttons
        ]
    return replace(axis, options=options)
