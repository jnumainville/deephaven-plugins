"""Project absolute timestamps through registered Deephaven business calendars."""

from dataclasses import replace
from typing import Any, cast

from deephaven import DHError, empty_table
from deephaven.calendar import calendar
from deephaven.table import Table

from . import formulas as f
from .errors import SonarError
from .spec import Axis, Channel, Layer, Spec

POSITIONAL = {"x": ("x", "x2"), "y": ("y", "y2", "open", "high", "low", "close")}
ABSOLUTE_TIME = ("java.time.Instant", "java.time.ZonedDateTime")


def resolve_calendar(value: object) -> Any:
    """Resolve only core-registered calendars and preserve explicit lookup errors."""
    if value is not True and (not isinstance(value, str) or not value):
        raise SonarError(
            "INVALID_CALENDAR", "calendar must be a registered name or True"
        )
    try:
        return calendar(None if value is True else value)
    except DHError as error:
        raise SonarError(
            "INVALID_CALENDAR",
            f"Register the calendar with deephaven.calendar first: {value}",
        ) from error


def _calendar_axis(axis: Axis) -> Axis:
    """Resolve a core calendar name and its finite coverage on one axis."""
    options = dict(axis.options)
    value = options.get("calendar")
    for key in ("calendar_zone", "calendar_start", "calendar_end"):
        options.pop(key, None)
    if value is not None and value is not False:
        cal = resolve_calendar(value)
        if axis.type not in ("auto", "time"):
            raise SonarError("INVALID_CALENDAR", "Calendars require absolute time axes")
        options.update(
            calendar=str(cal.name()),
            calendar_zone=str(cal.timeZone()),
            calendar_start=str(cal.firstValidDate()),
            calendar_end=str(cal.lastValidDate()),
        )
    elif value is False:
        options.pop("calendar", None)
    shading = options.get("session_shading")
    if shading is not None and not isinstance(shading, bool):
        raise SonarError("INVALID_CALENDAR", "session_shading must be a boolean")
    if shading and not options.get("calendar"):
        raise SonarError("INVALID_CALENDAR", "session_shading requires a calendar")
    return replace(axis, options=options)


def normalize_calendars(spec: Spec) -> Spec:
    """Resolve axis metadata and reserve raw timestamp slots beside business slots."""
    panes = []
    layers = {layer.id: layer for layer in spec.layers}
    for pane in spec.panes:
        axes = {name: _calendar_axis(axis) for name, axis in pane.axes.items()}
        for id in pane.layers:
            layer = layers[id]
            channels = {
                n: c for n, c in layer.channels.items() if not n.startswith("wall:")
            }
            slot = (
                max(
                    (
                        int(c.slot[1:])
                        for c in layer.channels.values()
                        if c.type == "i64"
                    ),
                    default=-1,
                )
                + 1
            )
            for dimension, names in POSITIONAL.items():
                axis = axes[getattr(layer, f"{dimension}_axis")]
                if not axis.options.get("calendar"):
                    continue
                for name in names:
                    channel = channels.get(name)
                    if channel is None:
                        continue
                    if channel.dtype not in ABSOLUTE_TIME or channel.type != "i64":
                        raise SonarError(
                            "INVALID_CALENDAR",
                            "Calendar coordinates require Instant or ZonedDateTime columns",
                        )
                    raw = layer.channels.get(f"wall:{name}")
                    if raw is None:
                        raw = replace(channel, slot=f"I{slot}")
                        slot += 1
                    elif (
                        raw.type != "i64"
                        or raw.dtype != channel.dtype
                        or raw.slot == channel.slot
                    ):
                        raise SonarError(
                            "INVALID_CALENDAR", "Incompatible raw wall-clock channel"
                        )
                    channels[f"wall:{name}"] = raw
            layers[id] = replace(layer, channels=channels)
        panes.append(replace(pane, axes=axes))
    return replace(spec, panes=tuple(panes), layers=tuple(layers.values()))


def layer_calendars(spec: Spec, layer: Layer) -> dict[str, Axis]:
    """Bind each projected positional endpoint to its own named calendar axis."""
    pane = next(pane for pane in spec.panes if layer.id in pane.layers)
    return {
        name: pane.axes[getattr(layer, f"{dimension}_axis")]
        for dimension, names in POSITIONAL.items()
        for name in names
        if f"wall:{name}" in layer.channels
    }


def calendar_signature(spec: Spec, layer: Layer) -> tuple[tuple[str, str], ...]:
    """Identify coordinate transforms that imported transport cannot recompute."""
    return tuple(
        (name, str(axis.options["calendar"]))
        for name, axis in layer_calendars(spec, layer).items()
    )


def business_expression(column: str, channel: Channel, axis: Axis) -> str:
    """Emit an engine-only exact nanosecond transform with null preservation."""
    name = f.literal(str(axis.options["calendar"]))
    cal = f"io.deephaven.time.calendar.Calendars.calendar({name})"
    instant = (
        f"{column}.toInstant()" if channel.dtype.endswith("ZonedDateTime") else column
    )
    start = f"{cal}.firstValidDate().atStartOfDay({cal}.timeZone()).toInstant()"
    return f"isNull({column}) ? NULL_LONG : {cal}.diffBusinessNanos({start}, {instant})"


def calendar_sessions(axis: Axis) -> Table:
    """Expand a finite core schedule once, outside the ticking marks path."""
    __sn_cal = resolve_calendar(axis.options["calendar"])
    return cast(
        Table,
        empty_table(1)
        .update(
            "Date=__sn_cal.businessDates(__sn_cal.firstValidDate(), __sn_cal.lastValidDate())"
        )
        .ungroup("Date")
        .update(
            "Period=(io.deephaven.time.calendar.TimeRange[])"
            "__sn_cal.calendarDay(Date).businessTimeRanges().toArray("
            "new io.deephaven.time.calendar.TimeRange[0])"
        )
        .ungroup("Period")
        .update(
            [
                "Start=epochNanos((java.time.Instant)Period.start())",
                "End=epochNanos((java.time.Instant)Period.end()) + "
                "(Period.isInclusiveEnd() ? 1L : 0L)",
                "Business=__sn_cal.diffBusinessNanos("
                "__sn_cal.firstValidDate().atStartOfDay(__sn_cal.timeZone()).toInstant(), "
                "(java.time.Instant)Period.start())",
            ]
        )
        .view(["Date", "Start", "End", "Business"]),
    )


def session_keys(sessions: Table, layer: int, name: str, axis: Axis) -> Table:
    """Encode exact inverse breakpoints as kind-2 rows in the existing dictionary."""
    key = f"{f.literal('calendar:' + str(axis.options['calendar']) + ':')} + Start"
    return cast(
        Table,
        sessions.view(
            [
                "Kind=(int)2",
                f"Layer=(int){layer}",
                f"Axis={f.literal(name)}",
                f"Key={key}",
                f"Id={f.hash64(key)}",
                'Label="[\\"" + Start + "\\",\\"" + End + "\\",\\"" + Business + "\\"]"',
                "Order=Start",
            ]
        ),
    )
