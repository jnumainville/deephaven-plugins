"""All generated engine expressions and the v1 tuple/hash encoding."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence

from .errors import SonarError


def column(name: str) -> str:
    """Validate a column identifier before inserting it into engine formulas."""
    if not name.replace("$", "_").isidentifier():
        raise SonarError(
            "INVALID_COLUMN_NAME", f"Not a Deephaven column identifier: {name!r}"
        )
    return name


def literal(value: str) -> str:
    """Quote a string for the Java formula parser."""
    return json.dumps(value, ensure_ascii=True)


def tuple_key(columns: Sequence[tuple[str, str]]) -> str:
    """Typed, length-prefixed UTF-16 values; null and empty are distinct."""
    parts = ['""']
    for name, dtype in columns:
        name = column(name)
        tag = literal(f"{dtype}:")
        value = f"java.lang.String.valueOf({name})"
        parts.append(
            f'{tag} + (isNull({name}) ? "N;" : "V" + {value}.length() + ":" + {value} + ";")'
        )
    return " + ".join(f"({part})" for part in parts)


def hash64(expression: str) -> str:
    """Hash an encoded tuple into its shared transport dictionary ID."""
    return f"com.google.common.hash.Hashing.murmur3_128().hashUnencodedChars({expression}).asLong()"


def checked_id(id_column: str, count_column: str, code: str) -> str:
    """Emit an engine assertion rejecting null or nonunique IDs."""
    # A boxed-long/null ternary is unboxed by the formula parser, hiding null.
    # Assert on a String instead; its length is zero on the successful branch.
    return (
        f"{id_column} + (long)java.util.Objects.requireNonNull("
        f'{count_column} == 1 && !isNull({id_column}) ? "" : (String)null, '
        f"{literal(code)}).length()"
    )


def i64_split(expression: str, slot: str) -> list[str]:
    """Preserve all int64 bits in two int32 transport columns."""
    # Java methods bypass DH's null-aware casts; its formula parser rejects >>.
    return [
        f"{slot}Hi=java.lang.Long.valueOf(java.lang.Long.rotateRight({expression}, 32)).intValue()",
        f"{slot}Lo=java.lang.Long.valueOf({expression}).intValue()",
    ]


def scalar(name: str, dtype: str) -> str:
    """Convert temporal scalars to their contract-defined integer units."""
    name = column(name)
    if dtype in ("java.time.Instant", "java.time.ZonedDateTime"):
        instant = f"{name}.toInstant()" if dtype.endswith("ZonedDateTime") else name
        return f"isNull({name}) ? NULL_LONG : epochNanos({instant})"
    if dtype == "java.time.LocalDate":
        return f"isNull({name}) ? NULL_LONG : {name}.toEpochDay()"
    if dtype == "java.time.LocalTime":
        return f"isNull({name}) ? NULL_LONG : {name}.toNanoOfDay()"
    return name


def as_double(name: str) -> str:
    """Convert numeric values to doubles, encoding nulls as NaN."""
    name = column(name)
    return f"isNull({name}) ? Double.NaN : (double){name}"


def histogram_bounds(prefix: str, bounds: tuple[float, float] | None) -> list[str]:
    """Use explicit edges or expand an automatic constant-valued domain."""
    lo, hi, flat = (prefix + name for name in ("lo", "hi", "flat"))
    if bounds is not None:
        return [f"{lo}={bounds[0]}", f"{hi}={bounds[1]}"]
    return [
        f"{flat}={lo} == {hi}",
        f"{lo}={flat} ? {lo} - 0.5 : {lo}",
        f"{hi}={flat} ? {hi} + 0.5 : {hi}",
    ]


def histogram_filter(x: str, prefix: str) -> str:
    """Exclude nonfinite and out-of-range observations before assigning bins."""
    x = column(x)
    return f"{finite_column(x)} && {x} >= {prefix}lo && {x} <= {prefix}hi"


def finite_column(name: str) -> str:
    """Exclude null and nonfinite numeric observations from aggregate domains."""
    name = column(name)
    return f"!isNull({name}) && Double.isFinite((double){name})"


def histogram_bin(x: str, prefix: str, bins: int) -> str:
    """Assign the inclusive upper edge to the last bin using floating division."""
    width = f"(((double){prefix}hi - (double){prefix}lo) / {bins})"
    return (
        f"{prefix}bin=(int)Math.min({bins - 1}, "
        f"Math.floor(((double){column(x)} - {prefix}lo) / {width}))"
    )


def histogram_channels(
    channels: Mapping[str, str], prefix: str, bins: int, norm: str
) -> list[str]:
    """Project bin edges, normalized counts and zero baselines into mark channels."""
    lo, hi, bucket, count = (prefix + name for name in ("lo", "hi", "bin", "count"))
    width = f"(((double){hi} - (double){lo}) / {bins})"
    value = f"(double){count}"
    if norm in ("probability", "percent", "probability density"):
        value += f" / {prefix}total"
        if norm == "percent":
            value += " * 100.0"
    if norm in ("density", "probability density"):
        value += f" / {width}"
    return [
        f"{column(channels['x'])}={lo} + {bucket} * {width}",
        f"{column(channels['x2'])}={lo} + ({bucket} + 1) * {width}",
        f"{column(channels['y'])}={value}",
        f"{column(channels['y2'])}=0.0",
    ]


def baseline_column(endpoint: str, integer: bool) -> str:
    """Give unstacked bars and areas a typed zero baseline."""
    return f"{column(endpoint)}={'0L' if integer else '0.0'}"


def stack_columns(value: str, prefix: str) -> list[str]:
    """Retain original bar heights and signed stacking partitions."""
    value = column(value)
    return [f"{prefix}raw={value}", f"{prefix}sign={value} >= 0"]


def stack_baseline(value: str, endpoint: str, prefix: str) -> str:
    """Subtract original height from its cumulative endpoint."""
    return f"{column(endpoint)}={column(value)} - {prefix}raw"
