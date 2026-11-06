"""All generated engine expressions and the v1 tuple/hash encoding."""

from __future__ import annotations

import json
from collections.abc import Sequence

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
