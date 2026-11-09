"""Own source and imported transport bindings with stable engine identities."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Protocol, TypeAlias, cast, runtime_checkable
import weakref

import jpy
import numpy as np
import pandas as pd
import pyarrow as pa

from deephaven import DHError, arrow, numpy, pandas
from deephaven.liveness_scope import LivenessScope
from deephaven.table import PartitionedTable, Table

from .errors import SonarError
from .formulas import checked_id


@runtime_checkable
class ArrowSource(Protocol):
    """Includes Polars without making it a required dependency."""

    def to_arrow(self) -> pa.Table:
        """Expose a static Arrow table for source conversion."""
        ...


SourceInput: TypeAlias = (
    Table
    | PartitionedTable
    | pd.DataFrame
    | pa.Table
    | np.ndarray[tuple[int, ...], np.dtype[np.generic]]
    | Mapping[str, Sequence[object]]
    | Sequence[Mapping[str, object]]
    | ArrowSource
)


class Resources:
    """Reference-counted by Python owners, independent of client connection lifetime."""

    def __init__(self) -> None:
        """Own an engine liveness scope released when its final owner disappears."""
        self.scope = LivenessScope()
        self._release = weakref.finalize(self, self.scope.release)

    def close(self) -> None:
        """Release this owner's engine references once."""
        self._release()


@dataclass(frozen=True)
class Source:
    """Retain a normalized table, trace keys, row identity, and source ownership."""

    table: Table
    by: tuple[str, ...]
    row_id: str
    resources: Resources
    original: object
    style_maps: Mapping[str, Table] = field(default_factory=dict)
    style_columns: Mapping[str, str] = field(default_factory=dict)
    style_map: Table | None = None


@dataclass(frozen=True)
class Imported:
    """Retain restored transport tables, ownership, and immutable calendar projections."""

    tables: Mapping[str, Table]
    layer: int
    resources: Resources
    calendars: tuple[tuple[str, str], ...] = ()

    def validate_calendar(self, signature: tuple[tuple[str, str], ...]) -> None:
        """Reject reprojection when the original timestamp source is unavailable."""
        if signature != self.calendars:
            raise SonarError(
                "SOURCE_UNAVAILABLE",
                "Changing an imported calendar requires the original source",
            )


Binding: TypeAlias = Source | Imported


def _static(source: SourceInput, columns: Sequence[str] | None) -> Table:
    """Convert supported in-memory inputs through Deephaven's table adapters."""
    if isinstance(source, pd.DataFrame):
        return cast(Table, pandas.to_table(source))
    if isinstance(source, pa.Table):
        return cast(Table, arrow.to_table(source))
    if isinstance(source, np.ndarray):
        if not columns:
            raise SonarError("INVALID_SOURCE", "NumPy arrays require columns=")
        return cast(Table, numpy.to_table(source, cols=list(columns)))
    if isinstance(source, ArrowSource):
        return cast(Table, arrow.to_table(source.to_arrow()))
    if isinstance(source, Mapping):
        return cast(Table, pandas.to_table(pd.DataFrame(dict(source))))
    if isinstance(source, Sequence) and not isinstance(source, (str, bytes)):
        return cast(Table, pandas.to_table(pd.DataFrame(list(source))))
    raise SonarError(
        "INVALID_SOURCE", f"Unsupported source type: {type(source).__name__}"
    )


def coerce_source(
    source: SourceInput,
    by: str | Sequence[str] | None = None,
    *,
    columns: Sequence[str] | None = None,
    row_id: str | None = None,
) -> Source:
    """Normalize an input and attach engine-owned grouping and row identities."""
    groups = (by,) if isinstance(by, str) else tuple(by or ())
    resources = Resources()
    with resources.scope.open():
        if isinstance(source, PartitionedTable):
            groups = tuple(dict.fromkeys((*source.key_columns, *groups)))
            table = source.merge()
        else:
            table = source if isinstance(source, Table) else _static(source, columns)
        missing = set(groups).difference(table.definition)
        if missing:
            raise SonarError(
                "COLUMN_NOT_FOUND", f"Unknown by columns: {sorted(missing)}"
            )
        if row_id is not None:
            if row_id not in table.definition:
                raise SonarError("COLUMN_NOT_FOUND", f"Unknown row_id column: {row_id}")
            dtype = table.definition[row_id].data_type.j_name
            if str(dtype) != "long":
                raise SonarError(
                    "INVALID_ROW_ID", "row_id must be a non-null unique long column"
                )
            table = _check_row_id(table, row_id)
        else:
            row_id = "__sn_row_id"
            while row_id in table.definition:
                row_id += "_"
            # No column, i or k dependency: update evaluates this only for added rows.
            # Stored values shift with the row and do not change on modifications.
            __sn_counter = jpy.get_type("java.util.concurrent.atomic.AtomicLong")()
            table = table.update(f"{row_id}=__sn_counter.getAndIncrement()")
    return Source(table, groups, row_id, resources, source)


def _check_row_id(table: Table, row_id: str) -> Table:
    """Keep supplied row identities unique and non-null, including on ticks."""
    prefix = "__sn_id_check"
    while any(name.startswith(prefix) for name in table.definition):
        prefix += "_"
    count, checked = prefix + "_count", prefix + "_value"
    try:
        guard = table.count_by(count, by=row_id).update(
            f"{checked}={checked_id(row_id, count, 'INVALID_ROW_ID')}"
        )
        return cast(
            Table,
            table.natural_join(guard, on=row_id, joins=checked)
            .update_view(f"{row_id}={checked}")
            .drop_columns(checked),
        )
    except DHError as error:
        raise SonarError(
            "INVALID_ROW_ID", "row_id values must be unique and non-null"
        ) from error
