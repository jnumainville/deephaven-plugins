"""Build ticking M4/sum tables and live source summaries entirely in the engine."""

from typing import cast

from deephaven import agg, empty_table
from deephaven.table import Table
from deephaven.table_factory import merge

from . import formulas as f
from .spec import Channel, Layer


def joined_words(slot: str) -> str:
    """Recombine raw int words through Java methods, bypassing engine null-aware arithmetic."""
    return (
        "java.lang.Long.sum(java.lang.Long.rotateLeft("
        f"java.lang.Integer.toUnsignedLong({slot}Hi), 32), "
        f"java.lang.Integer.toUnsignedLong({slot}Lo))"
    )


def scalar(channel: Channel) -> str:
    """Read an existing transport slot without losing any signed int64 bits."""
    return joined_words(channel.slot) if channel.type == "i64" else channel.slot


def coordinates(table: Table, layer: Layer) -> Table:
    """Expose typed positional aliases used by buckets, source bounds and filters."""
    return cast(
        Table,
        table.update_view(
            [
                f"__lod_{name}={scalar(channel)}"
                for name, channel in layer.channels.items()
                if name in ("x", "x2", "y", "y2", "high", "low", "open", "close")
            ]
        ),
    )


def row_shards(table: Table) -> Table:
    """Partition stable source identities to keep large refreshing extrema sets manageable."""
    row_id = joined_words("RowId")
    return cast(
        Table,
        table.update_view(
            "__lod_shard=java.lang.Math.floorMod("
            f"java.lang.Math.floorDiv({row_id}, 65536L), 1024L)"
        ),
    )


def summary(table: Table, layer: Layer, log_axes: tuple[str, ...] = ()) -> Table:
    """Keep global positional bounds/counts independent of delivered level or range."""
    names = [name for name in layer.channels if f"__lod_{name}" in table.definition]
    finite = table.update_view(
        [
            f"__bound_{name}={f.finite_column('__lod_' + name)} ? __lod_{name} : "
            + ("NULL_LONG" if layer.channels[name].type == "i64" else "NULL_DOUBLE")
            for name in names
        ]
    )
    positive = [
        name for name in names if ("x" if name in ("x", "x2") else "y") in log_axes
    ]
    finite = finite.update_view(
        [
            f"__bound_positive_{name}=__bound_{name} > 0 ? __bound_{name} : "
            + ("NULL_LONG" if layer.channels[name].type == "i64" else "NULL_DOUBLE")
            for name in positive
        ]
    )
    names += [f"positive_{name}" for name in positive]
    shards = row_shards(finite).agg_by(
        [
            agg.count_("__lod_count"),
            agg.min_([f"Min_{name}=__bound_{name}" for name in names]),
            agg.max_([f"Max_{name}=__bound_{name}" for name in names]),
        ],
        by="__lod_shard",
    )
    result = (
        shards.update_view("__lod_all=true")
        .agg_by(
            [
                agg.sum_("Count=__lod_count"),
                agg.min_([f"Min_{name}" for name in names]),
                agg.max_([f"Max_{name}" for name in names]),
            ],
            by="__lod_all",
            preserve_empty=True,
            initial_groups=empty_table(1).update_view("__lod_all=true"),
        )
        .update_view("Count=isNull(Count) ? 0L : Count")
    )
    fields = ['"\\"count\\":" + Count']
    for name in names:
        fields.append(
            f"{f.literal(',' + f.literal(name) + ':')} + "
            f'(isNull(Min_{name}) ? "null" : "[\\"" + Min_{name} + '
            f'"\\",\\"" + Max_{name} + "\\"]")'
        )
    key = f.literal(f"lod:{layer.id}")
    return cast(
        Table,
        result.update_view(
            [
                "Kind=(int)3",
                f"Layer=(int){layer.id}",
                'Axis=""',
                f"Key={key}",
                f"Id={f.hash64(key)}",
                'Label="{" + ' + " + ".join(fields) + ' + "}"',
                "Order=0L",
            ]
        ),
    )


def bucketed(table: Table, layer: Layer, width: int | float) -> Table:
    """Use exact floor division for integer/time axes, including negative epochs."""
    integer = layer.channels["x"].type == "i64"
    bucket = (
        f"java.lang.Math.floorDiv(__lod_x, {int(width)}L)"
        if integer
        else f"Math.floor(__lod_x / {width!r})"
    )
    return cast(
        Table,
        table.where(f.finite_column("__lod_x")).update_view(f"__lod_bucket={bucket}"),
    )


def reduce(table: Table, layer: Layer, width: int | float, level: int) -> Table:
    """Retain source-row M4 representatives or sum bar heights per group/bucket."""
    columns = list(table.definition)
    table = bucketed(table, layer, width)
    by = ["GroupId", "__lod_bucket"]
    values = [name for name in columns if name not in by]
    null_y = "NULL_LONG" if layer.channels["y"].type == "i64" else "NULL_DOUBLE"
    table = table.update_view(
        f"__lod_finite_y={f.finite_column('__lod_y')} ? __lod_y : {null_y}"
    )
    shards = row_shards(table).agg_by(
        [
            agg.count_("__lod_count"),
            agg.min_("__lod_min=__lod_finite_y"),
            agg.max_("__lod_max=__lod_finite_y"),
            agg.min_("__lod_first_x=__lod_x"),
            agg.max_("__lod_last_x=__lod_x"),
        ],
        by=[*by, "__lod_shard"],
    )
    stats = shards.agg_by(
        [
            agg.sum_("__lod_count"),
            agg.min_(["__lod_min", "__lod_first_x"]),
            agg.max_(["__lod_max", "__lod_last_x"]),
        ],
        by=by,
    )
    extrema = table.natural_join(
        stats, on=by, joins=["__lod_min", "__lod_max", "__lod_first_x", "__lod_last_x"]
    )
    first = extrema.where("__lod_x == __lod_first_x").first_by(by)
    last = extrema.where("__lod_x == __lod_last_x").last_by(by)
    stats = stats.natural_join(first, on=by, joins="__lod_first=__lod_y").natural_join(
        last, on=by, joins="__lod_last=__lod_y"
    )
    if layer.mark == "bar":
        table = table.update_view("__lod_height=__lod_y - __lod_y2")
        y, baseline = layer.channels["y"], layer.channels["y2"]
        table = table.update_view(
            f"__lod_height={f.finite_column('__lod_height')} ? __lod_height : {null_y}"
        )
        outputs_y = (
            [*f.i64_split("__lod_sum", y.slot), *f.i64_split("0L", baseline.slot)]
            if y.type == "i64"
            else [f"{y.slot}=__lod_sum", f"{baseline.slot}=0.0"]
        )
        result = table.agg_by(
            [agg.first(values), agg.sum_("__lod_sum=__lod_height")], by=by
        ).update_view(
            [
                *outputs_y,
                "__lod_y=__lod_sum",
                "__lod_y2=0L" if y.type == "i64" else "__lod_y2=0.0",
            ]
        )
    else:
        parts = [
            first,
            last,
            extrema.where("__lod_y == __lod_min").first_by(by),
            extrema.where("__lod_y == __lod_max").last_by(by),
            extrema.where(f"!({f.finite_column('__lod_y')})").first_by(by),
        ]
        result = merge(
            [part.view([*columns, "__lod_bucket"]) for part in parts]
        ).select_distinct()
    if layer.mark == "bar":
        result = result.update_view(
            "__lod_id=" + f.hash64('GroupId + ":" + __lod_bucket')
        )
        identities = result.agg_by(agg.count_("__lod_owners"), by="__lod_id")
        result = result.natural_join(
            identities, on="__lod_id", joins="__lod_owners"
        ).update_view(
            f.i64_split(
                f.checked_id("__lod_id", "__lod_owners", "LOD_ID_COLLISION"), "RowId"
            )
        )
    result = result.natural_join(
        stats,
        on=by,
        joins=[f"__lod_{name}" for name in ("count", "min", "max", "first", "last")],
    )
    if layer.channels["x"].type == "i64":
        start = (
            "java.math.BigInteger.valueOf(__lod_bucket)"
            f".multiply(java.math.BigInteger.valueOf({int(width)}L))"
        )
        end = f"{start}.add(java.math.BigInteger.valueOf({int(width)}L))"
        clamp = (
            ".max(java.math.BigInteger.valueOf(-9223372036854775807L))"
            ".min(java.math.BigInteger.valueOf(9223372036854775807L)).longValue()"
        )
        result = result.update_view(
            [f"__lod_start={start}{clamp}", f"__lod_end={end}{clamp}"]
        )
    else:
        result = result.update_view(
            [
                f"__lod_start=__lod_bucket * {width!r}",
                f"__lod_end=(__lod_bucket + 1) * {width!r}",
            ]
        )
    outputs = [*columns, "__lod_start", "__lod_end"]
    for name, channel in layer.channels.items():
        if name.startswith("lod:"):
            expression = channel.column
            definitions = (
                f.i64_split(expression, channel.slot)
                if channel.type == "i64"
                else [f"{channel.slot}={expression}"]
            )
            result = result.update_view(definitions)
            outputs.extend(definition.split("=")[0] for definition in definitions)
    return cast(
        Table,
        result.update_view(f"Lod=(int){level}")
        .sort(["GroupId", "__lod_x", "RowIdHi", "RowIdLo"])
        .view(outputs),
    )
