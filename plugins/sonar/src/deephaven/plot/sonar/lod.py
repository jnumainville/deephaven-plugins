"""Describe optional engine downsampling without changing source-backed specs."""

from dataclasses import dataclass, replace
import math

from .errors import Json, SonarError
from .spec import Channel, Layer
from .charts import CHARTS

DEFAULTS = {"line": "m4", "area": "m4", "bar": "sum"}


def with_metadata(layer: Layer) -> Layer:
    """Reserve bucket hover slots only in the connection envelope, not source mappings."""
    channels = dict(layer.channels)
    counters = {
        kind: max(
            (int(c.slot[1:]) for c in channels.values() if c.type == kind), default=-1
        )
        + 1
        for kind in ("f64", "i64")
    }
    for name in ("start", "end", "count", "min", "max", "first", "last"):
        prototype = (
            Channel("", "", "i64", "long")
            if name == "count"
            else layer.channels["x" if name in ("start", "end") else "y"]
        )
        slot = ("I" if prototype.type == "i64" else "F") + str(counters[prototype.type])
        counters[prototype.type] += 1
        channels[f"lod:{name}"] = replace(prototype, column=f"__lod_{name}", slot=slot)
    return replace(layer, channels=channels)


@dataclass(frozen=True)
class LodConfig:
    """A virtual pyramid's exact bucket widths and raw-row delivery budget."""

    algorithm: str
    widths: tuple[int | float, ...]
    max_raw_rows: int

    def options(self) -> dict[str, Json]:
        """Publish exact integer widths as strings in the language-neutral envelope."""
        return {
            "algorithm": self.algorithm,
            "widths": [str(width) for width in self.widths],
            "max_raw_rows": self.max_raw_rows,
        }


def algorithm(layer: Layer) -> str | None:
    """Resolve only implemented reducers; unsupported mark defaults remain raw."""
    value = layer.options.get("downsample", DEFAULTS.get(layer.mark, False))
    if value is False or layer.options.get("annotation") is True:
        return None
    chart = CHARTS.get(layer.mark)
    if layer.mark not in DEFAULTS and chart is not None and value == chart.downsample:
        return None
    if value not in ("m4", "sum") or value != DEFAULTS.get(layer.mark):
        raise SonarError(
            "INVALID_DOWNSAMPLE", f"{layer.mark} does not support downsample={value!r}"
        )
    x, y = layer.channels.get("x"), layer.channels.get("y")
    if x is None or y is None or x.type == "cat" or y.type == "cat":
        return None
    limit = layer.options.get("max_raw_rows", 100_000)
    if type(limit) is not int or not 1 <= limit <= 2**53 - 1:
        raise SonarError(
            "INVALID_DOWNSAMPLE", "max_raw_rows must be a positive JS-safe integer"
        )
    return value


def config(layer: Layer, span: int | float, count: int) -> LodConfig:
    """Choose a stable base and extend virtual widths to the scalar type's limit."""
    method = algorithm(layer)
    if method is None:
        raise SonarError("INVALID_DOWNSAMPLE", "Layer has no LOD reducer")
    limit = layer.options.get("max_raw_rows", 100_000)
    if type(limit) is not int or limit < 1:
        raise SonarError(
            "INVALID_DOWNSAMPLE", "max_raw_rows must be a positive integer"
        )
    x = layer.channels["x"]
    widths: list[int | float] = []
    if x.type == "i64":
        if x.dtype in ("java.time.Instant", "java.time.ZonedDateTime"):
            widths.extend(
                unit * step
                for unit in (1, 1_000, 1_000_000)
                for step in (1, 5, 15, 100, 500)
            )
            widths.extend(
                seconds * 10**9
                for seconds in (1, 5, 15, 60, 300, 900, 3600, 14400, 86400, 604800)
            )
        else:
            widths.append(1)
        while widths[-1] <= (2**63 - 1) // 4:
            widths.append(int(widths[-1]) * 4)
    else:
        base = max(float(span), 1.0) / 4 ** math.ceil(math.log(max(count, 1), 4))
        widths.append(base)
        while widths[-1] <= float.fromhex("0x1.fffffffffffffp+1023") / 4:
            widths.append(float(widths[-1]) * 4)
    return LodConfig(method, tuple(widths), limit)
