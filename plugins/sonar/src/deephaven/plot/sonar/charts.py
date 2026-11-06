"""Declarative constructor registry, read by the generator without starting a JVM."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Chart:
    """Declare channels, downsampling defaults, and docs for a generated shortcut."""

    channels: tuple[str, ...]
    downsample: str
    description: str


CHARTS = {
    "line": Chart(("x", "y"), "m4", "Connect rows in table order within each group."),
    "scatter": Chart(("x", "y"), "density", "Draw one point per source row."),
    "bar": Chart(("x", "y"), "sum", "Draw bars from mapped columns."),
    "area": Chart(("x", "y"), "m4", "Draw a filled line."),
    "ohlc": Chart(
        ("x", "open", "high", "low", "close"), "ohlc", "Draw OHLC price bars."
    ),
    "candlestick": Chart(
        ("x", "open", "high", "low", "close"), "ohlc", "Draw OHLC candlesticks."
    ),
    "histogram": Chart(
        ("x",), "sum", "Describe a histogram (binning is implemented in PR 5)."
    ),
    "heatmap": Chart(("x", "y"), "rebin", "Draw a rectilinear color field."),
}
