"""Sonar's Python foundation. Browser rendering is delivered separately."""

from ._charts import (
    area,
    bar,
    candlestick,
    heatmap,
    histogram,
    line,
    ohlc,
    scatter,
)
from .api import mark
from .annotations import annotations, band, hline, marker, rect, text, vline
from .composition import beside, layer, stack
from .errors import SonarError
from .figure import Figure, from_spec
from .linking import link
from .spec import Axis, axis, schema
from .view import View, view

__all__ = [
    "Axis",
    "Figure",
    "SonarError",
    "View",
    "area",
    "annotations",
    "band",
    "axis",
    "bar",
    "beside",
    "candlestick",
    "from_spec",
    "heatmap",
    "histogram",
    "hline",
    "layer",
    "line",
    "link",
    "mark",
    "marker",
    "ohlc",
    "scatter",
    "rect",
    "schema",
    "stack",
    "text",
    "view",
    "vline",
]
