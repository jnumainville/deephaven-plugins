"""Declarative styling vocabulary shared by constructors and engine preprocessing."""

from dataclasses import dataclass


@dataclass(frozen=True)
class StyleChannel:
    """Describe one visual channel's literal type and row/group support."""

    numeric: bool
    per_row: bool
    description: str


STYLE_CHANNELS = {
    "color": StyleChannel(False, True, "CSS color or numeric/categorical encoding."),
    "size": StyleChannel(True, True, "Point radius in CSS pixels."),
    "opacity": StyleChannel(True, True, "Mark opacity between zero and one."),
    "symbol": StyleChannel(False, False, "Group point symbol name or SVG path."),
    "line_width": StyleChannel(True, False, "Group stroke width in CSS pixels."),
    "line_dash": StyleChannel(False, False, "Group dash pattern name."),
}
STYLE_SUFFIXES = ("map", "sequence", "scale", "range", "default")
