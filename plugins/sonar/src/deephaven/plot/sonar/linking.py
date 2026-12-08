"""Figure linking options shared by every figure in a browser page.

Linking is entirely client-side: figures that share a ``link`` name exchange
wall-clock axis ranges and hover coordinates in the browser. No tables,
subscriptions or server messages are created.
"""

from __future__ import annotations

from collections.abc import Sequence

from .errors import Json, SonarError

LINK_KEYS = frozenset({"name", "axes", "hover", "selection", "visibility"})


def link(
    name: str,
    axes: Sequence[str] = ("x",),
    hover: bool = True,
    selection: bool = False,
    visibility: bool = False,
) -> dict[str, Json]:
    """Choose what a figure syncs with other figures sharing ``name`` on the page.

    Args:
        name: The page-wide link group name.
        axes: Axis names whose ranges sync, for example ``["x"]`` or
            ``["x", "y_right_1"]``. Ranges are exchanged as wall-clock values,
            so calendar and non-calendar time axes agree.
        hover: Sync the crosshair position on linked axes and highlight the
            hovered group in other figures.
        selection: Reserved; selection syncing is not implemented yet.
        visibility: Reserved; legend visibility syncing is not implemented yet.

    Returns:
        A JSON ``link`` option for chart functions or ``Figure.update``.
    """
    value: dict[str, Json] = {
        "name": name,
        "axes": list(axes),
        "hover": hover,
        "selection": selection,
        "visibility": visibility,
    }
    validate_link(value)
    return value


def validate_link(value: Json) -> None:
    """Reject malformed link options; a plain string links x axes and hover."""
    if value is None:
        return
    if isinstance(value, str):
        if value.strip() == "":
            raise SonarError("INVALID_OPTION", "link name must be non-empty")
        return
    if not isinstance(value, dict) or not set(value).issubset(LINK_KEYS):
        raise SonarError(
            "INVALID_OPTION", "link must be a name or an sn.link(...) option"
        )
    name = value.get("name")
    if not isinstance(name, str) or name.strip() == "":
        raise SonarError("INVALID_OPTION", "link name must be non-empty")
    axes = value.get("axes", ["x"])
    if (
        not isinstance(axes, list)
        or len(axes) == 0
        or any(not isinstance(axis, str) or axis == "" for axis in axes)
        or len(axes) != len(set(axes))
    ):
        raise SonarError("INVALID_OPTION", "link axes must be unique axis names")
    if not isinstance(value.get("hover", True), bool):
        raise SonarError("INVALID_OPTION", "link hover must be a boolean")
    for feature in ("selection", "visibility"):
        if value.get(feature, False) is not False:
            raise SonarError(
                "UNSUPPORTED_OPTION",
                f"link {feature} syncing is not implemented yet",
            )
