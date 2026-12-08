"""External view control for a displayed Sonar figure, independent of dh.ui.

``sn.view(figure)`` returns a displayable :class:`View`. Each client that opens
it keeps its own view state (ranges, following, hidden groups, legend search
and filters); calling a method applies the action to every currently connected
client and replays it to clients that connect later. Clients report settled
view changes back through ``on_change``.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import json
from threading import RLock
from typing import Protocol

from deephaven.execution_context import get_exec_ctx

from .errors import Json, SonarError
from .figure import Figure
from .filtering import parse_filter_values

ViewCallback = Callable[[dict[str, Json]], object]


class ViewClient(Protocol):
    """The part of a figure connection a view drives."""

    def send_view_action(self, message: dict[str, Json]) -> None:
        """Forward one VIEW_ACTION message to the browser."""
        ...

    def set_view_filters(self, values: Mapping[str, Json]) -> None:
        """Rebuild this connection's tables with new view-controller filters."""
        ...


def _range_value(value: object) -> Json:
    """Encode one axis bound exactly for JSON transport.

    Floats stay numbers. Integers and times (as epoch nanoseconds) become decimal
    strings so int64 values survive JavaScript's 2^53 number precision; the client
    converts each bound to its target axis's scalar type.
    """
    if isinstance(value, bool):
        raise SonarError("INVALID_VIEW_ACTION", "Axis bounds cannot be booleans")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return value
    from deephaven.time import to_j_instant

    try:
        instant = to_j_instant(value)
    except Exception as error:  # noqa: BLE001 -- Any unsupported bound is the same error.
        raise SonarError(
            "INVALID_VIEW_ACTION", f"Unsupported axis bound: {type(value).__name__}"
        ) from error
    if instant is None:
        raise SonarError("INVALID_VIEW_ACTION", "Axis bounds cannot be null")
    return str(instant.getEpochSecond() * 1_000_000_000 + instant.getNano())


class View:
    """Drive and observe one figure's view in every client displaying this object.

    Display the view object (not the figure) to make it controllable. State is
    not shared between clients: each client starts from the replayed actions
    and then diverges as its user interacts.
    """

    def __init__(self, figure: Figure, on_change: ViewCallback | None = None) -> None:
        """Wrap ``figure``; ``on_change`` receives settled client view changes."""
        if not isinstance(figure, Figure):
            raise SonarError("INVALID_VIEW", "sn.view expects a Sonar figure")
        if on_change is not None and not callable(on_change):
            raise SonarError("INVALID_VIEW", "on_change must be callable")
        self._figure = figure
        self._on_change = on_change
        self._context = get_exec_ctx()
        self._lock = RLock()
        self._clients: dict[int, ViewClient] = {}
        self._next_client = 0
        self._revision = 0
        self._replay: dict[str, dict[str, Json]] = {}
        self._filters: dict[str, Json] = {}

    @property
    def figure(self) -> Figure:
        """The figure this view displays."""
        return self._figure

    @property
    def filters(self) -> dict[str, Json]:
        """The filter values set through :meth:`set_filters`."""
        with self._lock:
            return dict(self._filters)

    def set_range(
        self,
        axis: str = "x",
        range: Sequence[object] | None = None,  # noqa: A002 -- Mirrors the axis option.
    ) -> None:
        """Show ``range = (low, high)`` on every axis named ``axis``; ``None`` autoranges.

        Time bounds accept anything ``deephaven.time.to_j_instant`` accepts.
        Calendar axes interpret bounds as wall-clock values.
        """
        if range is None:
            value: Json = "auto"
        else:
            if isinstance(range, (str, bytes)) or len(range) != 2:
                raise SonarError("INVALID_VIEW_ACTION", "range must be (low, high)")
            value = {"min": _range_value(range[0]), "max": _range_value(range[1])}
        self._send("range", {"axis": axis, "range": value}, f"range:{axis}")

    def reset(self) -> None:
        """Return every axis to automatic ranges, like the toolbar reset button."""
        with self._lock:
            for key in [k for k in self._replay if k.startswith(("range:", "follow:"))]:
                del self._replay[key]
        self._send("reset", {}, None)

    def follow(self, axis: str | None = None, window: object = None) -> None:
        """Resume following live data on a streaming axis (all when ``axis`` is None).

        ``window`` optionally selects a range-button span such as ``"5m"`` or ``"all"``.
        """
        args: dict[str, Json] = {"axis": axis, "enabled": True}
        if window is not None:
            if isinstance(window, bool) or not isinstance(window, (str, int, float)):
                raise SonarError("INVALID_VIEW_ACTION", "window must be a span")
            args["window"] = window
        self._send("follow", args, f"follow:{axis}")

    def pause(self, axis: str | None = None) -> None:
        """Stop following live data on a streaming axis (all when ``axis`` is None)."""
        self._send("follow", {"axis": axis, "enabled": False}, f"follow:{axis}")

    def set_hidden(self, labels: Sequence[str]) -> None:
        """Hide exactly the legend groups whose labels are in ``labels``."""
        if isinstance(labels, str) or any(not isinstance(v, str) for v in labels):
            raise SonarError(
                "INVALID_VIEW_ACTION", "labels must be legend label strings"
            )
        self._send("hidden", {"labels": list(labels)}, "hidden")

    def search(self, text: str) -> None:
        """Set the legend search text."""
        if not isinstance(text, str):
            raise SonarError("INVALID_VIEW_ACTION", "search text must be a string")
        self._send("search", {"text": text}, "search")

    def set_filters(self, values: Mapping[str, object]) -> None:
        """Replace the view-controller filters on the figure's filter columns.

        These values override dashboard and linker values for the same columns.
        ``None`` matches null cells; ``{}`` clears every view-controller filter.
        """
        columns = {column.name: column for column in self._figure.filters}
        encoded = {
            name: value
            if value is None or isinstance(value, (str, int, float, bool))
            else str(_range_value(value))
            for name, value in values.items()
        }
        parsed = parse_filter_values(columns, encoded)
        with self._lock:
            self._filters = parsed
            clients = list(self._clients.values())
        for client in clients:
            client.set_view_filters(parsed)

    def _send(self, action: str, args: dict[str, Json], key: str | None) -> None:
        """Record an action for replay and forward it to every current client."""
        with self._lock:
            self._revision += 1
            message: dict[str, Json] = {
                "type": "VIEW_ACTION",
                "revision": self._revision,
                "action": action,
                "args": args,
            }
            if key is not None:
                self._replay.pop(key, None)
                self._replay[key] = message
            clients = list(self._clients.values())
        for client in clients:
            client.send_view_action(message)

    def _connect(self, client: ViewClient) -> tuple[int, list[dict[str, Json]]]:
        """Register a client; return its id and the actions to replay in order."""
        with self._lock:
            self._next_client += 1
            self._clients[self._next_client] = client
            return self._next_client, list(self._replay.values())

    def _disconnect(self, client_id: int) -> None:
        """Forget a closed client."""
        with self._lock:
            self._clients.pop(client_id, None)

    def _changed(self, client_id: int, payload: object) -> None:
        """Deliver one client view-change report to ``on_change``."""
        if self._on_change is None:
            return
        if not isinstance(payload, dict):
            raise SonarError("INVALID_MESSAGE", "VIEW_CHANGE needs an object")
        origin, revision, state = (
            payload.get("origin"),
            payload.get("revision"),
            payload.get("state"),
        )
        if (
            origin not in ("user", "api")
            or type(revision) is not int
            or not isinstance(state, dict)
        ):
            raise SonarError("INVALID_MESSAGE", "Malformed VIEW_CHANGE")
        event: dict[str, Json] = {
            "client": client_id,
            "origin": origin,
            "revision": revision,
            "state": json.loads(json.dumps(state)),
        }
        with self._context:
            self._on_change(event)


def view(figure: Figure, on_change: ViewCallback | None = None) -> View:
    """Make ``figure`` controllable from Python; display the returned view.

    Args:
        figure: The figure to display.
        on_change: Called with ``{"client", "origin", "revision", "state"}``
            after a client's view settles. ``origin`` is ``"api"`` when the
            change came from this view's methods, otherwise ``"user"``.

    Returns:
        A displayable view whose methods act on every connected client.
    """
    return View(figure, on_change)
