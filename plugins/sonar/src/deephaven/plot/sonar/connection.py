"""One client's Sonar widget stream: tables, LOD views, filters and view actions.

Each connection exports exactly two subscribed tables (``marks`` and ``keys``).
Unfiltered connections share the figure's tables; a connection with filter
values builds its own filtered pair and replaces both with one ``TABLES``
message. Filters come from the client (dashboard input filters and linker
links) and from an optional :class:`~deephaven.plot.sonar.view.View`, whose
values win for the same column.
"""

from __future__ import annotations

from collections.abc import Mapping
import json
from threading import RLock

from deephaven import DHError
from deephaven.plugin.object_type import MessageStream
from deephaven.table import Table

from .errors import Json, SonarError
from .figure import Figure
from .filtering import missing_required, parse_filter_values
from .interactions import EVENTS
from .lod import LodConfig, algorithm
from .lod_runtime import LodPyramid
from .sources import Resources
from .view import View


def _encode(message: Mapping[str, Json]) -> bytes:
    """Serialize one compact control message."""
    return json.dumps(message, allow_nan=False, separators=(",", ":")).encode("utf-8")


class ConnectionTables:
    """The tables one connection currently exports, and who owns them.

    ``owner`` holds filtered source tables (``None`` when sharing the figure's
    unfiltered tables), ``pyramid`` the connection's LOD summaries and
    ``marks_owner`` the exported marks view.
    """

    def __init__(
        self,
        marks: Table,
        keys: Table,
        missing: list[Json],
        owner: Resources | None,
        pyramid: LodPyramid | None,
        marks_owner: Resources,
    ) -> None:
        """Record one built table pair and its resource owners."""
        self.marks = marks
        self.keys = keys
        self.missing = missing
        self.owner = owner
        self.pyramid = pyramid
        self.marks_owner = marks_owner

    def close(self) -> None:
        """Release this connection's references; exported handles stay valid."""
        self.marks_owner.close()
        if self.pyramid is not None:
            self.pyramid.close()
        if self.owner is not None:
            self.owner.close()


class FigureConnection(MessageStream):
    """Keep one client's stream alive without owning the shared figure's lifetime."""

    def __init__(
        self, figure: Figure, connection: MessageStream, view: View | None = None
    ) -> None:
        """Bind a figure (and optional view controller) to one client stream."""
        self._figure: Figure | None = figure
        self._connection = connection
        self._view = view
        self._columns = {column.name: column for column in figure.filters}
        self._lod = any(algorithm(layer) is not None for layer in figure._spec.layers)
        self._lod_configs: Mapping[int, LodConfig] | None = None
        self._client_values: dict[str, Json] = {}
        self._view_values: dict[str, Json] = {}
        self._signature: str | None = None
        self._tables: ConnectionTables | None = None
        self._client_id: int | None = None
        self._revision = 0
        # View methods run on caller threads; serialize them with client messages.
        self._lock = RLock()

    def open(self) -> None:
        """Push FIGURE with the initial tables, then replay recorded view actions."""
        with self._lock:
            replay: list[dict[str, Json]] = []
            if self._view is not None:
                self._client_id, replay = self._view._connect(self)
                self._view_values = self._view.filters
            figure = self._require()
            tables, spec = self._build()
            self._tables = tables
            payload: dict[str, Json] = {
                "type": "FIGURE",
                "spec": spec,
                "tables": {"marks": 0, "keys": 1},
                "filters": [column.to_json() for column in figure.filters],
                "missing": tables.missing,
                "view": self._view is not None,
            }
            self._connection.on_data(_encode(payload), [tables.marks, tables.keys])
            for message in replay:
                self._connection.on_data(_encode(message), [])

    def _require(self) -> Figure:
        """Return the figure, rejecting messages after the stream closed."""
        if self._figure is None:
            raise SonarError("CONNECTION_CLOSED", "The Sonar stream is closed")
        return self._figure

    def _build(self) -> tuple[ConnectionTables, dict[str, Json]]:
        """Build this connection's table pair for the current filter values.

        Returns the tables and the spec to advertise (LOD pyramids add level
        metadata). Without filter values the figure's shared tables are reused.
        """
        figure = self._require()
        values = {**self._client_values, **self._view_values}
        self._signature = json.dumps(values, sort_keys=True)
        missing: list[Json] = [*missing_required(self._columns, values)]
        owner: Resources | None = None
        if values or missing:
            owner = Resources()
            with owner.scope.open():
                tables = figure.filtered_tables(values)
        else:
            tables = figure.tables
        pyramid = None
        if self._lod:
            if self._lod_configs is None and owner is not None:
                reference = LodPyramid(figure._spec, figure.tables)
                self._lod_configs = dict(reference.configs)
                reference.close()
            pyramid = LodPyramid(figure._spec, tables, self._lod_configs)
            self._lod_configs = dict(pyramid.configs)
        marks_owner = Resources()
        with marks_owner.scope.open():
            marks = pyramid.initial() if pyramid else tables["marks"]
        built = ConnectionTables(
            marks,
            pyramid.keys if pyramid else tables["keys"],
            missing,
            owner,
            pyramid,
            marks_owner,
        )
        return built, pyramid.spec if pyramid else figure.spec

    def _rebuild(self) -> None:
        """Replace both exported tables when the effective filter values changed."""
        values = {**self._client_values, **self._view_values}
        if json.dumps(values, sort_keys=True) == self._signature:
            return
        previous = self._tables
        try:
            tables, _ = self._build()
        except (SonarError, DHError) as error:
            self._signature = None
            self._send({"type": "FILTER_ERROR", "message": str(error)})
            return
        self._tables = tables
        self._revision += 1
        self._connection.on_data(
            _encode(
                {
                    "type": "TABLES",
                    "revision": self._revision,
                    "missing": tables.missing,
                }
            ),
            [tables.marks, tables.keys],
        )
        if previous is not None:
            previous.close()

    def _send(self, message: Mapping[str, Json]) -> None:
        """Send one control message without exports."""
        self._connection.on_data(_encode(message), [])

    def send_view_action(self, message: dict[str, Json]) -> None:
        """Forward a view-controller action, ordered after FIGURE."""
        with self._lock:
            if self._figure is not None:
                self._send(message)

    def set_view_filters(self, values: Mapping[str, Json]) -> None:
        """Apply new view-controller filter values to this connection."""
        with self._lock:
            if self._figure is None:
                return
            self._view_values = dict(values)
            if self._tables is not None:
                self._rebuild()

    def on_data(self, payload: bytes, references: list[object]) -> None:
        """Dispatch one bounded client message: events, LOD views, filters, view changes."""
        self._require()
        if references or len(payload) > 65536:
            raise SonarError(
                "INVALID_MESSAGE", "Events cannot carry exports or exceed 64 KiB"
            )
        message = json.loads(bytes(payload))
        kind = message.get("type") if isinstance(message, dict) else None
        if kind == "LOD_VIEW":
            with self._lock:
                self._lod_view(message)
        elif kind == "FILTER":
            with self._lock:
                self._filter(message)
        elif kind == "VIEW_CHANGE":
            if self._view is not None and self._client_id is not None:
                self._view._changed(self._client_id, message)
        elif kind == "EVENT":
            self._event(message)
        else:
            raise SonarError("UNSUPPORTED_MESSAGE", "Expected an EVENT")

    def _filter(self, message: dict[str, Json]) -> None:
        """Validate the client's complete filter values and rebuild if they changed."""
        try:
            values = parse_filter_values(self._columns, message.get("filters"))
        except SonarError as error:
            self._send({"type": "FILTER_ERROR", "message": str(error)})
            return
        self._client_values = values
        self._rebuild()

    def _event(self, message: dict[str, Json]) -> None:
        """Run one interaction callback and optionally acknowledge it."""
        figure = self._require()
        name, layer, request = (
            message.get("name"),
            message.get("layer"),
            message.get("request"),
        )
        data = message.get("payload")
        if (
            not isinstance(name, str)
            or name not in EVENTS
            or type(layer) is not int
            or type(request) is not int
            or (data is not None and not isinstance(data, dict))
        ):
            raise SonarError("INVALID_MESSAGE", "Malformed interaction event")
        if layer not in figure._bindings:
            raise SonarError("INVALID_MESSAGE", "Unknown interaction layer")
        handlers = figure._handlers.get(layer)
        accepted = handlers.dispatch(name, data) if handlers is not None else True
        if request:
            self._send(
                {"type": "EVENT_RESULT", "request": request, "accepted": accepted}
            )

    def _lod_view(self, message: dict[str, Json]) -> None:
        """Return one viewport marks export; table updates themselves remain engine-native."""
        request = message.get("request")
        tables = self._tables
        pyramid = tables.pyramid if tables is not None else None
        if tables is None or pyramid is None or type(request) is not int or request < 1:
            raise SonarError("INVALID_LOD_VIEW", "No pyramid or invalid request id")
        owner = Resources()
        try:
            with owner.scope.open():
                marks = pyramid.select(message.get("layers"))
            self._connection.on_data(
                _encode({"type": "LOD_MARKS", "request": request}), [marks]
            )
        except SonarError as error:
            owner.close()
            self._send({"type": "LOD_ERROR", "request": request, "message": str(error)})
            return
        tables.marks_owner.close()
        tables.marks_owner = owner

    def on_close(self) -> None:
        """Release only this connection's references, never a shared figure."""
        with self._lock:
            self._figure = None
            if self._view is not None and self._client_id is not None:
                self._view._disconnect(self._client_id)
            if self._tables is not None:
                self._tables.close()
                self._tables = None
