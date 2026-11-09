"""Register Sonar's bounded widget stream and packaged JavaScript plugin."""

from __future__ import annotations

import json
from deephaven.plugin import Callback, Registration
from deephaven.plugin.object_type import BidirectionalObjectType, MessageStream
from deephaven.plugin.utilities import DheSafeCallbackWrapper, create_js_plugin

from .errors import SonarError
from .figure import Figure
from .interactions import EVENTS
from .lod import algorithm
from .lod_runtime import LodPyramid
from .sources import Resources

NAME = "deephaven.plot.sonar.Figure"


class FigureConnection(MessageStream):
    """Keep one client's stream alive without owning the shared figure's lifetime."""

    def __init__(
        self,
        figure: Figure,
        connection: MessageStream,
        pyramid: LodPyramid | None = None,
    ) -> None:
        """Retain this connection's figure until the client disconnects."""
        self._figure: Figure | None = figure
        self._connection = connection
        self._pyramid = pyramid
        self._view_resources: Resources | None = None

    def on_data(self, payload: bytes, references: list[object]) -> None:
        """Dispatch bounded interaction callbacks without accepting live-spec commands."""
        if self._figure is None:
            raise SonarError("CONNECTION_CLOSED", "The Sonar stream is closed")
        if references or len(payload) > 65536:
            raise SonarError(
                "INVALID_MESSAGE", "Events cannot carry exports or exceed 64 KiB"
            )
        message = json.loads(bytes(payload))
        if isinstance(message, dict) and message.get("type") == "LOD_VIEW":
            self._view(message)
            return
        if not isinstance(message, dict) or message.get("type") != "EVENT":
            raise SonarError("UNSUPPORTED_MESSAGE", "Expected an EVENT")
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
        if layer not in self._figure._bindings:
            raise SonarError("INVALID_MESSAGE", "Unknown interaction layer")
        handlers = self._figure._handlers.get(layer)
        accepted = handlers.dispatch(name, data) if handlers is not None else True
        if request:
            self._connection.on_data(
                json.dumps(
                    {
                        "type": "EVENT_RESULT",
                        "request": request,
                        "accepted": accepted,
                    }
                ).encode("utf-8"),
                [],
            )

    def _view(self, message: dict[str, object]) -> None:
        """Return one filtered marks export; table updates themselves remain engine-native."""
        request = message.get("request")
        if self._pyramid is None or type(request) is not int or request < 1:
            raise SonarError("INVALID_LOD_VIEW", "No pyramid or invalid request id")
        owner = Resources()
        try:
            with owner.scope.open():
                marks = self._pyramid.select(message.get("layers"))
            self._connection.on_data(
                json.dumps({"type": "LOD_MARKS", "request": request}).encode(),
                [marks],
            )
        except SonarError as error:
            owner.close()
            self._connection.on_data(
                json.dumps(
                    {"type": "LOD_ERROR", "request": request, "message": str(error)}
                ).encode(),
                [],
            )
            return
        if self._view_resources is not None:
            self._view_resources.close()
        self._view_resources = owner

    def on_close(self) -> None:
        """Release only this connection's reference, never close a shared figure."""
        self._figure = None
        if self._view_resources is not None:
            self._view_resources.close()
        if self._pyramid is not None:
            self._pyramid.close()


class FigureType(BidirectionalObjectType):
    """Send one initial spec with exactly two tables and retain a widget stream."""

    @property
    def name(self) -> str:
        """Identify Sonar figures to the server's object exporter."""
        return NAME

    def is_type(self, obj: object) -> bool:
        """Accept only Sonar figure instances for this serializer."""
        return isinstance(obj, Figure)

    def create_client_connection(
        self, obj: object, connection: MessageStream
    ) -> MessageStream:
        """Push the complete initial figure without a client retrieval round trip."""
        if not isinstance(obj, Figure):
            raise TypeError("Expected a Sonar Figure")
        tables = obj.tables
        pyramid = (
            LodPyramid(obj._spec, tables)
            if any(algorithm(layer) is not None for layer in obj._spec.layers)
            else None
        )
        owner = Resources()
        with owner.scope.open():
            marks = pyramid.initial() if pyramid else tables["marks"]
        payload = json.dumps(
            {
                "type": "FIGURE",
                "spec": pyramid.spec if pyramid else obj.spec,
                "tables": {"marks": 0, "keys": 1},
            },
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
        connection.on_data(
            payload, [marks, pyramid.keys if pyramid else tables["keys"]]
        )
        stream = FigureConnection(obj, connection, pyramid)
        stream._view_resources = owner
        return stream


class SonarRegistration(Registration):
    """Register the figure stream and the packaged model-only widget plugin."""

    @classmethod
    def register_into(cls, callback: Callback) -> None:
        """Install object and JS plugins through the Core/Core+ compatible wrapper."""
        callback = DheSafeCallbackWrapper(callback)
        callback.register(FigureType)
        callback.register(create_js_plugin("deephaven.plot.sonar", "_js"))
