"""Register Sonar's bounded widget stream and packaged JavaScript plugin."""

from __future__ import annotations

from deephaven.plugin import Callback, Registration
from deephaven.plugin.object_type import BidirectionalObjectType, MessageStream
from deephaven.plugin.utilities import DheSafeCallbackWrapper, create_js_plugin

from .connection import FigureConnection
from .figure import Figure
from .view import View

NAME = "deephaven.plot.sonar.Figure"


class FigureType(BidirectionalObjectType):
    """Send one initial spec with exactly two tables and retain a widget stream."""

    @property
    def name(self) -> str:
        """Identify Sonar figures to the server's object exporter."""
        return NAME

    def is_type(self, obj: object) -> bool:
        """Accept Sonar figures and the view controllers that wrap them."""
        return isinstance(obj, (Figure, View))

    def create_client_connection(
        self, obj: object, connection: MessageStream
    ) -> MessageStream:
        """Push the complete initial figure without a client retrieval round trip."""
        if isinstance(obj, View):
            stream = FigureConnection(obj.figure, connection, obj)
        elif isinstance(obj, Figure):
            stream = FigureConnection(obj, connection)
        else:
            raise TypeError("Expected a Sonar Figure or View")
        stream.open()
        return stream


class SonarRegistration(Registration):
    """Register the figure stream and the packaged model-only widget plugin."""

    @classmethod
    def register_into(cls, callback: Callback) -> None:
        """Install object and JS plugins through the Core/Core+ compatible wrapper."""
        callback = DheSafeCallbackWrapper(callback)
        callback.register(FigureType)
        callback.register(create_js_plugin("deephaven.plot.sonar", "_js"))
