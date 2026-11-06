"""Server-only registration; JS assets and the message stream arrive in PR 2."""

from __future__ import annotations

import json

from deephaven.plugin import Callback, Registration
from deephaven.plugin.object_type import Exporter, FetchOnlyObjectType

from .figure import Figure

NAME = "deephaven.plot.sonar.Figure"


class FigureType(FetchOnlyObjectType):
    """Serialize a spec and precisely two table references."""

    @property
    def name(self) -> str:
        """Identify Sonar figures to the server's object exporter."""
        return NAME

    def is_type(self, obj: object) -> bool:
        """Accept only Sonar figure instances for this serializer."""
        return isinstance(obj, Figure)

    def to_bytes(self, exporter: Exporter, obj: object) -> bytes:
        """Serialize a validated spec and export exactly two table references."""
        if not isinstance(obj, Figure):
            raise TypeError("Expected a Sonar Figure")
        tables = obj.tables
        references = {
            name: exporter.reference(tables[name]).index for name in ("marks", "keys")
        }
        return json.dumps(
            {"spec": obj.spec, "tables": references},
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")


class SonarRegistration(Registration):
    """Register the Python object type without advertising a nonexistent renderer."""

    @classmethod
    def register_into(cls, callback: Callback) -> None:
        """Install the fetch-only figure serializer in the plugin registry."""
        callback.register(FigureType)
