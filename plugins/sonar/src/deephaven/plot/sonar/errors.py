"""Stable, machine-readable construction errors."""

from __future__ import annotations

from typing import Union

Json = Union[None, bool, int, float, str, list["Json"], dict[str, "Json"]]


class SonarError(ValueError):
    """A construction error with a stable code and structured context."""

    def __init__(self, code: str, message: str, **context: Json) -> None:
        """Attach a stable error code and JSON context to a readable failure."""
        self.code = code
        self.context = context
        super().__init__(f"{code}: {message}")
