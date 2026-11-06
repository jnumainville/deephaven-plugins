from pathlib import Path

from deephaven_server import Server

if Server.instance is None:
    Server(jvm_args=["-Xmx1g"])

# Test the worktree even when a previous Sonar wheel is installed.
import deephaven.plot

deephaven.plot.__path__.insert(
    0, str(Path(__file__).resolve().parents[1] / "src/deephaven/plot")
)
