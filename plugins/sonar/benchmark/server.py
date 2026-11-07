"""Serve deterministic, engine-generated Sonar benchmark figures on loopback."""

from __future__ import annotations

import argparse
import json
import time
from threading import Event
from typing import TYPE_CHECKING
from importlib.metadata import version

if TYPE_CHECKING:
    from deephaven.plot.sonar import Figure


def parse_args() -> argparse.Namespace:
    """Validate benchmark workload controls before starting the embedded engine."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario",
        choices=["line_by", "scatter_1m", "append_only", "churn"],
        default="line_by",
    )
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--groups", type=int)
    parser.add_argument("--rate", type=int)
    parser.add_argument("--port", type=int, default=10025)
    args = parser.parse_args()
    if args.groups is None:
        args.groups = 1 if args.scenario == "scatter_1m" else 20
    if args.rate is None:
        args.rate = 0 if args.scenario == "scatter_1m" else 10_000
    if args.rows < 1 or args.groups < 1 or args.rate < 0:
        parser.error("rows/groups must be positive and rate must be nonnegative")
    if args.rate and args.rate % 10:
        parser.error("rate must be divisible by 10 (100 ms engine batches)")
    if not 1 <= args.port <= 65535:
        parser.error("port must be between 1 and 65535")
    return args


def build_figure(args: argparse.Namespace) -> Figure:
    """Build raw grouped marks; rolling scenarios bound both source and output size."""
    from deephaven import empty_table, merge, time_table
    import deephaven.plot.sonar as sn

    seed = empty_table(args.rows).update("RowId = ii")
    source = seed
    if args.rate:
        batch = args.rate // 10
        clock = time_table("PT0.1S").update("Batch = ii")
        if args.scenario != "append_only":
            clock = clock.tail((args.rows + batch - 1) // batch)
        offsets = empty_table(batch).update("Offset = ii")
        live = clock.join(offsets).view(
            f"RowId = {args.rows}L + Batch * {batch}L + Offset"
        )
        source = merge([seed, live])
        if args.scenario != "append_only":
            source = source.tail(args.rows)
    source = source.update(
        [
            f"Trace = (int)(RowId % {args.groups})",
            f"X = (RowId / {args.groups}L) * 0.001",
            "Y = Trace * 3.0 + sin(X * (1.0 + Trace * 0.025)) + 0.15 * sin(X * 17.0)",
        ]
    )
    constructor = sn.scatter if args.scenario == "scatter_1m" else sn.line
    return constructor(source, x="X", y="Y", by="Trace", row_id="RowId")


if __name__ == "__main__":
    from deephaven_server import Server

    options = parse_args()
    server = Server(
        host="127.0.0.1",
        port=options.port,
        jvm_args=[
            "-Xmx2g",
            "-DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler",
            "-DPeriodicUpdateGraph.targetCycleDurationMillis=100",
        ],
    )
    server.start()
    setup_started = time.perf_counter()
    benchmark_figure = build_figure(options)
    print(
        "SONAR_BENCHMARK_READY "
        + json.dumps(
            {
                **vars(options),
                "setup_ms": (time.perf_counter() - setup_started) * 1000,
                "server_version": version("deephaven-server"),
                "plugin_version": version("deephaven-plugin-sonar"),
                "engine_cycle_ms": 100,
            }
        ),
        flush=True,
    )
    Event().wait()
