"""Serve deterministic, engine-generated Sonar benchmark figures on loopback."""

from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path
from threading import Event
from typing import TYPE_CHECKING
from importlib.metadata import version

if TYPE_CHECKING:
    from deephaven.table import Table
    from deephaven.plot.sonar import Figure


def parse_args() -> argparse.Namespace:
    """Validate benchmark workload controls before starting the embedded engine."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario",
        choices=[
            "line_by",
            "scatter_1m",
            "append_only",
            "churn",
            "ohlc_stream",
            "heatmap_tick",
            "histogram_tick",
            "bar_tick",
            "styling_tick",
            "group_style_tick",
            "hover_legend",
            "layout_tick",
            "annotation_tick",
            "streaming_tick",
            "calendar_tick",
            "zoom_lod",
        ],
        default="line_by",
    )
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--groups", type=int)
    parser.add_argument("--rate", type=int)
    parser.add_argument("--port", type=int, default=10025)
    parser.add_argument("--heap", default="2g")
    parser.add_argument("--max-raw-rows", type=int, default=100_000)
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
    if not re.fullmatch(r"[1-9][0-9]*[mg]", args.heap) or args.max_raw_rows < 1:
        parser.error(
            "heap must be a positive m/g size and max-raw-rows must be positive"
        )
    return args


def build_figure(args: argparse.Namespace) -> Figure:
    """Build raw grouped marks; rolling scenarios bound both source and output size."""
    from deephaven import agg, empty_table, merge, time_table
    import deephaven.plot.sonar as sn

    seed = empty_table(args.rows).update("RowId = ii")
    source = seed
    if args.rate:
        batch = args.rate // 10
        clock = time_table("PT0.1S").update("Batch = ii")
        clock = (
            clock
            if args.scenario == "append_only"
            else clock.tail((args.rows + batch - 1) // batch)
        )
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
    if args.scenario == "ohlc_stream":
        source = source.update(
            [
                "Open=Y",
                "Close=Y + 0.2 * sin(X * 11.0)",
                "High=Math.max(Open, Close) + 0.3",
                "Low=Math.min(Open, Close) - 0.3",
            ]
        )
        return sn.candlestick(
            source,
            x="X",
            open="Open",
            high="High",
            low="Low",
            close="Close",
            by="Trace",
            row_id="RowId",
        )
    if args.scenario == "heatmap_tick":
        source = source.update(
            [
                "CellX=(double)(RowId % 100)",
                "CellY=(double)((RowId / 100) % 100)",
            ]
        )
        return sn.heatmap(source, x="CellX", y="CellY", color="Y", agg="avg")
    if args.scenario == "histogram_tick":
        return sn.histogram(
            source, x="Y", by="Trace", bins=100, range=[-2, args.groups * 3.0 + 2]
        )
    if args.scenario == "bar_tick":
        source = source.update(
            f"Category=java.lang.String.valueOf((RowId / {args.groups}) % 20)"
        )
        return sn.bar(
            source, x="Category", y="Y", by="Trace", barmode="relative", row_id="RowId"
        )
    if args.scenario == "styling_tick":
        source = source.update(["Magnitude=abs(Y)", "Alpha=0.25 + 0.75*abs(sin(X))"])
        return sn.scatter(
            source,
            x="X",
            y="Y",
            by="Trace",
            color="Y",
            size="Magnitude",
            opacity="Alpha",
            opacity_map="identity",
            color_scale="plasma",
            size_range=[2, 8],
            row_id="RowId",
        )
    if args.scenario == "group_style_tick":
        mapping = (
            source.agg_by(agg.max_("Latest=RowId"), by="Trace")
            .update(
                [
                    f"Step=Latest / {args.groups}L",
                    "color=Step % 2 == 0 ? `tomato` : `royalblue`",
                    "size=3.0 + Step % 4",
                    "opacity=Step % 2 == 0 ? 0.6 : 1.0",
                ]
            )
            .view(["Trace", "color", "size", "opacity"])
        )
        return sn.scatter(
            source,
            "X",
            "Y",
            by="Trace",
            row_id="RowId",
            style_map=mapping,
            by_style=["color", "symbol"],
        )
    return _interactive_figure(source, args)


def _interactive_figure(source: Table, args: argparse.Namespace) -> Figure:
    """Build raw-mark interaction and recursive-layout benchmark workloads."""
    import deephaven.plot.sonar as sn

    if args.scenario == "calendar_tick":
        return _calendar_figure(source, args.groups)
    if args.scenario == "streaming_tick":
        source = source.update(
            "Timestamp=epochNanosToInstant(1700000000000000001L + (long)(X * 1000000000L))"
        )
        return sn.line(
            source,
            "Timestamp",
            "Y",
            by="Trace",
            row_id="RowId",
            x_axis=sn.axis(
                follow=True,
                window="PT0.5S",
                range_buttons=["PT0.1S", "PT0.5S", "PT1S", "all"],
            ),
            y_axis=sn.axis(autorange="expand"),
        ) + sn.hline(100)
    if args.scenario == "annotation_tick":
        source = source.update(
            [
                "Kind=RowId % 1000 == 0 ? `band` : RowId % 1000 == 1 ? `hline` : "
                "RowId % 1000 == 2 ? `vline` : RowId % 1000 == 3 ? `rect` : "
                "RowId % 20 == 0 ? `text` : `marker`",
                "X2=X+0.01",
                "Y2=Y+0.15",
                "Text=`Trace ` + Trace",
            ]
        )
        return sn.annotations(
            source,
            kind="Kind",
            x="X",
            x2="X2",
            y="Y",
            y2="Y2",
            text="Text",
            by="Trace",
            row_id="RowId",
            size=2,
            opacity=0.6,
        ) + sn.hline(100, color="tomato")
    if args.scenario == "hover_legend":
        return sn.line(
            source,
            "X",
            "Y",
            by="Trace",
            row_id="RowId",
            hover="x_unified",
            hover_data=["RowId"],
            legend_stats=["last", "count"],
            crosshair=True,
            last_value_labels=True,
        )
    if args.scenario == "layout_tick":
        line = sn.line(source, "X", "Y", by="Trace", row_id="RowId", hover="x_unified")
        points = sn.scatter(source, "X", "Y", by="Trace", row_id="RowId", size=2)
        area = sn.area(source, "X", "Y", by="Trace", row_id="RowId")
        overlay = line.update_layers(color="tomato") + points
        return sn.stack((line | points) / overlay, area, heights=[3, 1])
    constructor = sn.scatter if args.scenario == "scatter_1m" else sn.line
    return constructor(
        source,
        x="X",
        y="Y",
        by="Trace",
        row_id="RowId",
        downsample="m4" if args.scenario == "zoom_lod" else False,
        max_raw_rows=args.max_raw_rows,
    )


def _calendar_figure(source: Table, groups: int) -> Figure:
    """Simulate trading-minute events across core-defined sessions and weekends."""
    from deephaven.calendar import add_calendar, calendar
    from deephaven.time import to_j_local_date
    import deephaven.plot.sonar as sn

    add_calendar(
        str(Path(__file__).resolve().parents[1] / "test/resources/sonar.calendar")
    )
    __sn_cal = calendar("SONAR_TEST")
    __sn_dates = __sn_cal.businessDates(
        to_j_local_date("2024-03-08"), __sn_cal.lastValidDate()
    )
    source = source.update(
        [
            f"Sample=java.lang.Math.floorDiv(RowId, {groups}L) * 60L",
            "Day=__sn_dates[(int)(Sample / 19800L)]",
            "Second=Sample % 19800L",
            "Timestamp=Day.atTime(9,30).atZone(__sn_cal.timeZone()).toInstant()"
            ".plusSeconds(Second + (Second >= 9000L ? 3600L : 0L))",
        ]
    )
    return sn.line(
        source,
        "Timestamp",
        "Y",
        by="Trace",
        row_id="RowId",
        x_axis=sn.axis(
            calendar="SONAR_TEST",
            session_shading=True,
            follow=True,
            window="PT1H",
            range_buttons=["PT1H", "PT4H", "all"],
        ),
    )


if __name__ == "__main__":
    from deephaven_server import Server

    options = parse_args()
    server = Server(
        host="127.0.0.1",
        port=options.port,
        jvm_args=[
            f"-Xmx{options.heap}",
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
