---
name: sonar-development
description: 'Use when implementing, reviewing, refactoring, testing, or planning Sonar, the deephaven.plot.sonar plotting plugin. Captures its readability-first code standards, concise function and dataclass documentation, bounded ticking-table transport, extensible plotting architecture, and verification requirements.'
---

# Sonar Development

## Primary priority: humans must understand the code

Sonar will have substantial AI-generated code. Optimize for a human reading,
reviewing, debugging, and extending it, not for how quickly an agent can write it.
Correctness and performance remain essential; neither excuses opaque structure.

- Make the overall structure obvious before making individual expressions short.
  A reader should be able to follow construction, normalization, validation,
  transport, and rendering without reverse-engineering hidden conventions.
- Give each module and function a clear role. Prefer a small number of explicit
  stages with named inputs and outputs over a framework of generic machinery.
- Use descriptive domain names, straightforward control flow, and concrete types.
  Avoid clever expressions, dense comprehensions, unnecessary dynamic dispatch,
  hidden mutation, and wrappers that only obscure the operation underneath.
- Keep figure construction especially readable: short dx-like constructors,
  explicit channel mappings, fluent immutable updates, and clear composition.
  An advanced escape hatch must not make the common case harder to understand.
- Reuse genuine shared mechanisms, but do not introduce abstractions merely to
  eliminate a few readable lines. Do not scatter one logical operation across
  many tiny helpers.
- Prefer declarative registries and generated repetitive APIs where they make
  the source of truth clearer. Generated signatures and docs must remain useful
  to humans, type checkers, and agents.
- Every function needs a concise docstring explaining what it does and how it
  fits into the system. Include private helpers, nested functions, dunders,
  tests, and generators. Document public parameters and contracts when needed.
- Every dataclass needs a concise class docstring explaining what it represents
  and its role in the pipeline. Add field explanations where meaning, units,
  identity, null handling, or ownership would otherwise be ambiguous.
- Use inline comments sparingly to explain non-obvious reasons or invariants,
  not to narrate self-explanatory statements.
- Prefer small, coherent modules. Respect existing complexity and module-size
  checks; do not satisfy them by fragmenting code into meaningless indirection.

## User-established product and architecture requirements

Read the relevant part of the [stacked plan](../../../plans/sonar.md) and the
[current package README](../../../plugins/sonar/README.md) before changing behavior.
The plan describes long-term intent, not proof that a feature exists today.

### Deephaven-native, bounded ticking transport

- Keep client subscriptions bounded per figure: one widget stream and exactly
  two subscribed data tables, `marks` and `keys`. The planned input `state` table
  is separate. PR 2 pushes the initial spec and two references over the widget
  stream. A filtered-source swap may briefly retain old and new marks handles
  until the replacement snapshot arrives; steady-state subscriptions remain two.
- Never introduce one client subscription per layer, trace, pane, group, or LOD.
  Internal engine tables may be numerous; merge at the transport boundary.
- Optimize for ticking deltas, stable semantic row identities, and incremental
  updates, not repeated figure reconstruction or full-table resends.
  The MVP JS API adapter must reconcile all physical row keys because its public
  events omit native shifts. Preserve correctness and disclose that O(n) scan;
  do not call it delta-only ingestion or hide it behind arena-only benchmarks.
- Keep per-tick data work inside the Deephaven engine, not Python row callbacks
  or Python table listeners. Minimize control-message round trips.
- Keep trace/group metadata efficiently addressable. Preserve typed tuple keys,
  collision detection, exact int64/time transport, explicit null semantics, and
  shared group identities across layers.
- Make resource ownership explicit. A disconnected client must not close a
  figure shared by others; composed/imported figures retain source lifetimes.
- Accept Deephaven tables and supported table-convertible inputs through existing
  adapters, including pandas, Arrow, NumPy, and partitioned sources.

### Full vision without arbitrary structural limits

- MVP comes first; advanced and optional extreme-performance work builds on the
  same stack. Do not create a throwaway MVP architecture or implement the entire
  future roadmap as part of a small current task.
- Aim for equivalent plotting outcomes across general and specialist libraries,
  not literal API compatibility. Long-term scope includes maps and custom marks.
- Preserve arbitrary nested composition, overlays, broadcasting, and named
  cartesian axes on any side. Avoid fixed pane, layer, channel, or axis caps.
- Reject structural restrictions justified only by implementation convenience.
  Distinguish real backend/resource limits from arbitrary public-API limits.
- Keep marks, channels, coordinates, transforms, layouts, and styling extensible.
  All styling channels should eventually support consistent mapping, sequences,
  scales, defaults, and more flexible runtime group rules, not only exact `by`
  value dictionaries that require chart reconstruction.
- Preserve a simple shortcut API plus explicit generic construction and spec
  escape hatches. Keep a versioned, language-neutral serialization contract so
  another producer can target it without depending on Python internals.
- Account for calendars, LOD as well as downsampling, rich interactions,
  CSS-based customization, and selectively disabled interactivity/overhead.
  Preserve room for Deephaven-native state, selection, events, and replay.

### Performance and agent verification are measured features

- Target top-tier GPU plotting performance; do not claim parity with commercial
  or open-source competitors without measurements on comparable workloads.
- Keep the benchmark harness in the stack. Measure ticking ingestion, frame
  cost, first paint, memory, interaction latency, and regression thresholds as
  relevant to the change. Small static demos are not evidence of delta speed.
- Plan for Plotly-level interaction or better without forcing its overhead on
  plots that disable those capabilities.
- Make charts inspectable and testable by agents: schemas, diagnostics, sampling,
  estimates, deterministic outputs, and headless/rendering hooks are explicit
  roadmap features. Do not substitute structural tests for visual verification
  when the requirement is visual, or claim unimplemented agent hooks exist.

## Workflow

1. Identify the current stacked PR and its exact acceptance criteria. Separate
   implemented behavior from metadata reserved for later PRs.
2. Read the directly affected path and prior art. Sketch the data/control flow
   mentally; if the change makes that flow harder to explain, simplify it.
3. Implement a coherent, typed change with explicit validation and errors.
   Preserve existing behavior and the transport/ownership invariants above.
4. Update affected docstrings, dataclass documentation, and directly related docs.
   Edit registries/dataclasses rather than hand-editing generated outputs.
5. Validate the actual requirement using the smallest relevant tests and checks.
   Use repository testing/build skills rather than inventing parallel tooling.
   For Python, activate the repository venv first; Python 3.10 is the minimum.
6. When generated contracts or constructors change, run
   `python tools/gen_charts.py --check` after regeneration. Run the relevant tox
   tests, strict typing, and lint checks; preserve documentation enforcement.
7. Review as a human reader: can someone identify each stage, its inputs/outputs,
   identities, units, ownership, and error paths without tracing clever magic?
   Simplify any unnecessary indirection before finishing.
8. Report measured results and remaining scope honestly. Update estimates when
   evidence disproves them; do not silently weaken acceptance criteria or assert
   rendering/performance results before those surfaces exist and are tested.
