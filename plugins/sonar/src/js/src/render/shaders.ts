import { STYLE_SHADER } from './styleShader';

/** Vertex-pulled quads preserve raw integer words until after origin subtraction. */
export const MARK_SHADER = /* wgsl */ `
struct Axis {
  origin: vec2<u32>,
  floatOrigin: vec2<f32>,
  range: vec2<f32>,
  logarithmic: u32,
  fraction: f32,
}
struct Frame {
  x: Axis, y: Axis,
  viewport: vec2<f32>, width: f32, radius: f32,
  color: vec4<f32>,
  xType: u32, yType: u32, kind: u32, shape: u32,
  cell: vec2<f32>, groups: f32, groupIndex: f32,
  x2Type: u32, y2Type: u32, hasX2: u32, hasY2: u32,
  horizontal: u32, primitives: u32, dashDot: u32, explicitColor: u32,
  colorRange: vec4<f32>,
  colorType: u32, colorEnabled: u32, openType: u32, closeType: u32,
  capacity: u32, start: u32, count: u32, unused2: u32,
  negativeColor: vec4<f32>,
  stylesEnabled: u32, rampOffset: u32, rampCount: u32, symbol: u32,
  colorDomain: vec2<f32>, pixelRatio: f32, symbolOffset: u32,
  sizeScale: vec4<f32>, opacityScale: vec4<f32>,
  opacity: f32, dashOn: f32, dashOff: f32, styleOverrides: u32,
  textOffset: u32, gradientOffset: u32, gradientCount: u32, gradientDirection: u32,
}
struct RowStyle { color: vec4<f32>, values: vec4<f32> }
@group(0) @binding(0) var<storage, read> xs: array<vec2<u32>>;
@group(0) @binding(1) var<storage, read> ys: array<vec2<u32>>;
@group(0) @binding(2) var<storage, read> indices: array<vec2<u32>>;
@group(0) @binding(3) var<uniform> frame: Frame;
@group(0) @binding(4) var<storage, read> xEnds: array<vec2<u32>>;
@group(0) @binding(5) var<storage, read> yEnds: array<vec2<u32>>;
@group(0) @binding(6) var<storage, read> opens: array<vec2<u32>>;
@group(0) @binding(7) var<storage, read> closes: array<vec2<u32>>;
@group(0) @binding(8) var<storage, read> rowStyles: array<RowStyle>;

struct Vertex {
  @builtin(position) position: vec4<f32>,
  @location(0) local: vec2<f32>,
  @location(1) @interpolate(flat) extent: vec2<f32>,
  @location(2) @interpolate(flat) valid: u32,
  @location(3) @interpolate(flat) solid: u32,
  @location(4) @interpolate(flat) color: vec4<f32>,
  @location(5) @interpolate(flat) slot: u32,
  @location(6) gradient: vec4<f32>,
}
${STYLE_SHADER}

// Signed 64-bit subtraction in words precedes all float conversion.
fn integerDelta(value: vec2<u32>, origin: vec2<u32>) -> f32 {
  let low = value.y - origin.y;
  let high = value.x - origin.x - select(0u, 1u, value.y < origin.y);
  let negative = bitcast<i32>(value.x) < bitcast<i32>(origin.x) ||
    (value.x == origin.x && value.y < origin.y);
  var magnitude = vec2<u32>(high, low);
  if negative {
    magnitude = vec2<u32>(~high + select(0u, 1u, low == 0u), 0u - low);
  }
  return (f32(magnitude.x) * 4294967296.0 + f32(magnitude.y)) *
    select(1.0, -1.0, negative);
}

fn shiftedCoordinate(value: vec2<u32>, kind: u32, axis: Axis, shift: f32) -> f32 {
  var delta = (bitcast<f32>(value.x) - axis.floatOrigin.x) +
    (bitcast<f32>(value.y) - axis.floatOrigin.y);
  if kind == 1u { delta = integerDelta(value, axis.origin) - axis.fraction; }
  delta += shift;
  if axis.logarithmic != 0u {
    let ratio = delta / (axis.floatOrigin.x + axis.floatOrigin.y);
    if ratio <= -1.0 { return 0.0; }
    // log1p avoids losing nearby values on a large positive log-scale origin.
    if abs(ratio) < 0.01 {
      delta = (ratio - ratio * ratio * 0.5 + ratio * ratio * ratio / 3.0) / log(10.0);
    } else { delta = log(1.0 + ratio) / log(10.0); }
  }
  return (delta - axis.range.x) / (axis.range.y - axis.range.x);
}

fn coordinate(value: vec2<u32>, kind: u32, axis: Axis) -> f32 {
  return shiftedCoordinate(value, kind, axis, 0.0);
}

fn validBaseline(value: vec2<u32>, kind: u32, axis: Axis) -> bool {
  return validValue(value, kind, axis) || (axis.logarithmic != 0u && all(value == vec2<u32>(0)));
}

fn validValue(value: vec2<u32>, kind: u32, axis: Axis) -> bool {
  if kind == 1u {
    if value.x == 0x80000000u && value.y == 0u { return false; }
    return axis.logarithmic == 0u || (bitcast<i32>(value.x) >= 0 &&
      (value.x != 0u || value.y != 0u));
  }
  let number = bitcast<f32>(value.x) + bitcast<f32>(value.y);
  return abs(number) <= 3.402823e38 &&
    (axis.logarithmic == 0u || number > 0.0);
}

fn position(slot: u32) -> vec2<f32> {
  return vec2<f32>(coordinate(xs[slot], frame.xType, frame.x),
    1.0 - coordinate(ys[slot], frame.yType, frame.y)) * frame.viewport;
}

fn yPosition(value: vec2<u32>, kind: u32) -> f32 {
  return (1.0 - coordinate(value, kind, frame.y)) * frame.viewport.y;
}

fn yBaseline(value: vec2<u32>, kind: u32) -> f32 {
  if frame.y.logarithmic != 0u && all(value == vec2<u32>(0)) { return frame.viewport.y; }
  return yPosition(value, kind);
}

fn curve(a: vec2<f32>, b: vec2<f32>, c: vec2<f32>, d: vec2<f32>, t: f32) -> vec2<f32> {
  return 0.5 * (2.0 * b + (-a + c) * t +
    (2.0 * a - 5.0 * b + 4.0 * c - d) * t * t +
    (-a + 3.0 * b - 3.0 * c + d) * t * t * t);
}

fn pathPoint(a: vec2<f32>, b: vec2<f32>, index: u32, piece: u32) -> vec2<f32> {
  let t = f32(piece) / f32(frame.primitives);
  if frame.shape == 1u {
    if piece == 0u { return a; }
    if piece == 1u { return vec2<f32>(b.x, a.y); }
    return b;
  }
  if frame.shape == 2u {
    if piece == 0u { return a; }
    if piece == 1u { return vec2<f32>(a.x, b.y); }
    return b;
  }
  if frame.shape == 3u {
    if piece == 0u { return a; }
    if piece == 1u { return vec2<f32>((a.x + b.x) * 0.5, a.y); }
    if piece == 2u { return vec2<f32>((a.x + b.x) * 0.5, b.y); }
    return b;
  }
  if frame.shape == 4u {
    let logical = (index + frame.capacity - frame.start) % frame.capacity;
    var previous = a;
    var next = b;
    if logical > 0u {
      let slot = indices[(index + frame.capacity - 1u) % frame.capacity].x;
      if validValue(xs[slot], frame.xType, frame.x) &&
        validValue(ys[slot], frame.yType, frame.y) { previous = position(slot); }
    }
    if logical + 1u < frame.count {
      let slot = indices[(index + 1u) % frame.capacity].y;
      if validValue(xs[slot], frame.xType, frame.x) &&
        validValue(ys[slot], frame.yType, frame.y) { next = position(slot); }
    }
    return curve(previous, a, b, next, t);
  }
  return mix(a, b, t);
}

@vertex fn vertex(@builtin(vertex_index) vertexId: u32,
  @builtin(instance_index) instance: u32) -> Vertex {
  let corners = array<vec2<f32>, 4>(
    vec2<f32>(-1, -1), vec2<f32>(1, -1), vec2<f32>(-1, 1),
    vec2<f32>(1, 1));
  let corner = corners[vertexId];
  let index = instance / frame.primitives;
  let piece = instance % frame.primitives;
  let pair = indices[index];
  var start = position(pair.x);
  var end = position(pair.y);
  var valid = validValue(xs[pair.x], frame.xType, frame.x) &&
    validValue(ys[pair.x], frame.yType, frame.y) &&
    validValue(xs[pair.y], frame.xType, frame.x) &&
    validValue(ys[pair.y], frame.yType, frame.y);
  var output: Vertex;
  output.slot = pair.x + 1u;
  output.color = rowColor(pair.x);
  output.color.a *= rowOpacity(pair.x);
  if frame.unused2 != 0u && (u32(rowStyles[pair.x].values.w) & 4u) != 0u {
    output.color.a *= 0.3;
  }
  let radius = rowRadius(pair.x);
  var solid = false;
  if frame.kind == 7u {
    valid = validValue(ys[pair.x], frame.yType, frame.y) &&
      validValue(yEnds[pair.x], frame.y2Type, frame.y);
    start = vec2<f32>(0, start.y);
    end = vec2<f32>(frame.viewport.x, yPosition(yEnds[pair.x], frame.y2Type));
    solid = true;
  }
  if frame.kind == 8u {
    let label = rowStyles[frame.textOffset + pair.x];
    valid = valid && label.color.x > 0.0 && label.color.y > 0.0;
    output.local = (corner + vec2<f32>(1)) * 0.5;
    let extent = label.color.xy * frame.pixelRatio;
    if all(start >= vec2<f32>(0)) && all(start <= frame.viewport) {
      let inset = min(extent * 0.5, frame.viewport * 0.5);
      start = clamp(start, inset, frame.viewport - inset);
    }
    let pixel = start + corner * extent * 0.5;
    output.position = vec4<f32>(pixel / frame.viewport * vec2<f32>(2, -2) +
      vec2<f32>(-1, 1), 0, 1);
    output.valid = select(0u, 1u, valid);
    output.solid = 0u;
    return output;
  }
  if frame.kind == 1u && radius <= 0.0 { valid = false; }
  if frame.kind == 0u || frame.kind == 3u {
    let a = start;
    let b = end;
    start = pathPoint(a, b, index, piece);
    end = pathPoint(a, b, index, piece + 1u);
    if frame.kind == 3u {
      valid = valid && validBaseline(yEnds[pair.x], frame.y2Type, frame.y) &&
        validBaseline(yEnds[pair.y], frame.y2Type, frame.y);
      let baselineA = yBaseline(yEnds[pair.x], frame.y2Type);
      let baselineB = yBaseline(yEnds[pair.y], frame.y2Type);
      let top = mix(start, end, (corner.x + 1.0) * 0.5);
      let fraction = clamp((top.x - a.x) / max(abs(b.x - a.x), 0.00001) *
        select(1.0, -1.0, b.x < a.x), 0.0, 1.0);
      let base = mix(baselineA, baselineB, fraction);
      let pixel = vec2<f32>(top.x, select(top.y, base, corner.y > 0.0));
      // Interpolate bounds, not the fraction, to avoid diagonal seams across area quads.
      output.gradient = vec4<f32>(top.x / frame.viewport.x, pixel.y, top.y, base);
      output.position = vec4<f32>(pixel / frame.viewport * vec2<f32>(2, -2) +
        vec2<f32>(-1, 1), 0, 1);
      output.valid = select(0u, 1u, valid);
      output.solid = 1u;
      return output;
    }
  }
  if frame.kind == 2u {
    if frame.hasX2 != 0u {
      valid = valid && validBaseline(xEnds[pair.x], frame.x2Type, frame.x);
      end.x = coordinate(xEnds[pair.x], frame.x2Type, frame.x) * frame.viewport.x;
    } else {
      let width = frame.cell.x * select(1.0, 0.8, frame.colorEnabled == 0u) / frame.groups;
      let offset = (frame.groupIndex + 0.5 - frame.groups * 0.5) * width;
      end.x = shiftedCoordinate(xs[pair.x], frame.xType, frame.x, offset + width * 0.5) * frame.viewport.x;
      start.x = shiftedCoordinate(xs[pair.x], frame.xType, frame.x, offset - width * 0.5) * frame.viewport.x;
    }
    if frame.hasY2 != 0u {
      valid = valid && validBaseline(yEnds[pair.x], frame.y2Type, frame.y);
      end.y = yBaseline(yEnds[pair.x], frame.y2Type);
    } else {
      end.y = (1.0 - shiftedCoordinate(ys[pair.x], frame.yType, frame.y, -frame.cell.y * 0.5 / frame.groups)) * frame.viewport.y;
      start.y = (1.0 - shiftedCoordinate(ys[pair.x], frame.yType, frame.y, frame.cell.y * 0.5 / frame.groups)) * frame.viewport.y;
    }
    if frame.horizontal != 0u {
      let height = frame.cell.y * 0.8 / frame.groups;
      let offset = (frame.groupIndex + 0.5 - frame.groups * 0.5) * height;
      end.y = (1.0 - shiftedCoordinate(ys[pair.x], frame.yType, frame.y, offset - height * 0.5)) * frame.viewport.y;
      start.y = (1.0 - shiftedCoordinate(ys[pair.x], frame.yType, frame.y, offset + height * 0.5)) * frame.viewport.y;
    }
    solid = true;
  }
  if frame.kind == 4u || frame.kind == 5u {
    valid = valid && validValue(yEnds[pair.x], frame.y2Type, frame.y) &&
      validValue(opens[pair.x], frame.openType, frame.y) &&
      validValue(closes[pair.x], frame.closeType, frame.y);
    let left = shiftedCoordinate(xs[pair.x], frame.xType, frame.x, -frame.cell.x * 0.35) * frame.viewport.x;
    let right = shiftedCoordinate(xs[pair.x], frame.xType, frame.x, frame.cell.x * 0.35) * frame.viewport.x;
    let open = yPosition(opens[pair.x], frame.openType);
    let close = yPosition(closes[pair.x], frame.closeType);
    if close > open && frame.explicitColor == 0u {
      output.color = frame.negativeColor;
      output.color.a *= rowOpacity(pair.x);
    }
    end.y = yPosition(yEnds[pair.x], frame.y2Type);
    if piece > 0u {
      if frame.kind == 4u {
        start = vec2<f32>(left, open);
        end = vec2<f32>(right, close);
        if abs(start.y - end.y) < 1.0 {
          start.y -= 0.5;
          end.y += 0.5;
        }
        solid = true;
      } else if piece == 1u {
        end = vec2<f32>(start.x, open);
        start = vec2<f32>(left, open);
      } else {
        start = vec2<f32>(start.x, close);
        end = vec2<f32>(right, close);
      }
    }
  }
  if frame.kind == 6u {
    if frame.hasX2 != 0u && frame.hasY2 != 0u {
      valid = valid && validValue(xEnds[pair.x], frame.x2Type, frame.x) &&
        validValue(yEnds[pair.x], frame.y2Type, frame.y);
      end = vec2<f32>(coordinate(xEnds[pair.x], frame.x2Type, frame.x) * frame.viewport.x,
        yPosition(yEnds[pair.x], frame.y2Type));
    } else if frame.horizontal != 0u {
      valid = validValue(ys[pair.x], frame.yType, frame.y);
      start = vec2<f32>(0, position(pair.x).y);
      end = vec2<f32>(frame.viewport.x, start.y);
    } else {
      valid = validValue(xs[pair.x], frame.xType, frame.x);
      start = vec2<f32>(start.x, 0);
      end = vec2<f32>(start.x, frame.viewport.y);
    }
  }
  let margin = max(radius, frame.width) + 1.0;
  if !valid || max(start.x, end.x) < -margin ||
    min(start.x, end.x) > frame.viewport.x + margin ||
    max(start.y, end.y) < -margin ||
    min(start.y, end.y) > frame.viewport.y + margin {
    output.position = vec4<f32>(2, 2, 0, 1);
    return output;
  }
  var pixel: vec2<f32>;
  if solid {
    pixel = mix(start, end, (corner + vec2<f32>(1)) * 0.5);
  } else if frame.kind == 1u {
    output.local = corner * (radius + 1.0);
    output.extent = vec2<f32>(radius, radius);
    pixel = start + output.local;
  } else {
    let length = distance(start, end);
    let tangent = (end - start) / max(length, 0.00001);
    let normal = vec2<f32>(-tangent.y, tangent.x);
    let halfWidth = frame.width * 0.5;
    output.local = vec2<f32>(corner.x * (length * 0.5 + halfWidth + 1.0),
      corner.y * (halfWidth + 1.0));
    output.extent = vec2<f32>(length * 0.5, halfWidth);
    pixel = (start + end) * 0.5 + tangent * output.local.x + normal * output.local.y;
  }
  output.position = vec4<f32>(pixel / frame.viewport * vec2<f32>(2, -2) +
    vec2<f32>(-1, 1), 0, 1);
  output.valid = select(0u, 1u, valid);
  output.solid = select(0u, 1u, solid);
  return output;
}

fn shade(input: Vertex) -> vec4<f32> {
  if input.valid == 0u { discard; }
  if frame.kind == 8u {
    let label = rowStyles[frame.textOffset + input.slot - 1u];
    let offset = u32(label.color.z) + u32(label.color.w) * 65536u;
    let width = u32(label.values.x);
    let height = u32(label.values.y);
    let uv = clamp(input.local, vec2<f32>(0), vec2<f32>(0.99999));
    let pixel = u32(uv.y * f32(height)) * width + u32(uv.x * f32(width));
    let entry = rowStyles[frame.textOffset + offset + pixel / 24u];
    let component = (pixel % 24u) / 3u;
    var word = u32(entry.color[component % 4u]);
    if component >= 4u { word = u32(entry.values[component - 4u]); }
    let coverage = f32((word >> ((pixel % 3u) * 8u)) & 255u) / 255.0;
    let alpha = input.color.a * coverage;
    if alpha <= 0.01 { discard; }
    return vec4<f32>(input.color.rgb * alpha, alpha);
  }
  if input.solid != 0u {
    if frame.kind == 3u && frame.gradientCount > 1u {
      let span = input.gradient.z - input.gradient.w;
      var t = 0.5;
      if abs(span) > 0.000001 {
        t = clamp((input.gradient.y - input.gradient.w) / span, 0.0, 1.0);
      }
      if frame.gradientDirection == 1u { t = 1.0 - t; }
      if frame.gradientDirection == 2u { t = 1.0 - input.gradient.x; }
      if frame.gradientDirection == 3u { t = input.gradient.x; }
      let position = clamp(t, 0.0, 1.0) * f32(frame.gradientCount - 1u);
      let index = min(u32(position), frame.gradientCount - 2u);
      let color = mix(rowStyles[frame.gradientOffset + index].color,
        rowStyles[frame.gradientOffset + index + 1u].color, position - f32(index));
      let alpha = color.a * input.color.a;
      return vec4<f32>(color.rgb * alpha, alpha);
    }
    return vec4<f32>(input.color.rgb * input.color.a, input.color.a);
  }
  var distance: f32;
  if frame.kind == 1u {
    distance = symbolDistance(input.local, input.extent.x);
  } else {
    if frame.width <= 0.0 { discard; }
    if frame.dashOn > 0.0 {
      let dot = 2.0 * frame.pixelRatio;
      let period = frame.dashOn + frame.dashOff +
        select(0.0, dot + frame.dashOff, frame.dashDot != 0u);
      let phase = (input.local.x + input.extent.x) % period;
      if phase > frame.dashOn &&
        (frame.dashDot == 0u || phase < frame.dashOn + frame.dashOff ||
          phase > frame.dashOn + frame.dashOff + dot) { discard; }
    }
    distance = length(vec2<f32>(max(abs(input.local.x) - input.extent.x, 0.0),
      input.local.y)) - input.extent.y;
  }
  let alpha = input.color.a * (1.0 - smoothstep(-0.5, 0.5, distance));
  if alpha <= 0.0 { discard; }
  return vec4<f32>(input.color.rgb * alpha, alpha);
}

@fragment fn fragment(input: Vertex) -> @location(0) vec4<f32> {
  return shade(input);
}

@fragment fn pickFragment(input: Vertex) -> @location(0) u32 {
  let color = shade(input);
  if color.a <= 0.0 { discard; }
  return input.slot;
}
`;
