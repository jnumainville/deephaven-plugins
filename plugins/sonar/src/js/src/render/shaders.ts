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
  xType: u32, yType: u32, point: u32, unused: u32,
}
@group(0) @binding(0) var<storage, read> xs: array<vec2<u32>>;
@group(0) @binding(1) var<storage, read> ys: array<vec2<u32>>;
@group(0) @binding(2) var<storage, read> indices: array<vec2<u32>>;
@group(0) @binding(3) var<uniform> frame: Frame;

struct Vertex {
  @builtin(position) position: vec4<f32>,
  @location(0) local: vec2<f32>,
  @location(1) @interpolate(flat) extent: vec2<f32>,
  @location(2) @interpolate(flat) valid: u32,
}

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

fn coordinate(value: vec2<u32>, kind: u32, axis: Axis) -> f32 {
  var delta = (bitcast<f32>(value.x) - axis.floatOrigin.x) +
    (bitcast<f32>(value.y) - axis.floatOrigin.y);
  if kind == 1u { delta = integerDelta(value, axis.origin) - axis.fraction; }
  if axis.logarithmic != 0u {
    let ratio = delta / (axis.floatOrigin.x + axis.floatOrigin.y);
    // log1p avoids losing nearby values on a large positive log-scale origin.
    if abs(ratio) < 0.01 {
      delta = (ratio - ratio * ratio * 0.5 + ratio * ratio * ratio / 3.0) / log(10.0);
    } else { delta = log(1.0 + ratio) / log(10.0); }
  }
  return (delta - axis.range.x) / (axis.range.y - axis.range.x);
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

@vertex fn vertex(@builtin(vertex_index) vertexId: u32,
  @builtin(instance_index) instance: u32) -> Vertex {
  let corners = array<vec2<f32>, 4>(
    vec2<f32>(-1, -1), vec2<f32>(1, -1), vec2<f32>(-1, 1),
    vec2<f32>(1, 1));
  let corner = corners[vertexId];
  let pair = indices[instance];
  let start = position(pair.x);
  let end = position(pair.y);
  let valid = validValue(xs[pair.x], frame.xType, frame.x) &&
    validValue(ys[pair.x], frame.yType, frame.y) &&
    validValue(xs[pair.y], frame.xType, frame.x) &&
    validValue(ys[pair.y], frame.yType, frame.y);
  var output: Vertex;
  let margin = max(frame.radius, frame.width) + 1.0;
  if !valid || max(start.x, end.x) < -margin ||
    min(start.x, end.x) > frame.viewport.x + margin ||
    max(start.y, end.y) < -margin ||
    min(start.y, end.y) > frame.viewport.y + margin {
    output.position = vec4<f32>(2, 2, 0, 1);
    return output;
  }
  var pixel: vec2<f32>;
  if frame.point != 0u {
    let radius = frame.radius + 1.0;
    output.local = corner * radius;
    output.extent = vec2<f32>(frame.radius, frame.radius);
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
  return output;
}

@fragment fn fragment(input: Vertex) -> @location(0) vec4<f32> {
  if input.valid == 0u { discard; }
  var distance: f32;
  if frame.point != 0u {
    distance = length(input.local) - input.extent.x;
  } else {
    distance = length(vec2<f32>(max(abs(input.local.x) - input.extent.x, 0.0),
      input.local.y)) - input.extent.y;
  }
  let alpha = frame.color.a * (1.0 - smoothstep(-0.5, 0.5, distance));
  if alpha <= 0.0 { discard; }
  return vec4<f32>(frame.color.rgb * alpha, alpha);
}
`;
