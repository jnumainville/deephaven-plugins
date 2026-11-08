/** Shared row encodings use uniforms for domains, so zoom and changing bounds avoid repacks. */
export const STYLE_SHADER = /* wgsl */ `
fn ramp(value: f32) -> vec4<f32> {
  let span = frame.colorDomain.y - frame.colorDomain.x;
  let t = select(0.5, clamp((value - frame.colorDomain.x) / max(span, 0.000001), 0.0, 1.0), span > 0.0);
  let position = t * f32(frame.rampCount - 1u);
  let index = min(u32(position), frame.rampCount - 2u);
  return mix(rowStyles[frame.rampOffset + index].color,
    rowStyles[frame.rampOffset + index + 1u].color, position - f32(index));
}

fn rowColor(slot: u32) -> vec4<f32> {
  if frame.stylesEnabled == 0u || (frame.styleOverrides & 1u) != 0u { return frame.color; }
  let value = rowStyles[slot].color;
  if value.a == -2.0 { return ramp(rowStyles[slot].values.x); }
  if value.a < 0.0 { return frame.color; }
  return value;
}

fn scaledNumber(value: f32, parameters: vec4<f32>, fallback: f32) -> f32 {
  if value != value { return fallback; }
  if parameters.w < 0.0 { return value; }
  let span = parameters.y - parameters.x;
  let t = select(0.5, clamp((value - parameters.x) / max(span, 0.000001), 0.0, 1.0), span > 0.0);
  return mix(parameters.z, parameters.w, t);
}

fn rowRadius(slot: u32) -> f32 {
  if frame.stylesEnabled == 0u || (frame.styleOverrides & 2u) != 0u { return frame.radius; }
  if (u32(rowStyles[slot].values.w) & 1u) == 0u { return frame.radius; }
  return scaledNumber(rowStyles[slot].values.y, frame.sizeScale, frame.radius / frame.pixelRatio) * frame.pixelRatio;
}

fn rowOpacity(slot: u32) -> f32 {
  if frame.stylesEnabled == 0u || (frame.styleOverrides & 4u) != 0u { return frame.opacity; }
  if (u32(rowStyles[slot].values.w) & 2u) == 0u { return frame.opacity; }
  return scaledNumber(rowStyles[slot].values.z, frame.opacityScale, frame.opacity);
}

fn symbolDistance(local: vec2<f32>, radius: f32) -> f32 {
  let p = abs(local);
  if frame.symbol == 6u {
    let uv = clamp((local / max(radius, 0.00001) + vec2<f32>(1)) * 0.5, vec2<f32>(0), vec2<f32>(0.99999));
    let pixel = u32(uv.y * 64.0) * 64u + u32(uv.x * 64.0);
    let entry = rowStyles[frame.symbolOffset + pixel / 8u];
    let component = pixel % 8u;
    var coverage = entry.color[component % 4u];
    if component >= 4u { coverage = entry.values[component - 4u]; }
    return (0.5 - coverage) * 2.0;
  }
  if frame.symbol == 1u { return max(p.x, p.y) - radius; }
  if frame.symbol == 2u { return (p.x + p.y - radius) * 0.707107; }
  if frame.symbol == 3u { return max(p.x * 0.866025 - local.y * 0.5, local.y) - radius * 0.5; }
  if frame.symbol == 4u { return min(max(p.x - radius, p.y - radius * 0.3), max(p.y - radius, p.x - radius * 0.3)); }
  if frame.symbol == 5u {
    return max(abs(p.x - p.y) * 0.707107 - radius * 0.25, max(p.x, p.y) - radius);
  }
  return length(local) - radius;
}
`;
