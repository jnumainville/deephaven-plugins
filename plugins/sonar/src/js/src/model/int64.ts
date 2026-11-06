/** Recombine raw transport words; JS API null denotes the int32 sentinel bits. */
export function joinInt64(high: number | null, low: number | null): bigint {
  return BigInt.asIntN(
    64,
    (BigInt(high ?? -2147483648) << BigInt(32)) |
      BigInt((low ?? -2147483648) >>> 0)
  );
}

/** Read an engine long without rounding through a JavaScript number. */
export function readLong(value: unknown): bigint {
  if (
    typeof value === 'bigint' ||
    typeof value === 'string' ||
    (typeof value === 'object' && value !== null)
  ) {
    const result = BigInt(String(value));
    if (BigInt.asIntN(64, result) !== result) {
      throw new Error('INVALID_INT64: value exceeds signed int64');
    }
    return result;
  }
  if (typeof value === 'number' && Number.isSafeInteger(value)) {
    return BigInt(value);
  }
  throw new Error('INVALID_INT64: expected an exact non-null long');
}

/** Guard the JS API's numeric physical-key boundary before any precision loss. */
export function readRowKey(value: unknown): number {
  const exact = readLong(value);
  const key = Number(exact);
  if (!Number.isSafeInteger(key)) {
    throw new Error(`UNSAFE_ROW_KEY: ${exact}`);
  }
  return key;
}
