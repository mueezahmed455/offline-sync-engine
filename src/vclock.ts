export type VersionVector = Record<string, number>;
export type ClockOrder = 'before' | 'after' | 'equal' | 'concurrent';

export function tick(clock: VersionVector, nodeId: string): VersionVector {
  return { ...clock, [nodeId]: (clock[nodeId] ?? 0) + 1 };
}

export function merge(a: VersionVector, b: VersionVector): VersionVector {
  const result: VersionVector = { ...a };
  for (const [nodeId, count] of Object.entries(b)) {
    result[nodeId] = Math.max(result[nodeId] ?? 0, count);
  }
  return result;
}

export function compare(a: VersionVector, b: VersionVector): ClockOrder {
  const keys = new Set([...Object.keys(a), ...Object.keys(b)]);
  let aGreater = false;
  let bGreater = false;

  for (const key of keys) {
    const va = a[key] ?? 0;
    const vb = b[key] ?? 0;
    if (va > vb) aGreater = true;
    else if (vb > va) bGreater = true;
    if (aGreater && bGreater) return 'concurrent';
  }

  if (aGreater) return 'after';
  if (bGreater) return 'before';
  return 'equal';
}
