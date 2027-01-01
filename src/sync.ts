import { MemoryStorage, MutationQueue } from './store.ts';
import type { Mutation, StorageAdapter } from './store.ts';
import { merge, tick } from './vclock.ts';
import type { VersionVector } from './vclock.ts';

export type SyncNodeOptions = {
  nodeId: string;
  storage?: StorageAdapter;
  now?: () => number;
};

function assertFiniteWallTs(wallTsMs: number): void {
  if (!Number.isFinite(wallTsMs)) {
    throw new RangeError('wallTsMs must be a finite number');
  }
}

export function compareMutations(a: Mutation, b: Mutation): number {
  assertFiniteWallTs(a.wallTsMs);
  assertFiniteWallTs(b.wallTsMs);
  if (a.wallTsMs !== b.wallTsMs) return a.wallTsMs > b.wallTsMs ? 1 : -1;
  if (a.nodeId !== b.nodeId) return a.nodeId > b.nodeId ? 1 : -1;
  if (a.id !== b.id) return a.id > b.id ? 1 : -1;
  return 0;
}

// Strict total order on (wallTsMs, nodeId, id) keeps LWW merge commutative, associative, and idempotent.
export function resolveConflict(a: Mutation, b: Mutation): Mutation {
  return compareMutations(a, b) >= 0 ? a : b;
}

export class SyncNode {
  readonly nodeId: string;
  #queue: MutationQueue;
  #now: () => number;
  #maxWallTs = Number.NEGATIVE_INFINITY;

  constructor(options: SyncNodeOptions) {
    if (!options.nodeId) throw new Error('nodeId must be non-empty');
    this.nodeId = options.nodeId;
    this.#queue = new MutationQueue(options.storage ?? new MemoryStorage());
    this.#now = options.now ?? Date.now;
    for (const m of this.#queue.all()) {
      assertFiniteWallTs(m.wallTsMs);
      if (m.wallTsMs > this.#maxWallTs) this.#maxWallTs = m.wallTsMs;
    }
  }

  set(key: string, value: unknown, wallTsMs?: number): Mutation {
    return this.#writeLocal(key, value, false, wallTsMs);
  }

  delete(key: string, wallTsMs?: number): Mutation {
    return this.#writeLocal(key, undefined, true, wallTsMs);
  }

  get(key: string): unknown {
    const head = this.#queue.getHead(key);
    return !head || head.deleted ? undefined : head.value;
  }

  has(key: string): boolean {
    const head = this.#queue.getHead(key);
    return head !== undefined && !head.deleted;
  }

  snapshot(): Record<string, unknown> {
    const entries = this.#queue
      .heads()
      .filter((m) => !m.deleted)
      .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    const result: Record<string, unknown> = {};
    for (const m of entries) result[m.key] = m.value;
    return result;
  }

  heads(): Mutation[] {
    return this.#queue
      .heads()
      .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
  }

  pending(): Mutation[] {
    return this.#queue.pending();
  }

  ackPending(ids: Iterable<string>): void {
    this.#queue.ack(ids);
  }

  getClock(): VersionVector {
    return this.#queue.getVClock();
  }

  // Contiguous sequence watermark per origin so out-of-order replay never hides missing earlier writes.
  getCursor(): VersionVector {
    const seen = new Map<string, Set<number>>();
    for (const m of this.#queue.all()) {
      const seq = m.vclock[m.nodeId] ?? 0;
      let set = seen.get(m.nodeId);
      if (!set) {
        set = new Set();
        seen.set(m.nodeId, set);
      }
      set.add(seq);
    }
    const cursor: VersionVector = {};
    for (const [origin, seqs] of seen) {
      let max = 0;
      while (seqs.has(max + 1)) max += 1;
      if (max > 0) cursor[origin] = max;
    }
    return cursor;
  }

  getDelta(peerClock: VersionVector): Mutation[] {
    return this.#queue
      .all()
      .filter((m) => (peerClock[m.nodeId] ?? 0) < (m.vclock[m.nodeId] ?? 0));
  }

  receive(mutations: Iterable<Mutation>): number {
    const batch = Array.from(mutations);
    for (const mutation of batch) assertFiniteWallTs(mutation.wallTsMs);

    let applied = 0;
    let clock = this.#queue.getVClock();

    for (const mutation of batch) {
      if (!this.#queue.enqueue(mutation)) continue;
      if (mutation.wallTsMs > this.#maxWallTs) this.#maxWallTs = mutation.wallTsMs;
      clock = merge(clock, mutation.vclock);
      const current = this.#queue.getHead(mutation.key);
      const winner = current ? resolveConflict(current, mutation) : mutation;
      this.#queue.setHead(mutation.key, winner);
      applied += 1;
    }

    if (applied > 0) this.#queue.setVClock(clock);
    return applied;
  }

  #writeLocal(key: string, value: unknown, deleted: boolean, explicitTs?: number): Mutation {
    // Advance wall clock past max observed ts on implicit writes so causal successors outrank predecessors despite skew.
    const wallTsMs = explicitTs ?? Math.max(this.#now(), this.#maxWallTs + 1);
    assertFiniteWallTs(wallTsMs);

    const nextClock = tick(this.#queue.getVClock(), this.nodeId);
    const seq = nextClock[this.nodeId];
    if (wallTsMs > this.#maxWallTs) this.#maxWallTs = wallTsMs;

    const mutation: Mutation = {
      id: `${this.nodeId}:${seq}`,
      nodeId: this.nodeId,
      key,
      value,
      deleted,
      vclock: nextClock,
      wallTsMs,
    };

    this.#queue.enqueue(mutation);
    this.#queue.setVClock(nextClock);
    const current = this.#queue.getHead(key);
    this.#queue.setHead(key, current ? resolveConflict(current, mutation) : mutation);
    return mutation;
  }
}

export function syncPair(a: SyncNode, b: SyncNode): { aReceived: number; bReceived: number } {
  const deltaForB = b.getDelta(a.getCursor());
  const deltaForA = a.getDelta(b.getCursor());
  const aReceived = a.receive(deltaForB);
  const bReceived = b.receive(deltaForA);
  return { aReceived, bReceived };
}
