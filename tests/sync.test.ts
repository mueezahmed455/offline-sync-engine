import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { MemoryStorage, MutationQueue } from '../src/store.ts';
import type { Mutation } from '../src/store.ts';
import { SyncNode, resolveConflict, syncPair } from '../src/sync.ts';
import { compare, merge, tick } from '../src/vclock.ts';

function makeRng(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (1664525 * state + 1013904223) >>> 0;
    return state / 0x100000000;
  };
}

function shuffle<T>(items: T[], rng: () => number): T[] {
  const copy = [...items];
  for (let i = copy.length - 1; i > 0; i -= 1) {
    const j = Math.floor(rng() * (i + 1));
    [copy[i], copy[j]] = [copy[j], copy[i]];
  }
  return copy;
}

describe('vclock partial ordering', () => {
  it('ticks immutably and merges element-wise max', () => {
    const base = { a: 1 };
    const next = tick(base, 'a');
    assert.deepEqual(base, { a: 1 });
    assert.deepEqual(next, { a: 2 });
    assert.deepEqual(merge({ a: 2, b: 1 }, { a: 1, b: 3, c: 1 }), { a: 2, b: 3, c: 1 });
  });

  it('classifies equal, before, after, and concurrent vectors', () => {
    assert.equal(compare({}, { a: 0 }), 'equal');
    assert.equal(compare({ a: 1, b: 2 }, { a: 1, b: 2 }), 'equal');
    assert.equal(compare({ a: 1 }, { a: 2 }), 'before');
    assert.equal(compare({ a: 1, b: 1 }, { a: 1, b: 2, c: 1 }), 'before');
    assert.equal(compare({ a: 2, b: 1 }, { a: 1, b: 1 }), 'after');
    assert.equal(compare({ a: 2, b: 1 }, { a: 1, b: 2 }), 'concurrent');
    assert.equal(compare({ a: 1 }, { b: 1 }), 'concurrent');
  });
});

describe('conflict resolution algebra', () => {
  it('is commutative, associative, and idempotent across timestamps and nodeIds', () => {
    const mutations: Mutation[] = [
      { id: 'a:1', nodeId: 'a', key: 'k', value: 'A', deleted: false, vclock: { a: 1 }, wallTsMs: 100 },
      { id: 'b:1', nodeId: 'b', key: 'k', value: 'B', deleted: false, vclock: { b: 1 }, wallTsMs: 100 },
      { id: 'c:1', nodeId: 'c', key: 'k', value: 'C', deleted: true, vclock: { c: 1 }, wallTsMs: 120 },
      { id: 'a:2', nodeId: 'a', key: 'k', value: 'A2', deleted: false, vclock: { a: 2 }, wallTsMs: 90 },
    ];

    for (const x of mutations) {
      assert.equal(resolveConflict(x, x), x);
      for (const y of mutations) {
        assert.equal(resolveConflict(x, y), resolveConflict(y, x));
        for (const z of mutations) {
          assert.equal(
            resolveConflict(resolveConflict(x, y), z),
            resolveConflict(x, resolveConflict(y, z)),
          );
        }
      }
    }

    assert.equal(resolveConflict(mutations[0], mutations[1]).nodeId, 'b');
    assert.equal(resolveConflict(mutations[1], mutations[2]).nodeId, 'c');
  });
});

describe('store and mutation queue', () => {
  it('deduplicates by mutation id and isolates cloned state', () => {
    const queue = new MutationQueue(new MemoryStorage());
    const m: Mutation = {
      id: 'n1:1',
      nodeId: 'n1',
      key: 'x',
      value: 1,
      deleted: false,
      vclock: { n1: 1 },
      wallTsMs: 10,
    };

    assert.equal(queue.enqueue(m), true);
    assert.equal(queue.enqueue({ ...m, value: 999 }), false);
    m.vclock.n1 = 42;
    assert.equal(queue.all().length, 1);
    assert.equal(queue.all()[0].value, 1);
    assert.equal(queue.all()[0].vclock.n1, 1);
    assert.equal(queue.pending().length, 1);
    queue.ack(['n1:1']);
    assert.equal(queue.pending().length, 0);
    assert.equal(queue.all().length, 1);
  });
});

describe('offline divergence and reconnect convergence', () => {
  it('converges regardless of delivery order and preserves monotonic causal timestamps', () => {
    const a1 = new SyncNode({ nodeId: 'a', now: () => 500 });
    const b1 = new SyncNode({ nodeId: 'b', now: () => 500 });
    a1.set('shared', 'from-a');
    a1.set('only-a', 1);
    b1.set('shared', 'from-b');
    b1.set('only-b', 2);

    const a2 = new SyncNode({ nodeId: 'a', now: () => 500 });
    const b2 = new SyncNode({ nodeId: 'b', now: () => 500 });
    a2.set('shared', 'from-a');
    a2.set('only-a', 1);
    b2.set('shared', 'from-b');
    b2.set('only-b', 2);

    // Order 1: A receives B first, then B receives A
    a1.receive(b1.getDelta(a1.getCursor()));
    b1.receive(a1.getDelta(b1.getCursor()));

    // Order 2: B receives A first, then A receives B
    b2.receive(a2.getDelta(b2.getCursor()));
    a2.receive(b2.getDelta(a2.getCursor()));

    assert.deepEqual(a1.snapshot(), b1.snapshot());
    assert.deepEqual(a2.snapshot(), b2.snapshot());
    assert.deepEqual(a1.snapshot(), a2.snapshot());
    assert.equal(a1.get('shared'), 'from-b');

    // Causal write with skewed-backwards local clock still supersedes predecessor
    const skewed = new SyncNode({ nodeId: 'c', now: () => 100 });
    skewed.receive(a1.getDelta(skewed.getCursor()));
    const update = skewed.set('shared', 'after-skew');
    assert.ok(update.wallTsMs > 500);
    syncPair(a1, skewed);
    assert.equal(a1.get('shared'), 'after-skew');
  });

  it('handles duplicate and out-of-order replay idempotently without skipping missing writes', () => {
    const producer = new SyncNode({ nodeId: 'p' });
    const m1 = producer.set('k1', 'v1', 100);
    const m2 = producer.set('k2', 'v2', 200);
    const m3 = producer.set('k1', 'v3', 300);

    const consumer = new SyncNode({ nodeId: 'c' });
    // Deliver m3 first, skipping m1 and m2
    assert.equal(consumer.receive([m3, m3]), 1);
    assert.equal(consumer.receive([m3]), 0);
    assert.equal(consumer.get('k1'), 'v3');
    assert.equal(consumer.get('k2'), undefined);

    // Cursor stays at 0 for 'p', so delta still includes m1 and m2
    const delta = producer.getDelta(consumer.getCursor());
    assert.equal(delta.length, 3);
    assert.equal(consumer.receive([m2, m1, m3, m1]), 2);
    assert.equal(consumer.get('k1'), 'v3');
    assert.equal(consumer.get('k2'), 'v2');
    assert.deepEqual(consumer.getCursor(), { p: 3 });
    assert.equal(producer.getDelta(consumer.getCursor()).length, 0);
    assert.deepEqual(consumer.snapshot(), producer.snapshot());
  });

  it('resolves delete tombstone vs concurrent update deterministically', () => {
    // Tombstone wins (higher timestamp)
    const a = new SyncNode({ nodeId: 'a' });
    const b = new SyncNode({ nodeId: 'b' });
    a.set('doc', 'init', 10);
    syncPair(a, b);
    a.delete('doc', 200);
    b.set('doc', 'edited', 150);

    // Older update arriving after tombstone must not resurrect key
    syncPair(a, b);
    assert.equal(a.has('doc'), false);
    assert.equal(b.has('doc'), false);
    assert.equal(a.heads().find((h) => h.key === 'doc')?.deleted, true);

    // Update wins (higher timestamp)
    const c = new SyncNode({ nodeId: 'c' });
    const d = new SyncNode({ nodeId: 'd' });
    c.set('doc', 'init', 10);
    syncPair(c, d);
    c.delete('doc', 150);
    d.set('doc', 'resurrected', 200);
    syncPair(c, d);
    assert.equal(c.get('doc'), 'resurrected');
    assert.equal(d.get('doc'), 'resurrected');

    // Same timestamp tie-break: 'z' > 'a' so delete on 'z' wins
    const low = new SyncNode({ nodeId: 'a' });
    const high = new SyncNode({ nodeId: 'z' });
    low.set('item', 'keep', 300);
    high.delete('item', 300);
    syncPair(low, high);
    assert.equal(low.has('item'), false);
    assert.equal(high.has('item'), false);
  });

  it('converges across 3 replicas under randomized writes, deletes, duplicates, and shuffled delivery', () => {
    const rng = makeRng(42);
    const nodes = [
      new SyncNode({ nodeId: 'node-a' }),
      new SyncNode({ nodeId: 'node-b' }),
      new SyncNode({ nodeId: 'node-c' }),
    ];
    const keys = ['k0', 'k1', 'k2', 'k3', 'k4'];
    const allMutations: Mutation[] = [];

    for (let i = 0; i < 60; i += 1) {
      const node = nodes[Math.floor(rng() * nodes.length)];
      const key = keys[Math.floor(rng() * keys.length)];
      const ts = 1000 + Math.floor(rng() * 10); // heavy timestamp collisions
      const m = rng() < 0.35 ? node.delete(key, ts) : node.set(key, `${node.nodeId}#${i}`, ts);
      allMutations.push(m);
    }

    // Deliver shuffled batches with duplicates to each replica independently
    for (const node of nodes) {
      const withDupes = [...allMutations, ...allMutations.slice(0, 20)];
      node.receive(shuffle(withDupes, rng));
    }

    const expected = nodes[0].snapshot();
    assert.deepEqual(nodes[1].snapshot(), expected);
    assert.deepEqual(nodes[2].snapshot(), expected);
    assert.deepEqual(nodes[0].heads(), nodes[1].heads());
    assert.deepEqual(nodes[1].heads(), nodes[2].heads());
  });

  it('rejects non-finite wallTsMs on local writes, remote receive, and conflict resolution', () => {
    const node = new SyncNode({ nodeId: 'a', now: () => 100 });
    for (const badTs of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      assert.throws(() => node.set('k', 'v', badTs), RangeError);
      assert.throws(() => node.delete('k', badTs), RangeError);
    }
    assert.deepEqual(node.getClock(), {});
    assert.equal(node.pending().length, 0);

    const brokenClockNode = new SyncNode({ nodeId: 'bad', now: () => Number.NaN });
    assert.throws(() => brokenClockNode.set('k', 'v'), RangeError);

    const valid: Mutation = {
      id: 'b:1',
      nodeId: 'b',
      key: 'k',
      value: 'ok',
      deleted: false,
      vclock: { b: 1 },
      wallTsMs: 100,
    };
    const invalid: Mutation = {
      id: 'b:2',
      nodeId: 'b',
      key: 'k',
      value: 'bad',
      deleted: false,
      vclock: { b: 2 },
      wallTsMs: Number.NaN,
    };

    assert.throws(() => resolveConflict(valid, invalid), RangeError);
    assert.throws(() => node.receive([valid, invalid]), RangeError);
    assert.equal(node.has('k'), false);
    assert.deepEqual(node.getClock(), {});
  });
});
