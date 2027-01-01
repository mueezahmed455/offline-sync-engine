import assert from 'node:assert/strict';
import { SyncNode, syncPair } from './sync.ts';
import { compare } from './vclock.ts';

const alice = new SyncNode({ nodeId: 'alice' });
const bob = new SyncNode({ nodeId: 'bob' });

// Initial shared state
alice.set('title', 'Field Notes', 1000);
alice.set('status', 'draft', 1001);
syncPair(alice, bob);

// Go offline and make concurrent edits (including a same-timestamp tie-break and delete vs update)
alice.set('title', 'Field Notes (Alice)', 2000);
bob.set('title', 'Field Notes (Bob)', 2000); // ties at 2000; 'bob' > 'alice' lexicographically

alice.delete('status', 2100);
bob.set('status', 'published', 2050); // earlier than Alice's tombstone

alice.set('aliceOnly', true, 2200);
bob.set('bobOnly', 42, 2200);

console.log('Concurrent clock order:', compare(alice.getClock(), bob.getClock()));
console.log('Before reconnect:');
console.log('  alice:', alice.snapshot());
console.log('  bob:  ', bob.snapshot());

const { aReceived, bReceived } = syncPair(alice, bob);
console.log(`Synced deltas: alice received ${aReceived}, bob received ${bReceived}`);
console.log('After reconnect:');
console.log('  alice:', alice.snapshot());
console.log('  bob:  ', bob.snapshot());

assert.deepEqual(alice.snapshot(), bob.snapshot());
assert.equal(alice.get('title'), 'Field Notes (Bob)');
assert.equal(alice.get('status'), undefined);
assert.equal(alice.heads().find((m) => m.key === 'status')?.deleted, true);

// Replay duplicates to verify idempotency
const replay = alice.receive(bob.getDelta({}));
assert.equal(replay, 0);
console.log('Duplicate replay applied:', replay, '(converged and idempotent)');
