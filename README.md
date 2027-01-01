# offline-sync-engine

[![CI](https://github.com/mueezahmed455/offline-sync-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/mueezahmed455/offline-sync-engine/actions/workflows/ci.yml)

Minimal local-first offline sync engine written in Node v24 native TypeScript with zero external dependencies.

## Features

- **Version vectors** (`src/vclock.ts`): immutable `tick`, `merge`, and partial-order `compare` (`'before' | 'after' | 'equal' | 'concurrent'`).
- **Storage & mutation queue** (`src/store.ts`): pluggable `StorageAdapter` interface, in-memory `MemoryStorage`, and `MutationQueue` with idempotent deduplication by mutation ID and persistent tombstone deletes.
- **Sync node & deterministic conflict resolution** (`src/sync.ts`): `SyncNode` applies local writes immediately, generates delta batches via contiguous per-origin cursors (so out-of-order replay never drops earlier writes), and merges concurrent updates/tombstones with a strict total order on `(wallTsMs, nodeId, id)` — commutative, associative, and idempotent.
  - Implicit local writes advance `wallTsMs` past the highest observed timestamp (`Math.max(now(), maxWallTs + 1)`) so causal successors still win under clock skew. Explicit `wallTsMs` overrides are honored verbatim for deterministic testing.

## Usage

Requires Node v24+.

```sh
npm test   # runs node --test
npm run demo
```

## Scope Note

Storage uses the pluggable `StorageAdapter` interface with `MemoryStorage` as the in-memory reference implementation. IndexedDB persistence, a Web Worker bridge, and a Postgres-backed server transport are intentionally out of scope and left as future adapters.
