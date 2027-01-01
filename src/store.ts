import type { VersionVector } from './vclock.ts';

export type Mutation = {
  id: string;
  nodeId: string;
  key: string;
  value: unknown;
  deleted: boolean;
  vclock: VersionVector;
  wallTsMs: number;
};

export interface StorageAdapter {
  getMutation(id: string): Mutation | undefined;
  putMutation(mutation: Mutation): boolean;
  listMutations(): Mutation[];
  getHead(key: string): Mutation | undefined;
  setHead(key: string, mutation: Mutation): void;
  listHeads(): Mutation[];
  getVClock(): VersionVector;
  setVClock(vclock: VersionVector): void;
}

function cloneMutation(m: Mutation): Mutation {
  return { ...m, vclock: { ...m.vclock } };
}

export class MemoryStorage implements StorageAdapter {
  #mutations = new Map<string, Mutation>();
  #heads = new Map<string, Mutation>();
  #vclock: VersionVector = {};

  getMutation(id: string): Mutation | undefined {
    const found = this.#mutations.get(id);
    return found ? cloneMutation(found) : undefined;
  }

  putMutation(mutation: Mutation): boolean {
    if (this.#mutations.has(mutation.id)) return false;
    this.#mutations.set(mutation.id, cloneMutation(mutation));
    return true;
  }

  listMutations(): Mutation[] {
    return Array.from(this.#mutations.values(), cloneMutation);
  }

  getHead(key: string): Mutation | undefined {
    const found = this.#heads.get(key);
    return found ? cloneMutation(found) : undefined;
  }

  setHead(key: string, mutation: Mutation): void {
    this.#heads.set(key, cloneMutation(mutation));
  }

  listHeads(): Mutation[] {
    return Array.from(this.#heads.values(), cloneMutation);
  }

  getVClock(): VersionVector {
    return { ...this.#vclock };
  }

  setVClock(vclock: VersionVector): void {
    this.#vclock = { ...vclock };
  }
}

export class MutationQueue {
  #storage: StorageAdapter;
  #pendingIds: string[] = [];

  constructor(storage: StorageAdapter = new MemoryStorage()) {
    this.#storage = storage;
  }

  enqueue(mutation: Mutation): boolean {
    if (!this.#storage.putMutation(mutation)) return false;
    this.#pendingIds.push(mutation.id);
    return true;
  }

  pending(): Mutation[] {
    const result: Mutation[] = [];
    for (const id of this.#pendingIds) {
      const found = this.#storage.getMutation(id);
      if (found) result.push(found);
    }
    return result;
  }

  ack(ids: Iterable<string>): void {
    const acked = new Set(ids);
    this.#pendingIds = this.#pendingIds.filter((id) => !acked.has(id));
  }

  has(id: string): boolean {
    return this.#storage.getMutation(id) !== undefined;
  }

  all(): Mutation[] {
    return this.#storage.listMutations();
  }

  getHead(key: string): Mutation | undefined {
    return this.#storage.getHead(key);
  }

  setHead(key: string, mutation: Mutation): void {
    this.#storage.setHead(key, mutation);
  }

  heads(): Mutation[] {
    return this.#storage.listHeads();
  }

  getVClock(): VersionVector {
    return this.#storage.getVClock();
  }

  setVClock(vclock: VersionVector): void {
    this.#storage.setVClock(vclock);
  }
}
