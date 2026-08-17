import type { Record } from "./types.js";

/**
 * Persistence boundary. Implement this against your datastore.
 *
 * The critical contract is `commit`: persisting the updated record and marking
 * the event processed MUST happen atomically. If they can tear apart, a crash
 * between them either loses the update or lets a duplicate through — defeating
 * the whole point. Back it with one transaction (a Convex mutation, a Postgres
 * transaction, a DynamoDB TransactWriteItems, ...).
 */
export interface EventStore {
  /** Has this provider event id already been applied? */
  wasProcessed(eventId: string): Promise<boolean>;

  /** The record we created when we initiated this thing, if any. */
  getRecord(correlationId: string): Promise<Record | undefined>;

  /** Create/replace a record. Used to seed records and by reconcile(). */
  putRecord(record: Record): Promise<void>;

  /** Atomically persist `record` AND mark `eventId` processed. */
  commit(record: Record, eventId: string): Promise<void>;

  /** Mark an event processed without touching a record (for stale/orphan acks). */
  markProcessed(eventId: string): Promise<void>;

  /** Records not in a terminal status whose `updatedAt` is older than the cutoff. */
  findOpenRecords(olderThanMs: number, terminalStatuses: string[]): Promise<Record[]>;
}

/**
 * In-memory reference implementation. Suitable for tests and examples; its
 * `commit` is atomic only because it's synchronous single-process. Do not use
 * it in production — implement `EventStore` against a transactional datastore.
 */
export class InMemoryEventStore implements EventStore {
  private records = new Map<string, Record>();
  private processed = new Set<string>();

  async wasProcessed(eventId: string): Promise<boolean> {
    return this.processed.has(eventId);
  }

  async getRecord(correlationId: string): Promise<Record | undefined> {
    const r = this.records.get(correlationId);
    return r ? { ...r } : undefined;
  }

  async putRecord(record: Record): Promise<void> {
    this.records.set(record.correlationId, { ...record });
  }

  async commit(record: Record, eventId: string): Promise<void> {
    this.records.set(record.correlationId, { ...record });
    this.processed.add(eventId);
  }

  async markProcessed(eventId: string): Promise<void> {
    this.processed.add(eventId);
  }

  async findOpenRecords(olderThanMs: number, terminalStatuses: string[]): Promise<Record[]> {
    const cutoff = Date.now() - olderThanMs;
    const terminal = new Set(terminalStatuses);
    return [...this.records.values()]
      .filter((r) => !terminal.has(r.status) && r.updatedAt <= cutoff)
      .map((r) => ({ ...r }));
  }
}
