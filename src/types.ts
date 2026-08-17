/**
 * A webhook event as it arrives from a third-party provider.
 *
 * The two ids do different jobs and must not be conflated:
 * - `eventId` is the PROVIDER's unique id for this delivery — the idempotency key.
 * - `correlationId` is OUR id, minted when we initiated the thing this event is about.
 */
export interface WebhookEvent<TPayload = unknown> {
  /** Provider's unique id for this event. Used to dedupe redelivered webhooks. */
  eventId: string;
  /** Our own id, tying the event back to a record we created. */
  correlationId: string;
  /**
   * Monotonic ordering hint, per record (provider timestamp or sequence number).
   * Used to drop stale, out-of-order deliveries.
   */
  sequence: number;
  payload: TPayload;
}

/** A record we own, updated by folding events into it. */
export interface Record {
  correlationId: string;
  status: string;
  /** Highest `sequence` applied so far — the ordering high-water mark. */
  lastSequence: number;
  updatedAt: number;
  /** Arbitrary domain fields the reducer sets. */
  [key: string]: unknown;
}

/** Pure function that folds an event into a record. No I/O. */
export type Reducer<TPayload> = (record: Record, event: WebhookEvent<TPayload>) => Record;

/** The outcome of processing a single event. */
export type HandleOutcome = "applied" | "duplicate" | "stale" | "orphan";

export interface HandleResult {
  outcome: HandleOutcome;
  record?: Record;
}

export interface ProcessorOptions {
  /** How long a record may stay non-terminal before `reconcile()` picks it up. */
  staleAfterMs: number;
  /** Statuses considered "done" — excluded from reconciliation. */
  terminalStatuses: string[];
}
