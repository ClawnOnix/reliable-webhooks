import type { EventStore } from "./store.js";
import type {
  HandleResult,
  ProcessorOptions,
  Record,
  Reducer,
  WebhookEvent,
} from "./types.js";

/**
 * Processes third-party webhooks so that at-least-once, out-of-order, and
 * occasionally-missing deliveries all converge to correct state.
 *
 * See README for the full rationale. In short:
 *   1. dedupe on the provider's `eventId` (idempotency),
 *   2. drop events whose `sequence` is not newer than what we've applied,
 *   3. apply + persist atomically via `store.commit`,
 *   4. `reconcile()` repairs records for events that never arrived.
 */
export class IdempotentWebhookProcessor<TPayload> {
  constructor(
    private readonly store: EventStore,
    private readonly reducer: Reducer<TPayload>,
    private readonly options: ProcessorOptions,
    private readonly now: () => number = Date.now,
  ) {}

  async handle(event: WebhookEvent<TPayload>): Promise<HandleResult> {
    // 1. Idempotency: a redelivered event is a no-op.
    if (await this.store.wasProcessed(event.eventId)) {
      return { outcome: "duplicate" };
    }

    // 2. Match to a record we own. No record => orphan (event for something we
    //    never created). Surface it instead of fabricating a phantom row.
    const record = await this.store.getRecord(event.correlationId);
    if (!record) {
      return { outcome: "orphan" };
    }

    // 3. Ordering guard: ignore stale/out-of-order deliveries, but still ack
    //    them so the provider stops retrying.
    if (event.sequence <= record.lastSequence) {
      await this.store.markProcessed(event.eventId);
      return { outcome: "stale", record };
    }

    // 4. Apply the reducer, advance the high-water mark, and commit the record
    //    and the idempotency marker in one atomic write.
    const next: Record = {
      ...this.reducer(record, event),
      correlationId: record.correlationId,
      lastSequence: event.sequence,
      updatedAt: this.now(),
    };
    await this.store.commit(next, event.eventId);
    return { outcome: "applied", record: next };
  }

  /**
   * Repairs records that are still non-terminal past `staleAfterMs` — the case
   * a handler can't fix, because the webhook never came. `repair` typically
   * re-fetches authoritative state from the provider and writes it back.
   */
  async reconcile(repair: (record: Record) => Promise<void>): Promise<number> {
    const open = await this.store.findOpenRecords(
      this.options.staleAfterMs,
      this.options.terminalStatuses,
    );
    for (const record of open) {
      await repair(record);
    }
    return open.length;
  }
}
