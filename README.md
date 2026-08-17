# reliable-webhooks

> Make unreliable third-party webhooks safe to trust — **idempotent** processing, an **out-of-order guard**, and a **reconcile** sweep. Storage-agnostic, zero runtime dependencies.

Third-party webhooks (payment providers, telephony, email, CRMs) are the backbone of a lot of production software — and they are unreliable in three specific, well-documented ways:

1. **They arrive more than once.** At-least-once delivery is the norm. If your handler isn't idempotent, a retried delivery double-counts.
2. **They arrive out of order.** A `completed` event can land before the `started` event it depends on.
3. **They sometimes never arrive.** No handler, however careful, can fix a delivery that simply didn't happen.

A naive handler — "take the payload, write it to the row it names" — corrupts data on all three. This is a small, framework-agnostic core that handles all three correctly. It's a cleaned-up, generic extraction of a pattern I built to keep a voice-AI call pipeline consistent under a provider whose post-call webhooks did all three of the above.

## The four ideas

**1 · Don't trust the provider's IDs as your source of truth.**
Every time *we* initiate something (a call, a charge), we mint **our own correlation id** and create the record first. An incoming webhook is matched back to a record we already own — not one we hope exists. A webhook for something we never created is an *orphan*, and is surfaced explicitly rather than silently creating a phantom row.

**2 · Idempotency on the provider's event id.**
Each event carries a unique `eventId`. We keep a processed-ledger; a repeated `eventId` is a **no-op**. Delivered once or delivered five times, the end state is identical.

**3 · An ordering guard.**
Each event carries a monotonic `sequence` (a provider timestamp or sequence number). We only apply an event whose `sequence` is newer than the last one applied to that record. A late-arriving stale event is acknowledged and dropped, so it can't overwrite newer state.

**4 · Reconcile what never arrived.**
"Never delivered" can't be solved at the handler, so a periodic `reconcile()` sweep finds records still in a non-terminal state past a threshold and repairs them — typically by re-fetching authoritative state from the provider's API.

Steps 2–4 are only correct if the **state write and the ledger write commit atomically** — otherwise a crash between them either loses the update or lets a duplicate through. So the store exposes a single `commit(record, eventId)` operation the backing datastore is expected to run in one transaction (a Convex mutation, a Postgres transaction, a DynamoDB `TransactWriteItems`).

## Quick start

```ts
import { IdempotentWebhookProcessor, InMemoryEventStore } from "reliable-webhooks";

// A reducer folds an event into the record. Pure, no I/O.
const reducer = (record, event) => {
  switch (event.payload.type) {
    case "started":   return { ...record, status: "in_progress" };
    case "completed": return { ...record, status: "completed", durationSec: event.payload.durationSec };
    default:          return record;
  }
};

const store = new InMemoryEventStore();
const processor = new IdempotentWebhookProcessor(store, reducer, {
  staleAfterMs: 15 * 60_000,
  terminalStatuses: ["completed", "failed"],
});

// We created the record when we started the call:
await store.putRecord({ correlationId: "call_123", status: "pending", lastSequence: 0, updatedAt: Date.now() });

// Then webhooks flow in — duplicated, out of order, whatever:
await processor.handle({ eventId: "e2", correlationId: "call_123", sequence: 2, payload: { type: "completed", durationSec: 42 } });
await processor.handle({ eventId: "e1", correlationId: "call_123", sequence: 1, payload: { type: "started" } });   // stale → dropped
await processor.handle({ eventId: "e2", correlationId: "call_123", sequence: 2, payload: { type: "completed", durationSec: 42 } }); // duplicate → no-op

(await store.getRecord("call_123"))?.status; // "completed", exactly once
```

Every `handle()` call returns a typed outcome — `applied`, `duplicate`, `stale`, or `orphan` — so the caller can log/meter each case instead of guessing.

## Reconcile

```ts
// Run on a cron. Finds records stuck open past `staleAfterMs` and repairs them.
await processor.reconcile(async (record) => {
  const truth = await provider.fetchStatus(record.correlationId);
  await store.putRecord({ ...record, status: truth.status, updatedAt: Date.now() });
});
```

## Design notes & trade-offs

- **This buys eventual consistency, not magic.** Between a missed webhook and the next reconcile pass, a record can be stale. That's the deliberate trade: a self-healing pipeline that degrades gracefully beats a "simpler" one that corrupts data. For anything customer-facing, that's the right call.
- **The core is storage-agnostic on purpose.** `InMemoryEventStore` is included for tests and examples; production implements the same `EventStore` interface against a real transactional datastore. The atomicity requirement lives at that boundary, where it belongs.
- **The processed-ledger grows unbounded.** In production, give processed-event rows a TTL comfortably longer than the provider's maximum retry window (e.g. 30 days) so the ledger self-prunes.
- **`sequence` must be monotonic per record**, not globally. A provider timestamp works if it's per-event; if the provider only gives you ordering within a resource, scope the guard to that resource.

## API

| Export | What it is |
| --- | --- |
| `IdempotentWebhookProcessor` | Orchestrates dedupe → ordering guard → atomic apply; plus `reconcile()`. |
| `EventStore` | Interface you implement against your datastore. |
| `InMemoryEventStore` | Reference implementation for tests/examples. |
| `WebhookEvent`, `Record`, `Reducer`, `HandleResult` | Core types. |

## Develop

```bash
npm install
npm test        # vitest
npm run build   # tsc
```

## License

MIT © Jorge Luis Lora Beltre
