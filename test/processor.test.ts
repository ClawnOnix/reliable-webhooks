import { describe, expect, it } from "vitest";
import { IdempotentWebhookProcessor } from "../src/processor.js";
import { InMemoryEventStore } from "../src/store.js";
import type { Record, WebhookEvent } from "../src/types.js";

type Payload =
  | { type: "started" }
  | { type: "completed"; durationSec: number };

const reducer = (record: Record, event: WebhookEvent<Payload>): Record => {
  switch (event.payload.type) {
    case "started":
      return { ...record, status: "in_progress" };
    case "completed":
      return { ...record, status: "completed", durationSec: event.payload.durationSec };
    default:
      return record;
  }
};

function setup() {
  const store = new InMemoryEventStore();
  const processor = new IdempotentWebhookProcessor<Payload>(store, reducer, {
    staleAfterMs: 15 * 60_000,
    terminalStatuses: ["completed", "failed"],
  });
  return { store, processor };
}

async function seed(store: InMemoryEventStore, correlationId: string, updatedAt = Date.now()) {
  await store.putRecord({ correlationId, status: "pending", lastSequence: 0, updatedAt });
}

describe("IdempotentWebhookProcessor", () => {
  it("applies an in-order event", async () => {
    const { store, processor } = setup();
    await seed(store, "c1");
    const res = await processor.handle({ eventId: "e1", correlationId: "c1", sequence: 1, payload: { type: "started" } });
    expect(res.outcome).toBe("applied");
    expect((await store.getRecord("c1"))?.status).toBe("in_progress");
  });

  it("treats a redelivered event as a no-op duplicate", async () => {
    const { store, processor } = setup();
    await seed(store, "c1");
    const evt: WebhookEvent<Payload> = { eventId: "e2", correlationId: "c1", sequence: 2, payload: { type: "completed", durationSec: 42 } };
    await processor.handle(evt);
    const again = await processor.handle(evt);
    expect(again.outcome).toBe("duplicate");
    expect((await store.getRecord("c1"))?.durationSec).toBe(42);
  });

  it("drops a stale, out-of-order event without overwriting newer state", async () => {
    const { store, processor } = setup();
    await seed(store, "c1");
    // completed (seq 2) arrives before started (seq 1)
    await processor.handle({ eventId: "e2", correlationId: "c1", sequence: 2, payload: { type: "completed", durationSec: 42 } });
    const late = await processor.handle({ eventId: "e1", correlationId: "c1", sequence: 1, payload: { type: "started" } });
    expect(late.outcome).toBe("stale");
    expect((await store.getRecord("c1"))?.status).toBe("completed");
  });

  it("flags an event for a record we never created as an orphan", async () => {
    const { processor } = setup();
    const res = await processor.handle({ eventId: "e9", correlationId: "unknown", sequence: 1, payload: { type: "started" } });
    expect(res.outcome).toBe("orphan");
  });

  it("converges regardless of delivery order or duplication", async () => {
    const { store, processor } = setup();
    await seed(store, "c1");
    const events: WebhookEvent<Payload>[] = [
      { eventId: "e2", correlationId: "c1", sequence: 2, payload: { type: "completed", durationSec: 42 } },
      { eventId: "e1", correlationId: "c1", sequence: 1, payload: { type: "started" } },
      { eventId: "e2", correlationId: "c1", sequence: 2, payload: { type: "completed", durationSec: 42 } },
    ];
    for (const e of events) await processor.handle(e);
    const rec = await store.getRecord("c1");
    expect(rec?.status).toBe("completed");
    expect(rec?.durationSec).toBe(42);
    expect(rec?.lastSequence).toBe(2);
  });

  it("reconcile() repairs records stuck open past the threshold", async () => {
    const { store, processor } = setup();
    // A record last touched 20 minutes ago, still pending — its webhook never came.
    await seed(store, "c1", Date.now() - 20 * 60_000);
    const repaired = await processor.reconcile(async (record) => {
      await store.putRecord({ ...record, status: "completed", updatedAt: Date.now() });
    });
    expect(repaired).toBe(1);
    expect((await store.getRecord("c1"))?.status).toBe("completed");
  });

  it("reconcile() leaves fresh and terminal records alone", async () => {
    const { store, processor } = setup();
    await seed(store, "fresh", Date.now()); // too recent
    await store.putRecord({ correlationId: "done", status: "completed", lastSequence: 1, updatedAt: Date.now() - 60 * 60_000 });
    const repaired = await processor.reconcile(async () => {
      throw new Error("should not be called");
    });
    expect(repaired).toBe(0);
  });
});
