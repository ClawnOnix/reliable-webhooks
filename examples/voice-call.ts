/**
 * Example: keeping call records consistent under a telephony provider whose
 * post-call webhooks arrive late, twice, or out of order.
 *
 * Run with: npx tsx examples/voice-call.ts
 */
import { IdempotentWebhookProcessor, InMemoryEventStore } from "../src/index.js";
import type { Record, WebhookEvent } from "../src/index.js";

type CallEvent =
  | { type: "call.started" }
  | { type: "call.completed"; durationSec: number; recordingUrl: string };

const reducer = (record: Record, event: WebhookEvent<CallEvent>): Record => {
  switch (event.payload.type) {
    case "call.started":
      return { ...record, status: "in_progress" };
    case "call.completed":
      return {
        ...record,
        status: "completed",
        durationSec: event.payload.durationSec,
        recordingUrl: event.payload.recordingUrl,
      };
    default:
      return record;
  }
};

async function main() {
  const store = new InMemoryEventStore();
  const processor = new IdempotentWebhookProcessor<CallEvent>(store, reducer, {
    staleAfterMs: 15 * 60_000,
    terminalStatuses: ["completed", "failed"],
  });

  // We mint our own id and create the record the moment we place the call.
  await store.putRecord({
    correlationId: "call_abc",
    status: "pending",
    lastSequence: 0,
    updatedAt: Date.now(),
  });

  // Now the provider's webhooks arrive — deliberately messy:
  const deliveries: WebhookEvent<CallEvent>[] = [
    { eventId: "evt_2", correlationId: "call_abc", sequence: 2, payload: { type: "call.completed", durationSec: 87, recordingUrl: "https://cdn.example/rec/abc.mp3" } },
    { eventId: "evt_1", correlationId: "call_abc", sequence: 1, payload: { type: "call.started" } }, // late
    { eventId: "evt_2", correlationId: "call_abc", sequence: 2, payload: { type: "call.completed", durationSec: 87, recordingUrl: "https://cdn.example/rec/abc.mp3" } }, // duplicate
  ];

  for (const d of deliveries) {
    const res = await processor.handle(d);
    console.log(`${d.eventId} (seq ${d.sequence}) -> ${res.outcome}`);
  }

  console.log("final:", await store.getRecord("call_abc"));
  // -> status "completed", durationSec 87, applied exactly once.
}

main();
