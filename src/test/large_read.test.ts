import assert from "node:assert/strict";
import {
  EventField,
  Filterable,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
} from "@antelopejs/interface-event-store";

const COUNT = 210_000;
const EMPTY_EVERY = 21;
const PER_APPEND = 10_000;
const START = Date.UTC(2026, 2, 10);
const LARGE_WRITE_OR_READ_MS = 300_000;

@RegisterEventStream("large_reads", {
  retention: "forever",
  storedIn: { schema: "large-read" },
})
class Delivery extends ProjectEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare outcome?: string;
}

const hasOutcome = (index: number) => index % EMPTY_EVERY !== 0;

const delivery = (index: number) => ({
  _id: `d${String(index).padStart(6, "0")}`,
  at: new Date(START + index),
  ...(hasOutcome(index) && { outcome: "sent" }),
});

function assertIds(events: { _id: string }[], indexes: number[]): void {
  assert.equal(events.length, indexes.length);
  const misplaced = indexes.findIndex(
    (index, position) => events[position]._id !== delivery(index)._id,
  );
  assert.equal(misplaced, -1);
}

describe("one read of more events than a call takes arguments", () => {
  const oldestFirst = Array.from({ length: COUNT }, (_, index) => index);
  const empty = oldestFirst.filter((index) => !hasOutcome(index));
  const filled = oldestFirst.filter(hasOutcome);

  before(async function () {
    this.timeout(LARGE_WRITE_OR_READ_MS);
    for (let from = 0; from < COUNT; from += PER_APPEND) {
      await GetEventStream(Delivery).append(
        oldestFirst.slice(from, from + PER_APPEND).map(delivery),
      );
    }
  });

  after(async function leaveNothingForTheCopySuites() {
    this.timeout(LARGE_WRITE_OR_READ_MS);
    await GetEventStream(Delivery).purge({ from: new Date(START) });
  });

  it("returns them all by time", async function () {
    this.timeout(LARGE_WRITE_OR_READ_MS);
    const { events } = await GetEventStream(Delivery).read({ limit: COUNT });
    assertIds(events, [...oldestFirst].reverse());
  });

  it("returns them all by a field some leave empty", async function () {
    this.timeout(LARGE_WRITE_OR_READ_MS);
    const { events } = await GetEventStream(Delivery).read({
      limit: COUNT,
      sort: { field: "outcome", direction: "asc" },
    });
    assertIds(events, [...empty, ...filled]);
  });
});
