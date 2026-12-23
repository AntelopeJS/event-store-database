import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import {
  CheckStreamEvolution,
  type EventStreamDefinition,
} from "@antelopejs/interface-event-store";

import { Bookkeeping } from "../bookkeeping";
import { EventSchemas } from "../event-schemas";
import { CreateProvider } from "../provider";
import { Rollups } from "../rollups";
import { EventStreams } from "../streams";

const PAID_BEFORE = "2026-06-01T00:00:00.000Z";
const PAYMENTS = ["2026-01-01T00:00:00.000Z", "2026-07-01T00:00:00.000Z"];

function salesBefore(
  stream: string,
  paidBefore = PAID_BEFORE,
): EventStreamDefinition {
  const early = new Date(paidBefore);
  return {
    name: stream,
    scope: "project",
    timeField: "at",
    fields: {
      at: { type: "date", filterable: true },
      paidAt: { type: "date", filterable: false },
    },
    rollups: {
      payments: {
        everyMs: 86_400_000,
        groups: {},
        figures: {
          early: {
            op: "count",
            where: [{ field: "paidAt", op: "lt", value: early }],
          },
          onTheDay: {
            op: "count",
            where: [{ field: "paidAt", op: "in", value: [early] }],
          },
        },
        retention: "forever",
      },
    },
    retention: "forever",
  };
}

/** The event store as a process that just started has it. */
function started(definition: EventStreamDefinition) {
  const open = Bookkeeping();
  const streams = new EventStreams(open);
  const provider = CreateProvider(
    streams,
    new EventSchemas(streams),
    new Rollups(open),
  );
  provider.streams.register(definition.name, definition);
  return provider;
}

async function appendPayments(definition: EventStreamDefinition) {
  const at = new Date();
  await started(definition).append(
    { stream: definition.name },
    PAYMENTS.map((paidAt) => ({
      _id: randomUUID(),
      at,
      paidAt: new Date(paidAt),
    })),
  );
}

const figuresOf = (definition: EventStreamDefinition) =>
  started(definition).readRollup(
    { stream: definition.name, rollup: "payments", filter: [] },
    { groupBy: [], order: [] },
  );

describe("a figure that counts on a date", () => {
  let stream: string;

  beforeEach(() => {
    stream = `sales_${randomUUID().slice(0, 8)}`;
  });

  it("is read after a restart, and refused once its date changes", async () => {
    await appendPayments(salesBefore(stream));

    assert.deepEqual(await figuresOf(salesBefore(stream)), [
      { early: 1, onTheDay: 0 },
    ]);
    await assert.rejects(
      figuresOf(salesBefore(stream, "2026-06-01T00:00:00.001Z")),
      /figure early is computed in another way/,
    );
  });

  it("is read from a schema that was stored with its dates", async () => {
    const definition = salesBefore(stream);
    await appendPayments(definition);
    const notes = await Bookkeeping()();
    await notes
      .table("streams")
      .insert(
        {
          _id: stream,
          schema: CheckStreamEvolution(undefined, definition),
        },
        { conflict: "replace" },
      )
      .run();

    await assert.rejects(
      figuresOf(salesBefore(stream, "2026-05-31T00:00:00.000Z")),
      /figure early is computed in another way/,
    );
    assert.deepEqual(await figuresOf(salesBefore(stream)), [
      { early: 1, onTheDay: 0 },
    ]);
  });
});
