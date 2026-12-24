import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import {
  EventField,
  Filterable,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
} from "@antelopejs/interface-event-store";

import { goneSince, listingOf } from "./helpers/database";
import { testDatabase } from "./helpers/test-database";

const SCHEMA = "unindexed-field";
const INDEX = "errorMessage_at";

function failuresWith(options?: { index: false }) {
  @RegisterEventStream("failures", {
    retention: "forever",
    storedIn: { schema: SCHEMA },
  })
  class Failure extends ProjectEvent {
    @TimeField() declare at: Date;
    @Filterable(options) @EventField("string") declare errorMessage: string;
    @Filterable() @EventField("string") declare run: string;
  }
  return GetEventStream(Failure);
}

describe("a field that gains { index: false }", () => {
  it("loses its index only, keeps its events and takes a text of any length", async () => {
    const short = {
      _id: "f1",
      at: new Date("2026-03-10T10:00:00.000Z"),
      errorMessage: "timeout",
      run: "1",
    };
    const errorMessage = randomBytes(45_000).toString("base64");
    const long = { ...short, _id: "f2", errorMessage };
    await failuresWith().append([short]);
    const previous = await listingOf(SCHEMA);
    const index = previous.filter((line) => line.includes(INDEX));
    assert.equal(index.length, 1);

    const failures = failuresWith({ index: false });
    assert.deepEqual(await failures.read({ limit: 10 }), { events: [short] });
    const { fitsTables } = await testDatabase();
    assert.deepEqual(
      await goneSince(previous, SCHEMA),
      fitsTables ? index : [],
    );

    await failures.append([long]);
    assert.deepEqual(
      await failures.read({ limit: 10, sort: { direction: "asc" } }),
      { events: [short, long] },
    );
    assert.deepEqual(
      await failures.read({
        filter: [
          {
            field: "errorMessage",
            op: "contains",
            value: errorMessage.slice(30_000, 30_100),
          },
        ],
        limit: 10,
      }),
      { events: [long] },
    );
  });
});
