import assert from "node:assert/strict";
import {
  EventField,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
} from "@antelopejs/interface-event-store";

@RegisterEventStream("signed_contracts", { retention: "forever" })
class Contract extends ProjectEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare owner: string;
  @EventField("date") declare endsAt?: Date;
}

const NEVER = new Date("+010000-01-01T00:00:00.000Z");
const SOON = new Date("2026-03-10T10:00:00.123Z");

describe("dates of an aggregate by one field", () => {
  const contracts = GetEventStream(Contract);

  before(async () => {
    const at = new Date("2026-03-01T00:00:00.000Z");
    await contracts.append([
      { _id: "c1", at, owner: "Ada", endsAt: SOON },
      { _id: "c2", at, owner: "Ada", endsAt: NEVER },
      { _id: "c3", at, owner: "Grace", endsAt: SOON },
      { _id: "c4", at, owner: "Joan" },
      { _id: "c5", at, owner: "Mary", endsAt: SOON },
    ]);
    await contracts.rewrite({
      filter: [{ field: "_id", op: "eq", value: "c5" }],
      set: { endsAt: null },
    });
  });

  it("groups past the year 9999, and puts no date and null together", async () => {
    const rows = await contracts.aggregate({
      groupBy: { endsAt: "endsAt" },
      measures: { contracts: "count" },
    });
    assert.deepEqual(
      new Map(rows.map((row) => [row.endsAt?.getTime(), row.contracts])),
      new Map([
        [SOON.getTime(), 2],
        [NEVER.getTime(), 1],
        [undefined, 2],
      ]),
    );
  });

  it("measures past the year 9999, and null where there is none", async () => {
    const rows = await contracts.aggregate({
      groupBy: { owner: "owner" },
      measures: { first: { min: "endsAt" }, last: { max: "endsAt" } },
    });
    assert.deepEqual(
      new Map(rows.map(({ owner, ...dates }) => [owner, dates])),
      new Map([
        ["Ada", { first: SOON, last: NEVER }],
        ["Grace", { first: SOON, last: SOON }],
        ["Joan", { first: null, last: null }],
        ["Mary", { first: null, last: null }],
      ]),
    );
  });
});
