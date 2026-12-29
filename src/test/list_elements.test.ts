import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import {
  type EventCondition,
  EventField,
  type EventPath,
  Filterable,
  GetEventRollup,
  GetEventStream,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

const AT = new Date("2026-01-01T00:00:00.000Z");

@RegisterEventStream("listed_orders", { retention: "forever" })
class Order extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare kind: string;
  @Filterable() @EventField("json") declare body: { items?: unknown };
}

const OrderDays = RegisterEventRollup(Order, "order_days", {
  every: "day",
  groupBy: { first: "body.items.0.name" },
  figures: { orders: "count", price: { sum: "body.items.0.price" } },
  retention: "forever",
});

const BODIES = {
  list: { items: [{ name: "a", price: 2 }, "b", ["c", 3]] },
  "other order": { items: ["b", { name: "a", price: 5 }] },
  "key 0": { items: { 0: { name: "a", price: 7 }, 1: "b" } },
  "other key": { items: { x: { name: "a", price: 11 }, y: "b" } },
  "empty list": { items: [] },
  "null first": { items: [null, "b"] },
  text: { items: "a" },
  number: { items: 0 },
  boolean: { items: true },
  nothing: {},
};

async function newOrders() {
  const workspace = randomUUID();
  const orders = GetEventStream(Order, workspace);
  await orders.append(
    Object.entries(BODIES).map(([kind, body]) => ({ at: AT, kind, body })),
  );
  return { orders, days: GetEventRollup(OrderDays, workspace) };
}

type Condition = EventCondition<EventPath<Order>>;

const FILTERS: [Condition, found: string[]][] = [
  [{ field: "body.items.0", op: "eq", value: "b" }, ["other order"]],
  [
    { field: "body.items.1", op: "in", value: ["b", "z"] },
    ["key 0", "list", "null first"],
  ],
  [{ field: "body.items.0.name", op: "eq", value: "a" }, ["key 0", "list"]],
  [{ field: "body.items.2.1", op: "gte", value: 3 }, ["list"]],
  [
    { field: "body.items.1", op: "contains", value: "B" },
    ["key 0", "list", "null first"],
  ],
  [{ field: "body.items.01", op: "eq", value: "b" }, []],
  [{ field: "body.items.length", op: "ne", value: null }, []],
  [
    { field: "body.items.0", op: "ne", value: null },
    ["key 0", "list", "other order"],
  ],
];

describe("a path with an index", () => {
  for (const [condition, found] of FILTERS) {
    it(`finds elements of lists: ${JSON.stringify(condition)}`, async () => {
      const { orders } = await newOrders();

      const { events } = await orders.read({
        filter: [condition],
        fields: ["kind"],
        limit: 20,
      });

      assert.deepEqual(events.map(({ kind }) => kind).sort(), found);
    });
  }

  it("groups and measures by elements of lists", async () => {
    const { orders } = await newOrders();

    const rows = await orders.aggregate({
      groupBy: { first: "body.items.0.name" },
      measures: { orders: "count", price: { sum: "body.items.0.price" } },
    });

    assert.deepEqual(
      new Map(rows.map((row) => [row.first, [row.orders, row.price]])),
      new Map<unknown, number[]>([
        ["a", [2, 9]],
        [null, [8, 0]],
      ]),
    );
  });

  it("purges the events that a rollup counts for the element", async () => {
    const { orders, days } = await newOrders();
    const read = async () =>
      (await days.read({ groupBy: ["first"] })).map((row) => [
        row.first,
        row.orders,
        row.price,
      ]);
    assert.deepEqual(
      new Set(await read()),
      new Set([
        ["a", 2, 9],
        [null, 8, 0],
      ]),
    );

    await orders.purge({
      filter: [{ field: "body.items.0.name", op: "eq", value: "a" }],
    });

    assert.equal(await orders.count(), 8);
    assert.deepEqual(await read(), [[null, 8, 0]]);
  });
});
