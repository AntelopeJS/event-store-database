import assert from "node:assert/strict";
import { mock } from "node:test";
import { Query } from "@antelopejs/interface-database";
import {
  EventField,
  Filterable,
  GetEventRollup,
  GetEventStream,
  ProjectEvent,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
} from "@antelopejs/interface-event-store";

@RegisterEventStream("grouped_orders", { retention: "forever" })
class Order extends ProjectEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare shop?: string;
  @Filterable() @EventField("number") declare price?: number;
  @Filterable() @EventField("string") declare state?: string;
  @EventField("date") declare paidAt?: Date;
  @Filterable() @EventField("json") declare cart: unknown;
}

const GROUPS = { shop: "shop", country: "cart.country" } as const;
const FIGURES = {
  orders: "count",
  lostOrFree: {
    count: [
      {
        any: [
          { field: "state", op: "eq", value: "lost" },
          {
            all: [
              { field: "price", op: "gte", value: 0 },
              { field: "price", op: "lt", value: 1 },
            ],
          },
        ],
      },
    ],
  },
  unpriced: { count: [{ field: "price", op: "eq", value: null }] },
  notLost: { count: [{ field: "state", op: "ne", value: "lost" }] },
  heavy: { count: [{ field: "cart.weight", op: "gt", value: 2 }] },
  total: { sum: "price" },
  averageWeight: { avg: "cart.weight" },
  cheapest: { min: "price" },
  heaviest: { max: "cart.weight" },
  firstPaid: { min: "paidAt" },
  lastPaid: { max: "paidAt" },
} as const;

const Grouped = RegisterEventRollup(Order, "grouped", {
  every: "day",
  groupBy: GROUPS,
  figures: FIGURES,
  retention: "forever",
});

const OneByOne = RegisterEventRollup(Order, "one_by_one", {
  every: "day",
  groupBy: GROUPS,
  figures: {
    ...FIGURES,
    refunds: { count: [{ field: "state", op: "contains", value: "refund" }] },
  },
  retention: "forever",
});

const MONDAY = new Date("2026-03-09T00:00:00.000Z");
const MONDAY_NIGHT = new Date("2026-03-09T23:59:59.999Z");
const TUESDAY = new Date("2026-03-10T00:00:00.000Z");
const PAID = new Date("2026-03-09T12:00:00.123Z");
const PAID_LATER = new Date("2026-04-01T08:30:00.456Z");

const NOTHING = {
  lostOrFree: 0,
  unpriced: 0,
  notLost: 0,
  heavy: 0,
  total: 0,
  averageWeight: null,
  cheapest: null,
  heaviest: null,
  firstPaid: null,
  lastPaid: null,
};

const ROWS = [
  {
    ...NOTHING,
    start: MONDAY,
    shop: null,
    country: null,
    orders: 2,
    unpriced: 2,
    notLost: 2,
  },
  {
    start: MONDAY,
    shop: "a",
    country: "be",
    orders: 4,
    lostOrFree: 3,
    unpriced: 1,
    notLost: 3,
    heavy: 1,
    total: 12.75,
    averageWeight: 2.25,
    cheapest: 0,
    heaviest: 3.5,
    firstPaid: PAID,
    lastPaid: PAID_LATER,
  },
  {
    ...NOTHING,
    start: TUESDAY,
    shop: "a",
    country: "be",
    orders: 1,
    notLost: 1,
    total: -4,
    cheapest: -4,
  },
];

describe("a rollup that the database can group", () => {
  before(async () => {
    await GetEventStream(Order).append([
      {
        at: MONDAY,
        shop: "a",
        price: 0.25,
        state: "paid",
        paidAt: PAID_LATER,
        cart: { country: "be", weight: 1 },
      },
      {
        at: MONDAY,
        shop: "a",
        price: 12.5,
        paidAt: PAID,
        cart: { country: "be", weight: 3.5 },
      },
      {
        at: MONDAY,
        shop: "a",
        state: "lost",
        cart: { country: "be", weight: "9" },
      },
      {
        at: MONDAY_NIGHT,
        shop: "a",
        price: 0,
        state: "Lost",
        cart: { country: "be", weight: { net: 7 } },
      },
      { at: MONDAY, cart: { country: { code: "be" } } },
      { at: MONDAY, state: "paid", cart: [1, 2] },
      { at: TUESDAY, shop: "a", price: -4, cart: { country: "be" } },
    ]);
  });

  afterEach(() => {
    mock.restoreAll();
  });

  it("takes no event out of the database, and gives the figures counted one by one", async () => {
    const reads = mock.method(Query.prototype, "cursor").mock;

    assert.deepEqual(await GetEventRollup(Grouped).read(), ROWS);
    assert.equal(reads.callCount(), 0);

    assert.deepEqual(
      await GetEventRollup(OneByOne).read(),
      ROWS.map((row) => ({ ...row, refunds: 0 })),
    );
    assert.ok(reads.callCount() > 0);
  });
});
