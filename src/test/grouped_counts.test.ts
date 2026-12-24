import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import { Query } from "@antelopejs/interface-database";
import {
  EventField,
  Filterable,
  GetEventRollup,
  GetEventStream,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

@RegisterEventStream("grouped_orders", { retention: "forever" })
class Order extends WorkspaceEvent {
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
const TUESDAY_NIGHT = new Date("2026-03-10T23:00:00.000Z");
const TODAY = new Date("2026-03-20T00:00:00.000Z");
const NOW = new Date("2026-03-20T02:30:00.000Z");
const HOURS_OF_TODAY_WITH_EVENTS = 1;
const THIS_HOUR = new Date("2026-03-20T02:00:00.000Z");
const LATER_THIS_HOUR = new Date("2026-03-20T02:45:00.000Z");
const BUSY_HOUR_EVENTS = 8000;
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

const PAST_ROWS = [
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
    orders: 3,
    unpriced: 1,
    notLost: 3,
    heavy: 1,
    total: 2,
    averageWeight: 3,
    cheapest: -4,
    heaviest: 6,
  },
];

const TODAY_ROW = {
  ...NOTHING,
  start: TODAY,
  shop: "b",
  country: "fr",
  orders: 1,
  notLost: 1,
  total: 5,
  cheapest: 5,
};

const VARIED_EVENTS = [
  { shop: "a", price: 0.25, state: "paid", paidAt: PAID_LATER, cart: null },
  {
    shop: "a",
    price: 12.5,
    paidAt: PAID,
    cart: { country: "be", weight: 3.5 },
  },
  { shop: "a", state: "lost", cart: { country: "be", weight: "9" } },
  { shop: "b", price: 0, state: "Lost", cart: { country: "fr", weight: {} } },
  { price: -4, cart: { country: { code: "be" }, weight: 2 } },
  { state: "paid", cart: [1, 2] },
  { cart: {} },
];

function busyHour() {
  const step = (NOW.getTime() - THIS_HOUR.getTime()) / (BUSY_HOUR_EVENTS - 2);
  const untilNow = Array.from({ length: BUSY_HOUR_EVENTS - 1 }, (_, index) => ({
    ...VARIED_EVENTS[index % VARIED_EVENTS.length],
    at: new Date(THIS_HOUR.getTime() + Math.round(index * step)),
  }));
  return [...untilNow, { ...VARIED_EVENTS[0], at: LATER_THIS_HOUR }];
}

const ordersIn = (rows: readonly { orders: number }[]) =>
  rows.reduce((total, { orders }) => total + orders, 0);

const withRefunds = (rows: readonly object[]) =>
  rows.map((row) => ({ ...row, refunds: 0 }));

describe("a rollup that the database can group", () => {
  const busyShop = randomUUID();
  let workspace: string;

  beforeEach(async () => {
    workspace = randomUUID();
    mock.timers.enable({ apis: ["Date"], now: NOW });
    await GetEventStream(Order, workspace).append([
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
      {
        at: TUESDAY,
        shop: "a",
        price: -4,
        cart: { country: "be", weight: 1 },
      },
      {
        at: TUESDAY_NIGHT,
        shop: "a",
        price: 6,
        cart: { country: "be", weight: 2 },
      },
      { at: TUESDAY_NIGHT, shop: "a", cart: { country: "be", weight: 6 } },
      { at: NOW, shop: "b", price: 5, cart: { country: "fr" } },
    ]);
  });

  afterEach(() => {
    mock.timers.reset();
    mock.restoreAll();
  });

  after(async function leaveNothingForTheCopySuites() {
    await GetEventStream(Order, busyShop).purge({ from: THIS_HOUR });
  });

  it("takes no event of a past range out of the database, and gives the figures counted one by one", async () => {
    const reads = mock.method(Query.prototype, "cursor").mock;
    const past = { to: TODAY };

    assert.deepEqual(
      await GetEventRollup(Grouped, workspace).read(past),
      PAST_ROWS,
    );
    assert.equal(reads.callCount(), 0);

    assert.deepEqual(
      await GetEventRollup(OneByOne, workspace).read(past),
      withRefunds(PAST_ROWS),
    );
    assert.ok(reads.callCount() > 0);
  });

  it("takes only the events of today out of it for a range that ends now", async () => {
    const reads = mock.method(Query.prototype, "cursor").mock;
    const rows = [...PAST_ROWS, TODAY_ROW];

    assert.deepEqual(await GetEventRollup(Grouped, workspace).read(), rows);
    assert.equal(reads.callCount(), HOURS_OF_TODAY_WITH_EVENTS);

    assert.deepEqual(
      await GetEventRollup(OneByOne, workspace).read(),
      withRefunds(rows),
    );
  });

  it("takes no event of a busy hour out of the database, and gives the figures counted one by one", async () => {
    const orders = GetEventStream(Order, busyShop);
    const grouped = GetEventRollup(Grouped, busyShop);
    const oneByOne = GetEventRollup(OneByOne, busyShop);
    await orders.append(busyHour());
    await grouped.read();
    const reads = mock.method(Query.prototype, "cursor").mock;

    const rows = await grouped.read();
    assert.equal(reads.callCount(), 0);
    assert.equal(ordersIn(rows), BUSY_HOUR_EVENTS);
    assert.deepEqual(await oneByOne.read(), withRefunds(rows));

    await orders.append([{ at: NOW, shop: "a", cart: {} }]);
    assert.equal(ordersIn(await grouped.read()), BUSY_HOUR_EVENTS + 1);
  });
});
