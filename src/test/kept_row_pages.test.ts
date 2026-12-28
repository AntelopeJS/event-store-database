import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import { IsQuery, Query } from "@antelopejs/interface-database";
import {
  EventField,
  type EventRollupSelection,
  Filterable,
  GetEventStream,
  internal,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

const STREAM = "paged_calls";
const ROLLUP = "route_days";
const MS_PER_DAY = 86_400_000;
const FIRST_DAY = Date.parse("2026-01-01T00:00:00.000Z");
const DAYS = 30;
const LIMIT = 10;

@RegisterEventStream(STREAM, { retention: "forever" })
class Call extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare route: string;
}

RegisterEventRollup(Call, ROLLUP, {
  every: "day",
  groupBy: { route: "route" },
  figures: { calls: "count" },
  retention: "forever",
});

const startOf = (day: number) => new Date(FIRST_DAY + day * MS_PER_DAY);
const callsOf = (day: number, route: number) => 1000 * (day + 1) + route;
const rowOf = (day: number, route: number, calls = callsOf(day, route)) =>
  JSON.stringify([startOf(day), `/${route}`, calls]);

const upTo = (count: number) => Array.from({ length: count }, (_, i) => i);

describe("a page of kept rows", () => {
  let tenantId: string;

  beforeEach(() => {
    tenantId = randomUUID();
  });

  afterEach(async function leaveNothingForTheCopySuites() {
    mock.restoreAll();
    await GetEventStream(Call, tenantId).purge({ from: startOf(0) });
  });

  const keep = (day: number, routes: number) =>
    internal.writeKeptRows(
      { stream: STREAM, tenantId },
      ROLLUP,
      upTo(routes).map((route) => ({
        start: startOf(day),
        groups: { route: `/${route}` },
        figures: { calls: callsOf(day, route) },
      })),
    );

  async function keepDays(days: number, routes: number): Promise<void> {
    for (const day of upTo(days)) await keep(day, routes);
  }

  async function page(
    filter: EventRollupSelection["filter"] = [],
  ): Promise<string[]> {
    const rows = await internal.readKeptRows(
      { stream: STREAM, tenantId, rollup: ROLLUP, filter },
      LIMIT,
    );
    return rows.map(({ start, groups, figures }) =>
      JSON.stringify([start, groups.route, figures.calls]),
    );
  }

  async function rowsAskedBy(work: () => Promise<string[]>): Promise<number[]> {
    const { mock: runs } = mock.method(Query.prototype, "run");
    const { mock: cursors } = mock.method(Query.prototype, "cursor");
    await work();
    mock.restoreAll();
    return Promise.all(
      [...runs.calls, ...cursors.calls].map(async ({ this: query }) => {
        assert.ok(IsQuery(query));
        const rows: unknown = await query.run();
        return Array.isArray(rows) ? rows.length : 1;
      }),
    );
  }

  it("asks the database for little more than it returns", async () => {
    await keepDays(DAYS, 3);

    const asked = await rowsAskedBy(page);

    assert.deepEqual(asked, [LIMIT + 1, LIMIT + 1]);
  });

  it("asks for more and more rows while a filter keeps none", async () => {
    await keepDays(DAYS, 3);

    const asked = await rowsAskedBy(() =>
      page([{ field: "route", op: "eq", value: "/none" }]),
    );

    assert.ok(asked.length <= 4, `${asked.length} queries`);
  });

  it("is full when a filter keeps one row of each bucket", async () => {
    await keepDays(DAYS, 4);

    assert.deepEqual(
      await page([{ field: "route", op: "eq", value: "/2" }]),
      upTo(LIMIT).map((day) => rowOf(day, 2)),
    );
  });

  it("is full when a rewrite left rows to merge", async () => {
    await keepDays(DAYS, 4);
    await GetEventStream(Call, tenantId).rewrite({
      filter: [{ field: "route", op: "ne", value: "/0" }],
      set: { route: "/0" },
    });

    assert.deepEqual(
      await page(),
      upTo(LIMIT).map((day) => rowOf(day, 0, 4 * callsOf(day, 0) + 6)),
    );
  });

  it("holds the rows of a bucket larger than itself", async () => {
    await keep(0, 2);
    await keep(1, 3 * LIMIT);
    const large = new Set(upTo(3 * LIMIT).map((route) => rowOf(1, route)));

    const rows = await page();

    assert.deepEqual(rows.slice(0, 2).sort(), [rowOf(0, 0), rowOf(0, 1)]);
    assert.equal(new Set(rows).size, LIMIT);
    assert.ok(rows.slice(2).every((row) => large.has(row)));
  });

  it("neither skips nor repeats a row when others purge the first buckets meanwhile", async () => {
    await keepDays(DAYS, 4);
    mock
      .method(Query.prototype, "run")
      .mock.mockImplementationOnce(async function purgeBefore(
        this: Query<object[]>,
      ): Promise<object[]> {
        mock.restoreAll();
        await internal.purgeKeptRows({
          stream: STREAM,
          tenantId,
          rollup: ROLLUP,
          to: startOf(2),
          filter: [],
        });
        return this.run();
      }, 1);

    assert.deepEqual(
      await page([{ field: "route", op: "eq", value: "/2" }]),
      upTo(LIMIT).map((day) => rowOf(day, 2)),
    );
  });
});
