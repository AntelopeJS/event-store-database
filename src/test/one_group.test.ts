import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import { Query } from "@antelopejs/interface-database";
import {
  EventField,
  GetEventRollup,
  GetEventStream,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

const NOW = new Date("2026-03-20T12:30:00.000Z");
const TODAY = new Date("2026-03-20T00:00:00.000Z");
const THIS_HOUR = new Date("2026-03-20T12:00:00.000Z");
const YESTERDAY = new Date("2026-03-19T10:00:00.000Z");
const LAST_MONTH = new Date("2026-02-20T00:00:00.000Z");
const MS_TO_SETTLE = 10 * 60_000;
const OTHER_ROUTES = 500;
const ASKED = "GET:/asked";

@RegisterEventStream("one_group_calls", { retention: "forever" })
class Call extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare route?: string;
  @EventField("number") declare status: number;
}

const RouteHours = RegisterEventRollup(Call, "route_hours", {
  every: "hour",
  groupBy: { route: "route", status: "status" },
  figures: { calls: "count" },
  retention: "forever",
});

const calls = (at: Date, routes: readonly (string | undefined)[]) =>
  routes.map((route) => ({ at, status: 200, route }));

/** Adds each row that a cursor gives to `given`, as JSON. */
function observeCursors(given: string[]): void {
  const { mock: observed } = mock.method(
    Query.prototype,
    "cursor",
    async function* observing(this: Query<object[]>) {
      observed.restore();
      const rows = this.cursor();
      observeCursors(given);
      for await (const row of rows) {
        given.push(JSON.stringify(row));
        yield row;
      }
    },
  );
}

/** What the queries give while `work` runs, as JSON. */
async function givenDuring(work: () => Promise<void>): Promise<string> {
  const given: string[] = [];
  observeCursors(given);
  const runs = mock.method(Query.prototype, "run").mock;
  await work();
  for (const { result } of runs.calls) {
    given.push(JSON.stringify(await result));
  }
  return given.join("\n");
}

describe("a read of a rollup about one value of its first group", () => {
  let workspace: string;

  beforeEach(() => {
    workspace = randomUUID();
    mock.timers.enable({ apis: ["Date"], now: NOW });
  });

  afterEach(() => {
    mock.restoreAll();
    mock.timers.reset();
  });

  async function read(route?: string | null) {
    const rows = await GetEventRollup(RouteHours, workspace).read({
      filter:
        route === undefined ? [] : [{ field: "route", op: "eq", value: route }],
    });
    return rows.map(
      ({ start, route: of, calls: count }) =>
        `${start.toISOString().slice(0, 13)} ${JSON.stringify(of)} ${count}`,
    );
  }

  it("takes no row of another value out of the database once the days are counted", async () => {
    const others = Array.from({ length: OTHER_ROUTES }, (_, i) => `other-${i}`);
    const stream = GetEventStream(Call, workspace);
    for (const at of [YESTERDAY, TODAY, THIS_HOUR]) {
      await stream.append(calls(at, [ASKED, ...others]));
    }
    await GetEventRollup(RouteHours, workspace).restore(
      [LAST_MONTH, TODAY].flatMap((start) =>
        [ASKED, ...others].map((route) => ({
          start,
          route,
          status: 500,
          calls: 7,
        })),
      ),
    );
    mock.timers.tick(MS_TO_SETTLE);
    await read();

    let rows: string[] = [];
    const given = await givenDuring(async () => {
      rows = await read(ASKED);
    });

    assert.deepEqual(rows, [
      `2026-02-20T00 "${ASKED}" 7`,
      `2026-03-19T10 "${ASKED}" 1`,
      `2026-03-20T00 "${ASKED}" 1`,
      `2026-03-20T00 "${ASKED}" 7`,
      `2026-03-20T12 "${ASKED}" 1`,
    ]);
    assert.ok(given.includes(ASKED));
    assert.equal(given.match(/other-\d+/)?.[0], undefined);
  });

  it("gives the rows of that value alone, whatever the value", async () => {
    const routes = [
      undefined,
      "null",
      "",
      "a.b",
      "$a",
      `quote " and ' and \\`,
      "élan 🚀",
      "__proto__",
    ];
    const stream = GetEventStream(Call, workspace);
    await stream.append(calls(YESTERDAY, [...routes, ...routes]));
    await stream.append(calls(THIS_HOUR, routes));
    mock.timers.tick(MS_TO_SETTLE);
    await read();

    for (const route of routes) {
      const named = JSON.stringify(route ?? null);
      assert.deepEqual(await read(route ?? null), [
        `2026-03-19T10 ${named} 2`,
        `2026-03-20T12 ${named} 1`,
      ]);
    }
    assert.deepEqual(await read("never called"), []);
  });

  it("counts an event that arrives after its day was counted", async () => {
    const stream = GetEventStream(Call, workspace);
    await stream.append(calls(YESTERDAY, [ASKED, "other"]));
    mock.timers.tick(MS_TO_SETTLE);
    assert.deepEqual(await read(ASKED), [`2026-03-19T10 "${ASKED}" 1`]);

    await stream.append(calls(YESTERDAY, [ASKED]));
    assert.deepEqual(await read(ASKED), [`2026-03-19T10 "${ASKED}" 2`]);
    mock.timers.tick(MS_TO_SETTLE);
    assert.deepEqual(await read(ASKED), [`2026-03-19T10 "${ASKED}" 2`]);
    assert.deepEqual(await read(ASKED), [`2026-03-19T10 "${ASKED}" 2`]);
  });
});
