import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import { Schema } from "@antelopejs/interface-database";
import {
  ApplyEventRetention,
  EventField,
  Filterable,
  GetEventRollup,
  GetEventStream,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

const MS_PER_MINUTE = 60_000;
const MS_PER_DAY = 86_400_000;
const TODAY = Math.floor(Date.now() / MS_PER_DAY) * MS_PER_DAY;

const VISITS = "counted_visits";
const LOST = "lost";

@RegisterEventStream(VISITS, {
  retention: { days: 20 },
  storedIn: { schema: VISITS },
})
class Visit extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare page: string;
  @EventField("json") declare origin: { country: string; city: string };
  @EventField("number") declare status: number;
  @EventField("number") declare ms: number;
  @EventField("string") declare visitor: string;
}

const PageDays = RegisterEventRollup(Visit, "page_days", {
  every: "day",
  groupBy: { page: "page", country: "origin.country" },
  figures: {
    visits: "count",
    failures: {
      count: [
        {
          any: [
            { field: "status", op: "gte", value: 500 },
            { field: "status", op: "eq", value: 404 },
          ],
        },
      ],
    },
    totalMs: { sum: "ms" },
  },
  retention: "forever",
});

const daysAgo = (days: number) => new Date(TODAY - days * MS_PER_DAY);

const visit = (days: number, page: string) => ({
  at: daysAgo(days),
  page,
  origin: { country: "be", city: "Liège" },
  status: 200,
  ms: 10,
  visitor: "ada",
});

async function loseEventsBehindTheStore(workspace: string): Promise<void> {
  await Schema.list()
    .get(VISITS)
    ?.instance(workspace)
    .table(VISITS)
    .filter((event) => event.key("page").eq(LOST))
    .delete()
    .run();
}

describe("the stored counts of a rollup", () => {
  let workspace: string;

  async function pageDays(): Promise<string[]> {
    const rows = await GetEventRollup(PageDays, workspace).read();
    return rows.map(({ start, page, country, visits, failures, totalMs }) =>
      [
        (TODAY - start.getTime()) / MS_PER_DAY,
        page,
        country,
        visits,
        failures,
        totalMs,
      ].join(" "),
    );
  }

  beforeEach(async () => {
    workspace = randomUUID();
    mock.timers.enable({ apis: ["Date"], now: Date.now() });
    await GetEventStream(Visit, workspace).append([
      visit(30, "/a"),
      visit(5, "/a"),
      visit(5, LOST),
    ]);
    mock.timers.tick(10 * MS_PER_MINUTE);
    await pageDays();
  });

  afterEach(() => {
    mock.timers.reset();
  });

  const COUNTED = ["5 /a be 1 0 10", "5 lost be 1 0 10"];

  const restoreOnTheirDay = () =>
    GetEventRollup(PageDays, workspace).restore([
      { start: daysAgo(5), page: "/old", country: "fr", visits: 7 },
    ]);

  const leavingThem: [
    what: string,
    change: () => Promise<void>,
    figures: string[],
  ][] = [
    [
      "a restore on their day",
      restoreOnTheirDay,
      ["30 /a be 1 0 10", COUNTED[0], "5 /old fr 7 0 0", COUNTED[1]],
    ],
    [
      "a rewrite of a field that no rollup reads",
      () =>
        GetEventStream(Visit, workspace).rewrite({
          filter: [{ field: "page", op: "eq", value: "/a" }],
          set: { visitor: "nobody" },
        }),
      ["30 /a be 1 0 10", ...COUNTED],
    ],
    [
      "the retention of older events",
      ApplyEventRetention,
      ["30 /a be 1 0 10", ...COUNTED],
    ],
  ];

  for (const [what, change, figures] of leavingThem) {
    it(`outlive ${what}`, async () => {
      await change();
      await loseEventsBehindTheStore(workspace);

      assert.deepEqual(await pageDays(), figures);
      mock.timers.tick(10 * MS_PER_MINUTE);
      assert.deepEqual(await pageDays(), figures);
    });
  }

  it("give way to the events that go on arriving while a restore ends", async () => {
    const visits = GetEventStream(Visit, workspace);
    await visits.append([visit(5, "/a")]);
    await restoreOnTheirDay();
    assert.ok((await pageDays()).includes("5 /a be 2 0 20"));

    await visits.append([visit(5, "/a")]);
    assert.ok((await pageDays()).includes("5 /a be 3 0 30"));
  });

  it("never come back once another restore has replaced them", async () => {
    const restore = (visits: number) =>
      GetEventRollup(PageDays, workspace).restore([
        { start: daysAgo(5), page: "/old", country: "fr", visits },
      ]);
    for (const visits of [7, 9]) {
      await restore(visits);
      for (let read = 0; read < 3; read++) {
        const rows = await pageDays();
        assert.ok(rows.includes(`5 /old fr ${visits} 0 0`), rows.join("\n"));
      }
    }
  });

  const reachingThem: [
    what: string,
    set: Partial<Pick<Visit, "ms" | "origin" | "page" | "status">>,
    figures: string,
  ][] = [
    ["a group", { page: "/b" }, "/b be 1 0 10"],
    [
      "the json field a group reads a path of",
      { origin: { country: "fr", city: "Lille" } },
      "/a fr 1 0 10",
    ],
    ["a field a count filters on", { status: 404 }, "/a be 1 1 10"],
    ["a field a figure sums", { ms: 25 }, "/a be 1 0 25"],
  ];

  for (const [what, set, figures] of reachingThem) {
    it(`give way to a rewrite of ${what}`, async () => {
      await GetEventStream(Visit, workspace).rewrite({
        filter: [{ field: "page", op: "eq", value: "/a" }],
        set,
      });

      const rows = await pageDays();
      assert.ok(rows.includes(`5 ${figures}`), rows.join("\n"));
      assert.ok(rows.includes(`30 ${figures}`), rows.join("\n"));
    });
  }
});
