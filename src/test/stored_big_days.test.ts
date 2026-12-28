import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import { Schema } from "@antelopejs/interface-database";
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
const YESTERDAY = new Date("2026-03-19T10:00:00.000Z");
const MS_TO_SETTLE = 10 * 60_000;
const LONG = 250_000;
const VISITS = "big_day_visits";

@RegisterEventStream(VISITS, {
  retention: "forever",
  storedIn: { schema: VISITS },
})
class Visit extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare page: string;
}

const PageDays = RegisterEventRollup(Visit, "page_days", {
  every: "day",
  groupBy: { page: "page" },
  figures: { visits: "count" },
  retention: "forever",
});

const pagesOf = (count: number, character: string, length = LONG) =>
  Array.from(
    { length: count },
    (_, index) => `${index}/${character.repeat(length)}`,
  );

const visitsOf = (pages: readonly string[]) =>
  pages.map((page) => ({ at: YESTERDAY, page }));

describe("a day with many long groups", () => {
  let workspace: string;

  beforeEach(() => {
    workspace = randomUUID();
    mock.timers.enable({ apis: ["Date"], now: NOW });
  });

  afterEach(async function leaveNothingForTheCopySuites() {
    await GetEventStream(Visit, workspace).purge({ from: YESTERDAY });
    mock.timers.reset();
  });

  async function countDayOf(pages: readonly string[]): Promise<void> {
    await GetEventStream(Visit, workspace).append(visitsOf(pages));
    mock.timers.tick(MS_TO_SETTLE);
    await GetEventRollup(PageDays, workspace).read();
  }

  async function givesOneVisitOf(pages: readonly string[]): Promise<boolean> {
    const rows = await GetEventRollup(PageDays, workspace).read();
    const visits = new Map(rows.map((row) => [row.page, row.visits]));
    return (
      rows.length === pages.length &&
      pages.every((page) => visits.get(page) === 1)
    );
  }

  it("is not counted again when its rows take more than 4,000,000 characters", async () => {
    const pages = pagesOf(20, "a");
    await countDayOf(pages);
    await Schema.list()
      .get(VISITS)
      ?.instance(workspace)
      .table(VISITS)
      .filter((event) => event.key("page").ne(pages[0]))
      .delete()
      .run();

    assert.ok(await givesOneVisitOf(pages));
  });

  const tooLongForMongo: [what: string, pagesOfDay: () => string[]][] = [
    ["its rows pass the limit of MongoDB", () => pagesOf(70, "a")],
    ["they pass it in bytes, not in characters", () => pagesOf(24, "語")],
    ["a group and its rows pass it together", () => pagesOf(1, "a", 34 * LONG)],
  ];

  for (const [what, pagesOfDay] of tooLongForMongo) {
    it(`is read right when ${what}`, async () => {
      const pages = pagesOfDay();
      await countDayOf(pages);

      assert.ok(await givesOneVisitOf(pages));
    });
  }
});
