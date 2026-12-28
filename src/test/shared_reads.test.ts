import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import { setImmediate } from "node:timers/promises";
import { Query, Schema, Selection } from "@antelopejs/interface-database";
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

import { Bookkeeping } from "../bookkeeping";

const READS = 11;
const VISITS = "shared_visits";
const MS_PER_DAY = 86_400_000;
const NOW = new Date("2026-03-10T12:30:00.000Z");
const TODAY = new Date("2026-03-10T00:00:00.000Z");
const YESTERDAY = new Date("2026-03-09T00:00:00.000Z");

@RegisterEventStream(VISITS, { retention: "forever" })
class Visit extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare member: string;
  @EventField("string") declare page: string;
}

const MemberDays = RegisterEventRollup(Visit, "member_days", {
  every: "day",
  groupBy: { name: "member" },
  figures: { visits: "count" },
  retention: "forever",
});

const PageDays = RegisterEventRollup(Visit, "page_days", {
  every: "day",
  groupBy: { name: "page" },
  figures: { visits: "count" },
  retention: "forever",
});

type Range = { from?: Date; to?: Date };
type Row = { start: Date; name: string | null; visits: number };

const shown = ({ start, name, visits }: Row) =>
  `${start.toISOString().slice(0, 10)} ${name} ${visits}`;

async function membersOf(workspace: string, range?: Range): Promise<string[]> {
  return (await GetEventRollup(MemberDays, workspace).read(range)).map(shown);
}

async function pagesOf(workspace: string): Promise<string[]> {
  return (await GetEventRollup(PageDays, workspace).read()).map(shown);
}

async function workspaceOf(member: string): Promise<string> {
  const workspace = randomUUID();
  await GetEventStream(Visit, workspace).append([
    { at: YESTERDAY, member, page: "/a" },
    { at: YESTERDAY, member, page: "/b" },
    { at: TODAY, member, page: "/a" },
  ]);
  return workspace;
}

function gate() {
  let open: () => void = () => undefined;
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { open, opened };
}

function holdFirstCountOnceRead(end: () => void = () => undefined) {
  const counted = gate();
  const released = gate();
  mock.method(
    Query.prototype,
    "cursor",
    async function* held(this: Query<unknown>) {
      yield* this.cursor();
      counted.open();
      await released.opened;
      end();
    },
    { times: 1 },
  );
  return { counted: counted.opened, release: released.open };
}

function holdFirstDelete() {
  const listed = gate();
  const released = gate();
  mock.method(
    Selection.prototype,
    "delete",
    function held(this: Selection<unknown>) {
      const deletion = this.delete();
      mock.method(
        deletion,
        "run",
        async () => {
          listed.open();
          await released.opened;
          return deletion.run();
        },
        { times: 1 },
      );
      return deletion;
    },
    { times: 1 },
  );
  return { listed: listed.opened, release: released.open };
}

async function addVisitBehindTheStore(workspace: string): Promise<void> {
  await Schema.list()
    .get("event-store")
    ?.instance(workspace)
    .table(VISITS)
    .insert({ _id: randomUUID(), at: YESTERDAY, member: "ada", page: "/a" })
    .run();
}

describe("reads of a rollup that start together", () => {
  beforeEach(() => {
    mock.timers.enable({ apis: ["Date"], now: NOW });
  });

  afterEach(() => {
    mock.timers.reset();
    mock.restoreAll();
  });

  it("count the events once", async () => {
    const [alone, shared] = [
      await workspaceOf("ada"),
      await workspaceOf("ada"),
    ];
    const counts = mock.method(Query.prototype, "cursor").mock;
    const rows = await membersOf(alone);
    const countsOfOne = counts.callCount();
    counts.resetCalls();

    const answers = await Promise.all(
      Array.from({ length: READS }, () => membersOf(shared)),
    );

    assert.deepEqual(rows, ["2026-03-09 ada 2", "2026-03-10 ada 1"]);
    assert.deepEqual(
      answers,
      Array.from({ length: READS }, () => rows),
    );
    assert.equal(counts.callCount(), countsOfOne);
  });

  it("never get the rows of another workspace, rollup or range", async () => {
    const [adas, bobs] = [await workspaceOf("ada"), await workspaceOf("bob")];

    assert.deepEqual(
      await Promise.all([
        membersOf(adas, { from: TODAY }),
        membersOf(adas, { to: TODAY }),
        membersOf(adas),
        membersOf(bobs),
        pagesOf(adas),
      ]),
      [
        ["2026-03-10 ada 1"],
        ["2026-03-09 ada 2"],
        ["2026-03-09 ada 2", "2026-03-10 ada 1"],
        ["2026-03-09 bob 2", "2026-03-10 bob 1"],
        ["2026-03-09 /a 1", "2026-03-09 /b 1", "2026-03-10 /a 1"],
      ],
    );
  });

  it("never get a name that a rewrite erased before they started", async () => {
    const workspace = await workspaceOf("ada");
    const { counted, release } = holdFirstCountOnceRead();
    const older = membersOf(workspace);
    await counted;

    await GetEventStream(Visit, workspace).rewrite({
      filter: [{ field: "member", op: "eq", value: "ada" }],
      set: { member: "erased" },
    });
    const newer = [membersOf(workspace), membersOf(workspace)];
    await setImmediate();
    release();

    assert.ok((await older).includes("2026-03-09 ada 2"));
    assert.deepEqual(
      await Promise.all(newer),
      newer.map(() => ["2026-03-09 erased 2", "2026-03-10 erased 1"]),
    );
  });

  it("get an event that was stored before they started, while an older count goes on", async () => {
    const workspace = await workspaceOf("ada");
    const { counted, release } = holdFirstCountOnceRead();
    const older = [membersOf(workspace), membersOf(workspace)];
    await counted;

    await GetEventStream(Visit, workspace).append([
      { at: YESTERDAY, member: "ada", page: "/c" },
    ]);
    const newer = membersOf(workspace);
    await setImmediate();
    release();

    assert.deepEqual(
      await Promise.all(older),
      older.map(() => ["2026-03-09 ada 2", "2026-03-10 ada 1"]),
    );
    assert.deepEqual(await newer, ["2026-03-09 ada 3", "2026-03-10 ada 1"]);
  });

  it("do not wait for ever for an older one that hangs", async () => {
    const workspace = await workspaceOf("ada");
    const { counted, release } = holdFirstCountOnceRead();
    const older = membersOf(workspace);
    await counted;

    mock.timers.reset();
    mock.timers.enable({ apis: ["Date", "setTimeout"], now: NOW });
    const newer = membersOf(workspace);
    await setImmediate();
    mock.timers.tick(10_000);
    mock.timers.reset();
    mock.timers.enable({ apis: ["Date"], now: NOW });

    assert.deepEqual(await newer, ["2026-03-09 ada 2", "2026-03-10 ada 1"]);
    release();
    await older;
  });

  it("are not failed by an older one that fails", async () => {
    const workspace = await workspaceOf("ada");
    const { counted, release } = holdFirstCountOnceRead(() => {
      throw new Error("connection lost");
    });
    const older = membersOf(workspace);
    await counted;

    const newer = membersOf(workspace);
    await setImmediate();
    release();

    await assert.rejects(older, /connection lost/);
    assert.deepEqual(await newer, ["2026-03-09 ada 2", "2026-03-10 ada 1"]);
  });
});

describe("reads of different ranges of a rollup that start together", () => {
  beforeEach(() => {
    mock.timers.enable({ apis: ["Date"], now: NOW });
  });

  afterEach(() => {
    mock.timers.reset();
    mock.restoreAll();
  });

  it("count the running hour fewer times than once each", async () => {
    const workspace = await workspaceOf("ada");
    await GetEventStream(Visit, workspace).append([
      { at: NOW, member: "ada", page: "/a" },
    ]);
    mock.timers.tick(10 * 60_000);
    await membersOf(workspace);
    const counts = mock.method(Query.prototype, "cursor").mock;
    const from = Array.from(
      { length: READS },
      (_, days) => new Date(TODAY.getTime() - days * MS_PER_DAY),
    );

    const answers = await Promise.all(
      from.map((from) => membersOf(workspace, { from })),
    );

    assert.deepEqual(answers[0], ["2026-03-10 ada 2"]);
    assert.deepEqual(answers[READS - 1], [
      "2026-03-09 ada 2",
      "2026-03-10 ada 2",
    ]);
    const { length: counted } = counts.calls;
    assert.ok(counted > 0 && counted < READS, `${counted} counts`);
  });
});

describe("the days that a read stores while another deletes the outdated ones", () => {
  let workspace: string;

  beforeEach(async () => {
    mock.timers.enable({ apis: ["Date"], now: NOW });
    workspace = await workspaceOf("ada");
    mock.timers.tick(10 * 60_000);
  });

  afterEach(() => {
    mock.timers.reset();
    mock.restoreAll();
  });

  it("stay when the other one reads another rollup", async () => {
    await membersOf(workspace);
    await pagesOf(workspace);
    await GetEventStream(Visit, workspace).append([
      { at: YESTERDAY, member: "ada", page: "/a" },
    ]);
    mock.timers.tick(10 * 60_000);
    const { listed, release } = holdFirstDelete();
    const other = membersOf(workspace);
    await listed;

    const pages = await pagesOf(workspace);
    release();
    await other;
    await addVisitBehindTheStore(workspace);

    assert.deepEqual(pages, [
      "2026-03-09 /a 2",
      "2026-03-09 /b 1",
      "2026-03-10 /a 1",
    ]);
    assert.deepEqual(await pagesOf(workspace), pages);
  });

  it("stay when the other one counted the same rollup before a purge", async () => {
    const { counted, release: store } = holdFirstCountOnceRead();
    const other = membersOf(workspace, { to: TODAY });
    await counted;
    await GetEventStream(Visit, workspace).purge({ to: new Date(0) });
    const { listed, release } = holdFirstDelete();
    store();
    await listed;

    const range = { from: YESTERDAY, to: TODAY };
    const members = await membersOf(workspace, range);
    release();
    await other;
    await addVisitBehindTheStore(workspace);

    assert.deepEqual(members, ["2026-03-09 ada 2"]);
    assert.deepEqual(await membersOf(workspace, range), members);
  });
});

describe("the outdated days of a rollup", () => {
  const workspace = randomUUID();

  beforeEach(() => {
    mock.timers.enable({ apis: ["Date"], now: NOW });
  });

  afterEach(async function leaveNothingForTheCopySuites() {
    await GetEventStream(Visit, workspace).purge({ from: new Date(0) });
    mock.timers.reset();
  });

  it("go once another rollup is read, however many changes they were counted after", async () => {
    const visits = GetEventStream(Visit, workspace);
    const onEachDay = Array.from({ length: 501 }, (_, days) => ({
      at: new Date(YESTERDAY.getTime() - days * MS_PER_DAY),
      member: "ada",
      page: "/a",
    }));
    await visits.append(onEachDay);
    mock.timers.tick(10 * 60_000);
    await pagesOf(workspace);
    const notes = await Bookkeeping()();
    const daysOfPages = notes
      .table("counted_spans")
      .filter((span) => span.key("tenant").eq(workspace))
      .filter((span) => span.key("rollup").eq("page_days"))
      .filter((span) => span.key("start").lt(TODAY));
    assert.ok((await daysOfPages.count().run()) >= onEachDay.length);

    await visits.append(onEachDay);
    mock.timers.tick(10 * 60_000);
    await membersOf(workspace);

    assert.equal(await daysOfPages.count().run(), 0);
  });
});
