import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import path from "node:path";
import { mock } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { WriteObservers } from "@antelopejs/interface-database";
import { ApplyEventRetention } from "@antelopejs/interface-event-store";

import { Bookkeeping } from "../bookkeeping";
import { NightlyPurge } from "../nightly-purge";
import { givenDuring } from "./helpers/given-rows";
import { DIED_ON_WRITE, memberDaysOf, signInsOf } from "./helpers/sign-ins";

const MS_PER_MINUTE = 60_000;
const MS_PER_DAY = 86_400_000;

const NAME_NO_ID_CONTAINS = "Ada Lovelace";
const OTHER_INSTANCE = path.resolve("dist/test/helpers/other-instance.js");

const STARTED_AT = Date.now();
const daysAgo = (days: number) => new Date(STARTED_AT - days * MS_PER_DAY);
const dayOf = (days: number) => daysAgo(days).toISOString().slice(0, 10);

async function startWaitingInstance(
  workspace: string,
  options: Record<string, string> = {},
): Promise<() => Promise<string | number>> {
  const child = fork(OTHER_INSTANCE, {
    env: { ...process.env, WORKSPACE: workspace, ...options },
    stdio: ["ignore", "ignore", "inherit", "ipc"],
  });
  const ended = new Promise<string | number>((resolve, reject) => {
    child.on("error", reject);
    child.on("exit", (code, signal) => resolve(signal ?? code ?? "unknown"));
  });
  await Promise.race([once(child, "message"), ended]);
  return async () => {
    child.send("work");
    return ended;
  };
}

async function readOnceChangesAreOver(workspace: string): Promise<string[]> {
  mock.timers.tick(10 * MS_PER_MINUTE);
  return memberDaysOf(workspace);
}

async function notesOn(
  workspace: string,
  table: "kept_rows" | "counted_spans" | "event_changes",
) {
  const notes = await (await Bookkeeping()()).table(table).run();
  return notes.filter(({ tenant }) => tenant === workspace);
}

async function applyNightly(): Promise<void> {
  await new NightlyPurge(Bookkeeping(), 3).runOnce(new Date());
}

describe("figures kept from one read to the next", () => {
  let workspace: string;

  beforeEach(async () => {
    workspace = randomUUID();
    mock.timers.enable({ apis: ["Date"], now: Date.now() });
    await signInsOf(workspace).append([
      { at: daysAgo(6), member: "ada", ms: 10 },
      { at: daysAgo(6), member: "bob" },
      { at: daysAgo(5), member: "ada", ms: 30 },
      { at: daysAgo(0), member: "ada", ms: 50 },
    ]);
  });

  afterEach(() => {
    mock.timers.reset();
  });

  it("are counted once while nothing changes them", async () => {
    const writes = new Set<string>();
    const observe = ({ table }: { table: string }) => writes.add(table);
    WriteObservers.register(observe);
    try {
      const first = await readOnceChangesAreOver(workspace);
      assert.deepEqual(first, [
        `${dayOf(6)} ada: 1, 10`,
        `${dayOf(6)} bob: 1, null`,
        `${dayOf(5)} ada: 1, 30`,
        `${dayOf(0)} ada: 1, 50`,
      ]);
      assert.deepEqual([...writes], ["counted_spans"]);

      writes.clear();
      assert.deepEqual(await memberDaysOf(workspace), first);
      assert.deepEqual([...writes], []);
    } finally {
      WriteObservers.unregister(observe);
    }
  });

  it("are counted again as soon as their events change", async () => {
    const signIns = signInsOf(workspace);
    const today = `${dayOf(0)} ada: 1, 50`;
    await readOnceChangesAreOver(workspace);

    await signIns.append([{ at: daysAgo(5), member: "ada", ms: 40 }]);
    assert.deepEqual(await memberDaysOf(workspace), [
      `${dayOf(6)} ada: 1, 10`,
      `${dayOf(6)} bob: 1, null`,
      `${dayOf(5)} ada: 2, 35`,
      today,
    ]);

    await readOnceChangesAreOver(workspace);
    await signIns.purge({
      filter: [{ field: "member", op: "eq", value: "bob" }],
    });
    assert.deepEqual(await memberDaysOf(workspace), [
      `${dayOf(6)} ada: 1, 10`,
      `${dayOf(5)} ada: 2, 35`,
      today,
    ]);
  });

  it("are counted again after an instance that died on its append", async () => {
    await readOnceChangesAreOver(workspace);

    const work = await startWaitingInstance(workspace, {
      MEMBER: "eve",
      SIGNED_IN_AT: daysAgo(5).toISOString(),
      LAST_WRITE: "sign_ins insert",
    });

    assert.equal(await work(), DIED_ON_WRITE);
    const counted = await readOnceChangesAreOver(workspace);
    assert.ok(counted.includes(`${dayOf(5)} eve: 1, null`), counted.join("\n"));
  });

  it("stay right once the nightly purge forgets the changes of their events", async () => {
    const at = daysAgo(0);
    const day = dayOf(0);
    mock.timers.tick(2 * MS_PER_DAY);
    const before = await readOnceChangesAreOver(workspace);
    assert.equal(before.at(-1), `${day} ada: 1, 50`);
    await signInsOf(workspace).append([{ at, member: "ada", ms: 70 }]);

    mock.timers.tick(2 * MS_PER_DAY);
    await applyNightly();

    assert.deepEqual(await notesOn(workspace, "event_changes"), []);
    const after = await memberDaysOf(workspace);
    assert.equal(after.at(-1), `${day} ada: 2, 60`);
  });
});

describe("figures that an instance holds in memory", () => {
  let workspace: string;
  let at: Date;
  let held: string[];
  let replaced: string[];

  beforeEach(async () => {
    workspace = randomUUID();
    mock.timers.enable({ apis: ["Date"], now: Date.now() });
    at = new Date();
    const day = at.toISOString().slice(0, 10);
    held = [`${day} ada: 1, 50`, `${day} bob: 1, null`];
    replaced = [`${day} ada: 2, 60`, `${day} bob: 1, null`];
    await signInsOf(workspace).append([
      { at, member: "ada", ms: 50 },
      { at, member: "bob" },
    ]);
    mock.timers.tick(2 * MS_PER_DAY);
    await memberDaysOf(workspace);
    assert.deepEqual(await memberDaysOf(workspace), held);
  });

  afterEach(() => {
    mock.timers.reset();
    mock.restoreAll();
  });

  async function replaceThem(): Promise<void> {
    await signInsOf(workspace).append([{ at, member: "ada", ms: 70 }]);
    assert.deepEqual(await readOnceChangesAreOver(workspace), replaced);
  }

  it("are not downloaded again", async () => {
    const given = await givenDuring(async () => {
      assert.deepEqual(await memberDaysOf(workspace), held);
    });
    assert.ok(!given.includes("bob"), given);
  });

  it("give way to those that an earlier release stores under the same `part`", async () => {
    const spans = (await Bookkeeping()()).table("counted_spans");
    const ofWorkspace = spans.filter((span) =>
      span.key("tenant").eq(workspace),
    );
    const before = await ofWorkspace.run();
    await replaceThem();
    for (const { _id, part } of before) {
      await spans.get(_id).update({ part }).run();
    }

    assert.deepEqual(await memberDaysOf(workspace), replaced);
  });

  it("never come back once the nightly purge forgets the change that replaced them", async () => {
    await replaceThem();
    mock.timers.tick(3 * MS_PER_DAY);
    await applyNightly();

    assert.deepEqual(await notesOn(workspace, "event_changes"), []);
    for (let read = 0; read < 3; read++) {
      assert.deepEqual(await memberDaysOf(workspace), replaced);
    }
  });
});

describe("figures of a member that a rewrite erases", () => {
  let workspace: string;

  beforeEach(async () => {
    workspace = randomUUID();
    mock.timers.enable({ apis: ["Date"], now: Date.now() });
    await signInsOf(workspace).append([
      { at: daysAgo(50), member: NAME_NO_ID_CONTAINS },
      { at: daysAgo(6), member: NAME_NO_ID_CONTAINS },
    ]);
    await ApplyEventRetention();
    await readOnceChangesAreOver(workspace);
  });

  afterEach(async function leaveNothingForTheCopySuites() {
    await signInsOf(workspace).purge({ from: daysAgo(50) });
    mock.timers.reset();
  });

  async function erase(): Promise<void> {
    await signInsOf(workspace).rewrite({
      filter: [{ field: "member", op: "eq", value: NAME_NO_ID_CONTAINS }],
      set: { member: "nobody" },
    });
  }

  async function assertErased(): Promise<void> {
    const rows = JSON.stringify([
      await notesOn(workspace, "kept_rows"),
      await notesOn(workspace, "counted_spans"),
    ]);
    assert.ok(
      rows.includes("nobody") && !rows.includes(NAME_NO_ID_CONTAINS),
      rows,
    );
  }

  it("keep no trace of the name", async () => {
    await erase();
    await assertErased();
  });

  it("keep no trace of it when reads count them meanwhile", async () => {
    const others = Array.from({ length: 5000 }, (_, index) => ({
      at: daysAgo(1 + (index % 10)),
      member: "bob",
    }));
    for (const delayMs of [0, 2, 5, 10, 20]) {
      await signInsOf(workspace).append([
        ...others.splice(0, 1000),
        { at: daysAgo(50), member: NAME_NO_ID_CONTAINS },
        { at: daysAgo(12), member: NAME_NO_ID_CONTAINS },
      ]);
      await ApplyEventRetention();
      mock.timers.tick(10 * MS_PER_MINUTE);
      const reading = memberDaysOf(workspace);
      await sleep(delayMs);
      await erase();
      await reading;
      await assertErased();
    }
  });

  it("keep no trace of it the night after a read that died meanwhile", async () => {
    await signInsOf(workspace).append([
      { at: daysAgo(0), member: NAME_NO_ID_CONTAINS },
    ]);
    mock.timers.tick(2 * MS_PER_DAY);
    await readOnceChangesAreOver(workspace);
    const notes = await Bookkeeping()();
    const counted = await notesOn(workspace, "counted_spans");
    await erase();
    await notes.table("counted_spans").insert(counted).run();
    await assert.rejects(assertErased());

    mock.timers.tick(MS_PER_DAY);
    await applyNightly();

    await assertErased();
  });
});

describe("retention applied by several instances", () => {
  let workspace: string;
  let figures: string[];

  beforeEach(async () => {
    workspace = randomUUID();
    await signInsOf(workspace).append([
      { at: daysAgo(51), member: "ada", ms: 10 },
      { at: daysAgo(51), member: "ada", ms: 40 },
      { at: daysAgo(50), member: "ada", ms: 5 },
      { at: daysAgo(50), member: "bob" },
      { at: daysAgo(5), member: "bob", ms: 7 },
    ]);
    figures = [
      `${dayOf(51)} ada: 2, 25`,
      `${dayOf(50)} ada: 1, 5`,
      `${dayOf(50)} bob: 1, null`,
      `${dayOf(5)} bob: 1, 7`,
    ];
  });

  afterEach(() => {
    mock.timers.reset();
  });

  it("keeps each figure once, at any moment, when several apply it at the same time", async () => {
    const days = Array.from({ length: 28 }, (_, index) => 49 - index);
    await signInsOf(workspace).append(
      days.map((day) => ({ at: daysAgo(day), member: "ada", ms: day })),
    );
    const instances = [
      await startWaitingInstance(workspace),
      await startWaitingInstance(workspace),
      await startWaitingInstance(workspace),
    ];

    const all = [
      ...figures.slice(0, 3),
      ...days.map((day) => `${dayOf(day)} ada: 1, ${day}`),
      ...figures.slice(3),
    ];

    const working = new Set(instances);
    const ends = Promise.all(
      instances.map((work) => work().finally(() => working.delete(work))),
    );
    while (working.size > 0) {
      assert.deepEqual(await memberDaysOf(workspace), all);
    }

    assert.deepEqual(await ends, [0, 0, 0]);
    assert.equal(await signInsOf(workspace).count(), 1);
    assert.deepEqual(await memberDaysOf(workspace), all);
  });

  for (const lastWrite of ["kept_rows insert", "sign_ins delete"]) {
    it(`goes on after an instance that died on its ${lastWrite}`, async () => {
      const work = await startWaitingInstance(workspace, {
        LAST_WRITE: lastWrite,
      });
      assert.equal(await work(), DIED_ON_WRITE);
      assert.ok((await signInsOf(workspace).count()) > 1);
      assert.deepEqual(await memberDaysOf(workspace), figures);

      mock.timers.enable({ apis: ["Date"], now: Date.now() });
      mock.timers.tick(2 * MS_PER_MINUTE);
      await ApplyEventRetention();

      assert.equal(await signInsOf(workspace).count(), 1);
      assert.deepEqual(await memberDaysOf(workspace), figures);
    });
  }
});
