import assert from "node:assert/strict";
import { type ChildProcess, fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import path from "node:path";

import { callsPerDay, instanceDeclaring } from "./helpers/declaring-instance";
import type { NightlyInstance, SentStream } from "./helpers/nightly-instance";

const NIGHTLY_INSTANCE = path.resolve("dist/test/helpers/nightly-instance.js");
const MS_PER_DAY = 86_400_000;
const ROUNDS = 3;

/** The noon after a night that no other test has. */
const NOW = (Math.floor(Date.now() / MS_PER_DAY) + 200.5) * MS_PER_DAY;
const AGES_IN_DAYS = [100, 60, 1];
const SHORT = { days: 30 };
const LONG = { days: 90 };
const FOREVER = "forever";

/** What each of the two instances declares. A name left out is not declared. */
interface Case {
  first?: SentStream;
  second?: SentStream;
}

const CASES = {
  only_first: { first: { retention: SHORT } },
  only_second: { second: { retention: SHORT } },
  longer_first: { first: { retention: LONG }, second: { retention: SHORT } },
  longer_second: { first: { retention: SHORT }, second: { retention: LONG } },
  longer_read: {
    first: { retention: { read: SHORT } },
    second: { retention: { read: LONG } },
  },
  forever_second: {
    first: { retention: SHORT },
    second: { retention: FOREVER },
  },
  failing_second: {
    first: { retention: SHORT },
    second: { retention: { read: "fails" } },
  },
  own_rollups: {
    first: { retention: FOREVER, rollups: { a_days: SHORT } },
    second: { retention: FOREVER, rollups: { b_days: SHORT } },
  },
  shared_rollup: {
    first: { retention: FOREVER, rollups: { a_days: SHORT } },
    second: { retention: FOREVER, rollups: { a_days: LONG } },
  },
  undeclared: {},
} satisfies Record<string, Case>;

const ROLLUPS = ["a_days", "b_days"];

const daysAgo = (days: number) =>
  new Date((Math.floor(NOW / MS_PER_DAY) - days) * MS_PER_DAY);

const declaredBy = (instance: keyof Case) =>
  Object.fromEntries(
    Object.entries<Case>(CASES).flatMap(([stream, declared]) => {
      const sent = declared[instance];
      return sent ? [[stream, sent] as const] : [];
    }),
  );

async function started(streams: Record<string, SentStream>) {
  const child = fork(NIGHTLY_INSTANCE);
  const instance: NightlyInstance = { now: NOW, streams };
  child.send(instance);
  await once(child, "message");
  return child;
}

async function checkForTheNight(instance: ChildProcess): Promise<void> {
  instance.send("check");
  await once(instance, "message");
}

/** The ages in days of the events and of the kept rows of a stream. */
interface Ages {
  events: number[];
  a_days: number[];
  b_days: number[];
}

/** A stream with an event and a kept row of each rollup for each age. */
class AgedStream {
  private readonly partition: { stream: string; tenantId: string };
  private readonly instance;

  constructor(stream: string) {
    this.partition = { stream, tenantId: randomUUID() };
    this.instance = instanceDeclaring(
      stream,
      Object.fromEntries(ROLLUPS.map((name) => [name, callsPerDay()])),
    );
  }

  async fill(): Promise<void> {
    await this.instance.append(
      this.partition,
      AGES_IN_DAYS.map((age) => ({
        _id: String(age),
        at: daysAgo(age),
        route: "/",
      })),
    );
    for (const rollup of ROLLUPS) {
      await this.instance.writeKeptRows(
        this.partition,
        rollup,
        AGES_IN_DAYS.map((age) => ({
          start: daysAgo(age),
          groups: { route: "/" },
          figures: { calls: age },
        })),
      );
    }
  }

  async ages(): Promise<Ages> {
    const events = await this.instance.read(
      { ...this.partition, filter: [] },
      { sort: { field: "at", direction: "asc" }, offset: 0, limit: 10 },
    );
    const keptIn = async (rollup: string) => {
      const rows = await this.instance.readKeptRows(
        { ...this.partition, rollup, filter: [] },
        10,
      );
      return rows
        .map(({ figures }) => Number(figures.calls))
        .sort((left, right) => right - left);
    };
    return {
      events: events.map(({ _id }) => Number(_id)),
      a_days: await keptIn("a_days"),
      b_days: await keptIn("b_days"),
    };
  }
}

describe("a night with two instances that declare other retentions", () => {
  const streams = new Map(
    Object.keys(CASES).map((name) => [name, new AgedStream(name)]),
  );
  const untouched = {
    events: AGES_IN_DAYS,
    a_days: AGES_IN_DAYS,
    b_days: AGES_IN_DAYS,
  };

  async function assertAges(
    stream: keyof typeof CASES,
    expected: Partial<Ages>,
  ): Promise<void> {
    assert.deepEqual(await streams.get(stream)?.ages(), {
      ...untouched,
      ...expected,
    });
  }

  before(async () => {
    for (const stream of streams.values()) await stream.fill();
    const instances = [
      await started(declaredBy("first")),
      await started(declaredBy("second")),
    ];
    for (let round = 0; round < ROUNDS; round += 1) {
      for (const instance of instances) await checkForTheNight(instance);
    }
    for (const instance of instances) instance.kill();
  });

  it("purges the events of a stream that only one of them declares", async () => {
    await assertAges("only_first", { events: [1] });
    await assertAges("only_second", { events: [1] });
  });

  it("purges the kept rows of a rollup that only one of them declares", async () => {
    await assertAges("own_rollups", { a_days: [1], b_days: [1] });
  });

  it("applies the longer retention of a stream, whichever instance declares it", async () => {
    await assertAges("longer_first", { events: [60, 1] });
    await assertAges("longer_second", { events: [60, 1] });
    await assertAges("longer_read", { events: [60, 1] });
  });

  it("applies the longer retention of a rollup", async () => {
    await assertAges("shared_rollup", { a_days: [60, 1] });
  });

  it("deletes nothing of a stream that one of them keeps forever", async () => {
    await assertAges("forever_second", {});
  });

  it("deletes nothing of a stream whose retention one of them fails to read", async () => {
    await assertAges("failing_second", {});
  });

  it("deletes nothing of a stream that none of them declares", async () => {
    await assertAges("undeclared", {});
  });
});
