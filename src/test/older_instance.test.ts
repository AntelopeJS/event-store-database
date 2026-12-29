import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import path from "node:path";
import { mock } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import type {
  EventPartition,
  EventRollupDefinition,
  EventStoreProvider,
  StoredEvent,
} from "@antelopejs/interface-event-store";

import { Bookkeeping } from "../bookkeeping";
import { instanceDeclaring } from "./helpers/declaring-instance";
import type { Expiry } from "./helpers/expiring-instance";

const MS_PER_MINUTE = 60_000;
const MS_PER_HOUR = 3_600_000;
const MS_PER_DAY = 86_400_000;
const TODAY = Math.floor(Date.now() / MS_PER_DAY) * MS_PER_DAY;
const NAME = "Ada Lovelace";
const TRIES = 3;
const EXPIRING_INSTANCE = path.resolve(
  "dist/test/helpers/expiring-instance.js",
);

const daysAgo = (days: number) => new Date(TODAY - days * MS_PER_DAY);

const daysPer = (field: string): EventRollupDefinition<[string]> => ({
  everyMs: MS_PER_DAY,
  groups: { [field]: field },
  figures: { calls: { op: "count" } },
  retention: "forever",
});

const ROUTE_DAYS = { route_days: daysPer("route") };
const ROUTE_HOURS = {
  route_hours: { ...daysPer("route"), everyMs: MS_PER_HOUR },
};
const USER_DAYS = { user_days: daysPer("userName") };
const USER_DAYS_WITH_LAST = {
  user_days: {
    ...USER_DAYS.user_days,
    figures: {
      ...USER_DAYS.user_days.figures,
      last: { op: "max", path: "at" },
    },
  },
} satisfies Record<string, EventRollupDefinition<[string]>>;

const call = (days: number, userName: string): StoredEvent => ({
  _id: randomUUID(),
  at: daysAgo(days),
  route: "/",
  userName,
});

const callsFiveDaysAgo = (): StoredEvent[] =>
  [NAME, NAME, "bob"].map((userName) => call(5, userName));

/** Applies a retention in a process of its own. */
async function expireInAnotherProcess(expiry: Expiry): Promise<void> {
  const child = fork(EXPIRING_INSTANCE);
  child.send(expiry);
  assert.deepEqual(await once(child, "exit"), [0, null]);
}

const userDayRows = (instance: EventStoreProvider, partition: EventPartition) =>
  instance.readRollup(
    { ...partition, rollup: "user_days", filter: [] },
    {
      groupBy: ["start", "userName"],
      order: [
        { field: "start", direction: "asc" },
        { field: "userName", direction: "asc" },
      ],
    },
  );

describe("a rollup that an older instance does not know", () => {
  let stream: string;
  let tenantId: string;

  beforeEach(() => {
    stream = `calls_${randomUUID().slice(0, 8)}`;
    tenantId = randomUUID();
    mock.timers.enable({ apis: ["Date"], now: Date.now() });
  });

  afterEach(() => {
    mock.timers.reset();
  });

  const keep = (instance: EventStoreProvider) =>
    instance.writeKeptRows({ stream, tenantId }, "user_days", [
      {
        start: daysAgo(40),
        groups: { userName: NAME },
        figures: { calls: 7 },
      },
    ]);

  async function userDays(instance: EventStoreProvider): Promise<string[]> {
    const rows = await userDayRows(instance, { stream, tenantId });
    return rows.map(({ start, userName, calls }) =>
      [(TODAY - Number(start)) / MS_PER_DAY, userName, calls].join(" "),
    );
  }

  async function assertNameIsGone(): Promise<void> {
    const notes = await Bookkeeping()();
    const rowsNaming = async (table: "kept_rows" | "counted_spans") => {
      const rows = await notes.table(table).run();
      return rows.filter(
        (row) => row.tenant === tenantId && JSON.stringify(row).includes(NAME),
      ).length;
    };
    assert.deepEqual(
      {
        kept_rows: await rowsNaming("kept_rows"),
        counted_spans: await rowsNaming("counted_spans"),
      },
      { kept_rows: 0, counted_spans: 0 },
    );
  }

  const ofName = () => ({
    stream,
    tenantId,
    filter: [{ field: "userName", op: "eq", value: NAME } as const],
  });

  const erasures: [
    what: string,
    erase: (instance: EventStoreProvider) => Promise<void>,
    kept: string[],
    counted: string[],
  ][] = [
    [
      "rewrite",
      (instance) => instance.rewrite(ofName(), { userName: "nobody" }),
      ["40 nobody 7"],
      ["5 bob 1", "5 nobody 2"],
    ],
    ["purge", (instance) => instance.purge(ofName()), [], ["5 bob 1"]],
  ];

  for (const [what, erase, kept, counted] of erasures) {
    for (const [known, rollups] of [
      ["no rollup", {}],
      ["another rollup", ROUTE_DAYS],
    ] as const) {
      it(`holds no name after a ${what} by one that knows ${known}`, async () => {
        const older = instanceDeclaring(stream, rollups);
        await older.append({ stream, tenantId }, callsFiveDaysAgo());
        const newer = instanceDeclaring(stream, { ...rollups, ...USER_DAYS });
        await keep(newer);
        mock.timers.tick(10 * MS_PER_MINUTE);
        await userDays(newer);

        await erase(older);

        await assertNameIsGone();
        assert.deepEqual(await userDays(newer), [...kept, ...counted]);
      });
    }

    it(`holds no name when it is first read during a ${what}`, async () => {
      const newer = instanceDeclaring(stream, USER_DAYS);
      let isRead = false;
      const older = instanceDeclaring(stream, {}, async (changeEvents) => {
        if (!isRead) {
          await keep(newer);
          mock.timers.tick(10 * MS_PER_MINUTE);
          await userDays(newer);
        }
        isRead = true;
        await changeEvents();
      });
      await older.append({ stream, tenantId }, callsFiveDaysAgo());

      await erase(older);

      await assertNameIsGone();
      assert.deepEqual(await userDays(newer), [...kept, ...counted]);
    });

    it(`is counted again after a ${what} that died once the events had changed`, async () => {
      const older = instanceDeclaring(stream, {}, async (changeEvents) => {
        await changeEvents();
        throw new Error("died");
      });
      await older.append({ stream, tenantId }, callsFiveDaysAgo());
      const newer = instanceDeclaring(stream, USER_DAYS);
      await userDays(newer);

      await assert.rejects(erase(older), /died/);

      assert.deepEqual(await userDays(newer), counted);
    });
  }
});

describe("the rollups that two instances declare at the same time", () => {
  it("are both reached by a rewrite", async () => {
    for (let tried = 0; tried < TRIES; tried += 1) {
      const partition = {
        stream: `calls_${randomUUID().slice(0, 8)}`,
        tenantId: randomUUID(),
      };
      const instances = ["user_days", "caller_days"].map((rollup) => ({
        rollup,
        instance: instanceDeclaring(partition.stream, {
          [rollup]: USER_DAYS.user_days,
        }),
      }));
      const row = { start: daysAgo(40), groups: { userName: NAME } };
      await Promise.all(
        instances.map(({ rollup, instance }) =>
          instance.writeKeptRows(partition, rollup, [
            { ...row, figures: { calls: 7 } },
          ]),
        ),
      );

      await instances[0].instance.rewrite(
        {
          ...partition,
          filter: [{ field: "userName", op: "eq", value: NAME }],
        },
        { userName: "nobody" },
      );

      const kept = await Promise.all(
        instances.map(({ rollup, instance }) =>
          instance.readKeptRows({ ...partition, rollup, filter: [] }, 10),
        ),
      );
      assert.deepEqual(
        kept.flat().map(({ groups }) => groups.userName),
        ["nobody", "nobody"],
      );
    }
  });
});

describe("the retention that an older instance applies", () => {
  let partition: EventPartition;

  beforeEach(() => {
    partition = {
      stream: `calls_${randomUUID().slice(0, 8)}`,
      tenantId: randomUUID(),
    };
  });

  const eventsLeft = (instance: EventStoreProvider) =>
    instance.count({ ...partition, filter: [] });

  for (const [known, before, since] of [
    ["no rollup", {}, USER_DAYS],
    ["another rollup", ROUTE_DAYS, { ...ROUTE_DAYS, ...USER_DAYS }],
    ["fewer figures of the rollup", USER_DAYS, USER_DAYS_WITH_LAST],
  ] as const) {
    it(`leaves the events to a newer one when it knows ${known}`, async () => {
      const older = instanceDeclaring(partition.stream, before);
      await older.append(partition, callsFiveDaysAgo());
      const newer = instanceDeclaring(partition.stream, since);
      const rows = await userDayRows(newer, partition);

      await older.expireEvents(partition, daysAgo(2));
      assert.deepEqual(await userDayRows(newer, partition), rows);

      await newer.expireEvents(partition, daysAgo(2));
      assert.equal(await eventsLeft(newer), 0);
      assert.deepEqual(await userDayRows(newer, partition), rows);
    });
  }

  for (const [declared, rollups] of [
    ["an hourly one", ROUTE_HOURS],
    ["none", {}],
  ] as const) {
    it(`keeps the figures of a daily rollup of a live process when its own declares ${declared}`, async () => {
      const live = instanceDeclaring(partition.stream, USER_DAYS);
      const day = daysAgo(5).getTime();
      await live.append(
        partition,
        [1, 2, 20].map((hour) => ({
          ...call(5, NAME),
          at: new Date(day + hour * MS_PER_HOUR),
        })),
      );
      const rows = await userDayRows(live, partition);
      assert.deepEqual(
        rows.map(({ calls }) => calls),
        [3],
      );

      await expireInAnotherProcess({
        partition,
        rollups,
        nights: [day + 12 * MS_PER_HOUR, daysAgo(2).getTime()],
      });

      assert.equal(await eventsLeft(live), 0);
      assert.deepEqual(await userDayRows(live, partition), rows);
    });
  }

  for (const [known, before, since] of [
    ["no rollup", {}, USER_DAYS],
    ["a rollup", ROUTE_DAYS, { ...ROUTE_DAYS, ...USER_DAYS }],
  ] as const) {
    it(`stops at the day under way when it knows ${known} and a newer one declares one`, async () => {
      const days = Array.from({ length: 60 }, (_, index) => 70 - index);
      const older = instanceDeclaring(partition.stream, before);
      await older.append(
        partition,
        days.map((day) => call(day, "bob")),
      );
      const expiring = older.expireEvents(partition, daysAgo(2));
      while ((await eventsLeft(older)) === days.length) await sleep(1);

      const newer = instanceDeclaring(partition.stream, since);
      const { length: declaredWith } = await userDayRows(newer, partition);
      await expiring;

      const { length: kept } = await userDayRows(newer, partition);
      assert.ok(declaredWith > 2, `${declaredWith} days left to expire`);
      assert.ok(kept >= declaredWith - 1, `${kept} of ${declaredWith} days`);
    });
  }

  it("deletes the events before a bound inside a day when the stream has no rollup", async () => {
    const instance = instanceDeclaring(partition.stream, {});
    const bound = daysAgo(2).getTime() + MS_PER_DAY / 2;
    const at = (_id: string, time: number): StoredEvent => ({
      ...call(0, "bob"),
      _id,
      at: new Date(time),
    });
    await instance.append(partition, [
      at("six days old", daysAgo(6).getTime()),
      at("end of a day", daysAgo(4).getTime() - 1),
      at("start of the next", daysAgo(4).getTime()),
      at("just before the bound", bound - 1),
      at("at the bound", bound),
      at("later that day", bound + 1),
      at("the next day", daysAgo(1).getTime()),
    ]);

    await instance.expireEvents(partition, new Date(bound));

    const events = await instance.read(
      { ...partition, filter: [] },
      { limit: 10, offset: 0, sort: { field: "at", direction: "asc" } },
    );
    assert.deepEqual(
      events.map(({ _id }) => _id),
      ["at the bound", "later that day", "the next day"],
    );
  });

  for (const [when, first, last] of [
    ["the older code starts again after a rollback", ROUTE_DAYS, ROUTE_DAYS],
    ["no instance declares the rollup any more", {}, {}],
  ] as const) {
    it(`goes on, and keeps the figures, once ${when}`, async () => {
      const older = instanceDeclaring(partition.stream, first);
      await older.append(partition, callsFiveDaysAgo());
      const newer = instanceDeclaring(partition.stream, USER_DAYS);
      const rows = await userDayRows(newer, partition);

      const restarted = instanceDeclaring(partition.stream, last);
      await restarted.expireEvents(partition, daysAgo(2));

      assert.equal(await eventsLeft(restarted), 0);
      assert.deepEqual(await userDayRows(newer, partition), rows);
    });
  }
});
