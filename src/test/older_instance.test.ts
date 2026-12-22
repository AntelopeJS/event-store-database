import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import type {
  EventRollupDefinition,
  EventStoreProvider,
  StoredEvent,
} from "@antelopejs/interface-event-store";

import { Bookkeeping } from "../bookkeeping";
import { EventSchemas } from "../event-schemas";
import { CreateProvider } from "../provider";
import { Rollups } from "../rollups";
import { EventStreams } from "../streams";

const MS_PER_MINUTE = 60_000;
const MS_PER_DAY = 86_400_000;
const TODAY = Math.floor(Date.now() / MS_PER_DAY) * MS_PER_DAY;
const NAME = "Ada Lovelace";

type Change = () => Promise<void>;

const daysAgo = (days: number) => new Date(TODAY - days * MS_PER_DAY);

const daysPer = (field: string): EventRollupDefinition<[string]> => ({
  everyMs: MS_PER_DAY,
  groups: { [field]: field },
  figures: { calls: { op: "count" } },
  retention: "forever",
});

const ROUTE_DAYS = { route_days: daysPer("route") };
const USER_DAYS = { user_days: daysPer("userName") };

const callsFiveDaysAgo = (): StoredEvent[] =>
  [NAME, NAME, "bob"].map((userName) => ({
    _id: randomUUID(),
    at: daysAgo(5),
    route: "/",
    userName,
  }));

/** An instance of the project. `around` runs each change of its events. */
function instanceDeclaring(
  stream: string,
  rollups: Record<string, EventRollupDefinition<[string]>>,
  around: (changeEvents: Change) => Promise<void> = (change) => change(),
): EventStoreProvider {
  class ObservedRollups extends Rollups {
    override purge(
      ...[source, selection, change]: Parameters<Rollups["purge"]>
    ) {
      return super.purge(source, selection, () => around(change));
    }

    override rewrite(
      ...[source, selection, set, change]: Parameters<Rollups["rewrite"]>
    ) {
      return super.rewrite(source, selection, set, () => around(change));
    }
  }
  const open = Bookkeeping();
  const streams = new EventStreams(open);
  const provider = CreateProvider(
    streams,
    new EventSchemas(streams),
    new ObservedRollups(open),
  );
  provider.streams.register(stream, {
    name: stream,
    scope: "workspace",
    timeField: "at",
    fields: {
      at: { type: "date", filterable: true },
      route: { type: "string", filterable: false },
      userName: { type: "string", filterable: true },
    },
    rollups,
    retention: "forever",
  });
  return provider;
}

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
    const rows = await instance.readRollup(
      { stream, tenantId, rollup: "user_days", filter: [] },
      {
        groupBy: ["start", "userName"],
        order: [
          { field: "start", direction: "asc" },
          { field: "userName", direction: "asc" },
        ],
      },
    );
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
