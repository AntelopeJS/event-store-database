import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
  EventField,
  GetEventRollup,
  GetEventStream,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";
import { Client } from "pg";

import { TEST_DATABASE } from "./helpers/test-database";

const TEN_MINUTES_MS = 600_000;
const DAYS = ["2026-03-01", "2026-03-02"];
const [FIRST_DAY, LAST_DAY] = DAYS;

@RegisterEventStream("contended_orders", { retention: "forever" })
class Order extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare shop: string;
}

const ShopDays = RegisterEventRollup(Order, "shop_days", {
  every: "day",
  groupBy: { shop: "shop" },
  figures: { orders: "count" },
  retention: "forever",
});

const ordersOf = (workspace: string) => GetEventStream(Order, workspace);

async function countedOf(workspace: string): Promise<string[]> {
  const rows = await GetEventRollup(ShopDays, workspace).read();
  return rows.map(
    ({ start, orders }) => `${start.toISOString().slice(0, 10)} ${orders}`,
  );
}

/** Another writer of the stored days, which never gives way in a deadlock. */
async function otherWriter(workspace: string) {
  const client = new Client({
    connectionString: process.env.EVENT_STORE_TEST_URL,
  });
  await client.connect();
  await client.query("SET deadlock_timeout = '1min'");
  await client.query("BEGIN");
  return {
    lock: (day: string) =>
      client.query(
        `SELECT 1 FROM "event-store-database".counted_spans WHERE tenant = $1 AND start = $2 FOR UPDATE`,
        [workspace, `${day}T00:00:00.000Z`],
      ),
    async isWaitedFor() {
      for (;;) {
        const { rowCount } = await client.query(
          "SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))",
        );
        if (rowCount) return;
        await sleep(10);
      }
    },
    async end() {
      await client.query("COMMIT");
      await client.end();
    },
  };
}

/** Runs `work` while another writer locks the stored days in the opposite order. */
async function inDeadlock<Result>(
  workspace: string,
  work: () => Promise<Result>,
): Promise<Result> {
  const other = await otherWriter(workspace);
  await other.lock(LAST_DAY);
  const [outcome] = await Promise.allSettled([
    work(),
    other
      .isWaitedFor()
      .then(() => other.lock(FIRST_DAY))
      .finally(() => other.end()),
  ]);
  if (outcome.status === "rejected") throw outcome.reason;
  return outcome.value;
}

describe("two writers that lock the stored days of a rollup in opposite orders", () => {
  let workspace: string;

  before(function () {
    if (TEST_DATABASE !== "postgres") this.skip();
  });

  beforeEach(async () => {
    mock.timers.enable({ apis: ["Date"], now: new Date("2026-03-10") });
    workspace = randomUUID();
    await ordersOf(workspace).append(
      DAYS.map((day) => ({ at: new Date(`${day}T10:00:00.000Z`), shop: "a" })),
    );
    mock.timers.tick(TEN_MINUTES_MS);
    await countedOf(workspace);
  });

  afterEach(() => mock.timers.reset());

  it("do not make a purge fail", async () => {
    await inDeadlock(workspace, () =>
      ordersOf(workspace).purge({ to: new Date(`${LAST_DAY}T00:00:00.000Z`) }),
    );

    assert.deepEqual(await countedOf(workspace), [`${LAST_DAY} 1`]);
  });

  it("do not make a read fail that stores these days again", async () => {
    await ordersOf(workspace).append(
      DAYS.map((day) => ({ at: new Date(`${day}T11:00:00.000Z`), shop: "a" })),
    );
    mock.timers.tick(TEN_MINUTES_MS);

    assert.deepEqual(
      await inDeadlock(workspace, () => countedOf(workspace)),
      DAYS.map((day) => `${day} 2`),
    );
  });
});
