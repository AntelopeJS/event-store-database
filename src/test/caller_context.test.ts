import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { mock } from "node:test";
import {
  type WriteEvent,
  WriteObservers,
} from "@antelopejs/interface-database";
import {
  ApplyEventRetention,
  EventField,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
} from "@antelopejs/interface-event-store";

import { memberDaysOf, signInsOf } from "./helpers/sign-ins";

const MS_PER_DAY = 86_400_000;
const member = new AsyncLocalStorage<string>();

/** Declares a stream that no call on another one has stored the declaration of. */
function declareVisits(onRetentionRead: () => void) {
  @RegisterEventStream("visits", {
    retention: () => {
      onRetentionRead();
      return { days: 30 };
    },
  })
  class Visit extends ProjectEvent {
    @TimeField() declare at: Date;
    @EventField("string") declare name: string;
  }
  return GetEventStream(Visit);
}

describe("calls made in the request of a member", () => {
  const writes = new Set<string>();
  const observe = ({ table, operation }: WriteEvent) => {
    writes.add(`${table} ${operation} by ${member.getStore() ?? "nobody"}`);
  };

  before(() => WriteObservers.register(observe));
  beforeEach(() => writes.clear());
  after(() => WriteObservers.unregister(observe));

  it("write outside of that request, and read the retention inside", async () => {
    const retentionReaders: (string | undefined)[] = [];
    const visits = declareVisits(() => {
      retentionReaders.push(member.getStore());
    });

    await member.run("Ada", async () => {
      await visits.append([
        { _id: "v1", at: new Date("2020-01-01T00:00:00.000Z"), name: "Ada" },
      ]);
      await visits.rewrite({
        filter: [{ field: "_id", op: "eq", value: "v1" }],
        set: { name: "" },
      });
      await ApplyEventRetention();
      assert.equal(member.getStore(), "Ada");
    });

    assert.deepEqual([...writes].sort(), [
      "purges insert by nobody",
      "purges update by nobody",
      "streams upsert by nobody",
      "visits delete by nobody",
      "visits insert by nobody",
      "visits update by nobody",
    ]);
    assert.deepEqual(retentionReaders, ["Ada"]);
  });

  it("write the figures of a rollup outside of that request too", async () => {
    const signIns = signInsOf("caller-context");
    mock.timers.enable({ apis: ["Date"], now: Date.now() });

    await member
      .run("Ada", async () => {
        await signIns.append(
          [50, 5].map((days) => ({
            at: new Date(Date.now() - days * MS_PER_DAY),
            member: "bob",
          })),
        );
        mock.timers.tick(MS_PER_DAY);
        await memberDaysOf("caller-context");
        await ApplyEventRetention();
        await signIns.rewrite({
          filter: [{ field: "member", op: "eq", value: "bob" }],
          set: { member: "erased" },
        });
      })
      .finally(() => mock.timers.reset());

    const byAda = [...writes].filter((write) => !write.endsWith("by nobody"));
    const tables = new Set([...writes].map((write) => write.split(" ")[0]));
    assert.deepEqual(byAda, []);
    for (const table of [
      "counted_spans",
      "event_changes",
      "kept_rows",
      "purges",
    ]) {
      assert.ok(tables.has(table), table);
    }
  });
});
