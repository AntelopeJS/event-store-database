import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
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

const member = new AsyncLocalStorage<string>();
const retentionReaders: (string | undefined)[] = [];

@RegisterEventStream("visits", {
  retention: () => {
    retentionReaders.push(member.getStore());
    return { days: 30 };
  },
})
class Visit extends ProjectEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare name: string;
}

describe("calls made in the request of a member", () => {
  const writes = new Set<string>();
  const observe = ({ table, operation }: WriteEvent) => {
    writes.add(`${table} ${operation} by ${member.getStore() ?? "nobody"}`);
  };

  before(() => WriteObservers.register(observe));
  after(() => WriteObservers.unregister(observe));

  it("write outside of that request, and read the retention inside", async () => {
    const visits = GetEventStream(Visit);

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
      "streams upsert by nobody",
      "visits delete by nobody",
      "visits insert by nobody",
      "visits update by nobody",
    ]);
    assert.deepEqual(retentionReaders, ["Ada"]);
  });
});
