import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { Schema } from "@antelopejs/interface-database";
import {
  ApplyEventRetention,
  EventField,
  GetEventStream,
  internal,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

const STREAM = "destroyed_logs";
const SCHEMA = "destroyed-workspace";
const MS_PER_DAY = 86_400_000;

@RegisterEventStream(STREAM, {
  retention: { days: 20 },
  storedIn: { schema: SCHEMA },
})
class Log extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare text: string;
}

describe("a workspace that logs again after it was destroyed", () => {
  it("is found by the retention of its events", async () => {
    const workspace = randomUUID();
    const logs = GetEventStream(Log, workspace);
    const event = { at: new Date(Date.now() - 30 * MS_PER_DAY), text: "left" };
    await logs.append([event]);
    await Schema.list().get(SCHEMA)?.destroyInstance(workspace).run();
    assert.equal(await logs.count(), 0);

    await logs.append([event]);
    assert.deepEqual(await internal.listTenants(STREAM), [workspace]);
    await ApplyEventRetention();
    assert.equal(await logs.count(), 0);
  });
});
