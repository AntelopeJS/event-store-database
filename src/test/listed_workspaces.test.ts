import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import { Query, Stream } from "@antelopejs/interface-database";
import {
  EventField,
  GetEventStream,
  internal,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

const STREAM = "listed_builds";
const WORKSPACES = 60;
const everything = { from: new Date(0) };

@RegisterEventStream(STREAM, {
  retention: "forever",
  storedIn: { schema: "listed-workspaces" },
})
class Build extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare name: string;
}

describe("the workspaces that hold events", () => {
  const all = Array.from(
    { length: WORKSPACES },
    (_, index) => `$w.${index} "it's" ${randomUUID()}`,
  );
  const emptied = all.filter((_, index) => index % 2 === 1);
  const holding = all.filter((_, index) => index % 2 === 0).sort();

  before(async () => {
    const event = { at: new Date(), name: "main" };
    for (const workspace of all) {
      await GetEventStream(Build, workspace).append([event, event]);
    }
    for (const workspace of emptied) {
      await GetEventStream(Build, workspace).purge(everything);
    }
  });

  afterEach(() => mock.restoreAll());

  after(async function leaveNothingForTheCopySuites() {
    for (const workspace of holding) {
      await GetEventStream(Build, workspace).purge(everything);
    }
  });

  it("are found without a query for each workspace", async () => {
    const { mock: runs } = mock.method(Query.prototype, "run");
    const found = await internal.listTenants(STREAM);

    assert.deepEqual(found.sort(), holding);
    assert.ok(runs.callCount() < 10, `${runs.callCount()} queries`);
  });

  it("are found on a database that cannot ask about several at once", async () => {
    mock.method(Stream.prototype, "union", () => {
      throw new Error("no query on several workspaces");
    });

    assert.deepEqual((await internal.listTenants(STREAM)).sort(), holding);
  });
});
