import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import { Query } from "@antelopejs/interface-database";
import {
  EventField,
  Filterable,
  GetEventStream,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

const START = Date.UTC(2026, 2, 10);

@RegisterEventStream("newest_runs", { retention: "forever" })
class Run extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare procedure: string;
}

describe("the newest events of each value", () => {
  const workspace = randomUUID();

  afterEach(async function leaveNothingForTheCopySuites() {
    mock.restoreAll();
    await GetEventStream(Run, workspace).purge({ from: new Date(START) });
  });

  for (const [count, queriesNeeded] of [
    [1, 1],
    [30, 1],
    [501, 2],
  ]) {
    it(`take ${queriesNeeded} queries for ${count} values`, async () => {
      const runs = GetEventStream(Run, workspace);
      const values = Array.from({ length: count }, (_, index) => `p${index}`);
      await runs.append(
        values.flatMap((procedure, index) =>
          [1, 2, 3].map((run) => ({
            _id: `${workspace}-${procedure}-${run}`,
            at: new Date(START + index * run),
            procedure,
          })),
        ),
      );
      const queries = mock.method(Query.prototype, "run").mock;

      const rows = await runs.readNewestOfEach({
        field: "procedure",
        values,
        limit: 2,
      });

      assert.equal(queries.callCount(), queriesNeeded);
      assert.deepEqual(
        rows.map(({ events }) => events.map(({ _id }) => _id)),
        values.map((value) =>
          [3, 2].map((run) => `${workspace}-${value}-${run}`),
        ),
      );
    });
  }
});
