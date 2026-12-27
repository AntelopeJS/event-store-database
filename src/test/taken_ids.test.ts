import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import { Query } from "@antelopejs/interface-database";
import {
  EventField,
  type EventStream,
  GetEventStream,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

import { TakenIdError } from "../insert-missing";
import { TEST_DATABASE } from "./helpers/test-database";

const START = new Date("2026-03-10T00:00:00.000Z");
const MORE_THAN_ONE_INSERT = 7000;

@RegisterEventStream("taken_ids", { retention: "forever" })
class Import extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare source: string;
}

const imported = (_id: string) => ({ _id, at: START, source: "file" });

/** Runs `work` between the first query that the database refuses and its answer. */
function onceRefused(work: () => Promise<void>): void {
  const { mock: watched } = mock.method(
    Query.prototype,
    "run",
    async function watching(this: Query<unknown>) {
      watched.restore();
      const answer = this.run();
      onceRefused(work);
      try {
        return await answer;
      } catch (error) {
        mock.restoreAll();
        await work();
        throw error;
      }
    },
  );
}

describe("an _id that another workspace of the stream holds", () => {
  let holder: string;
  let holding: EventStream<Import>;
  let importing: EventStream<Import>;

  beforeEach(async function onlyWhereWorkspacesShareTheIds() {
    if (TEST_DATABASE !== "mongodb") this.skip();
    holder = randomUUID();
    holding = GetEventStream(Import, holder);
    importing = GetEventStream(Import, randomUUID());
    await importing.append([imported(randomUUID())]);
  });

  afterEach(async function leaveNothingForTheCopySuites() {
    mock.restoreAll();
    if (TEST_DATABASE !== "mongodb") return;
    await holding.purge({ from: START });
    await importing.purge({ from: START });
  });

  it("is refused by name, and every other event of the append is stored", async () => {
    const events = Array.from({ length: MORE_THAN_ONE_INSERT }, () =>
      imported(randomUUID()),
    );
    const taken = [
      0,
      1,
      MORE_THAN_ONE_INSERT / 2,
      MORE_THAN_ONE_INSERT - 1,
    ].map((index) => events[index]);
    await holding.append(taken);

    await assert.rejects(importing.append(events), (error) => {
      assert.ok(error instanceof TakenIdError);
      assert.deepEqual(
        error.ids,
        taken.map(({ _id }) => _id),
      );
      for (const { _id } of taken) assert.ok(error.message.includes(_id));
      assert.ok(!error.message.includes(holder));
      return true;
    });

    const stored = 1 + events.length - taken.length;
    assert.equal(await importing.count(), stored);
    assert.equal(await holding.count(), taken.length);
  });

  it("is stored when a purge frees it before the append looks for it", async () => {
    const event = imported(randomUUID());
    await holding.append([event]);
    onceRefused(() => holding.purge({ from: START }));

    await importing.append([event]);

    assert.equal(await holding.count(), 0);
    assert.equal(await importing.count(), 2);
  });
});
