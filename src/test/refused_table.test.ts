import assert from "node:assert/strict";
import { mock } from "node:test";
import { Schema } from "@antelopejs/interface-database";
import {
  EventField,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
} from "@antelopejs/interface-event-store";

const SCHEMA = "refused-table";
const MS_PER_MINUTE = 60_000;
const MS_PER_HOUR = 60 * MS_PER_MINUTE;

function streamNamed(name: string) {
  @RegisterEventStream(name, {
    retention: "forever",
    storedIn: { schema: SCHEMA },
  })
  class Job extends ProjectEvent {
    @TimeField() declare at: Date;
    @EventField("string") declare name: string;
  }
  return GetEventStream(Job);
}

/** Loses the connection each time the database defines the table. */
function loseConnectionsOver(table: string): void {
  const { mock: lost } = mock.method(
    Schema.prototype,
    "listInstances",
    function (this: Schema) {
      lost.restore();
      const query = this.listInstances();
      loseConnectionsOver(table);
      if (Object.hasOwn(this.definition, table)) {
        mock.method(query, "run", () =>
          Promise.reject(new Error("connection lost")),
        );
      }
      return query;
    },
  );
}

describe("a table whose definition failed", () => {
  afterEach(() => {
    mock.restoreAll();
    mock.timers.reset();
  });

  it("is defined again later, less and less often while it fails", async () => {
    mock.timers.enable({ apis: ["Date"], now: Date.now() });
    const neighbour = streamNamed("accepted_jobs");
    const event = { at: new Date(), name: "import" };
    await neighbour.append([event]);
    const jobs = streamNamed("refused_jobs");
    loseConnectionsOver("refused_jobs");
    const defines = async () => {
      const before = Schema.list().get(SCHEMA);
      await assert.rejects(jobs.append([event]), /refuses its table/);
      return Schema.list().get(SCHEMA) !== before;
    };

    assert.equal(await defines(), true);
    assert.equal(await defines(), false);
    mock.timers.tick(MS_PER_MINUTE);
    assert.equal(await defines(), true);
    mock.timers.tick(MS_PER_MINUTE);
    assert.equal(await defines(), false);
    assert.equal(await neighbour.count(), 1);

    mock.restoreAll();
    mock.timers.tick(MS_PER_MINUTE);
    await jobs.append([event]);
    assert.equal(await jobs.count(), 1);
    assert.equal(await neighbour.count(), 1);
  });

  it("is defined again within the hour, however long it failed", async () => {
    mock.timers.enable({ apis: ["Date"], now: Date.now() });
    const event = { at: new Date(), name: "import" };
    const jobs = streamNamed("long_refused_jobs");
    loseConnectionsOver("long_refused_jobs");
    for (let hours = 0; hours < 24; hours += 1) {
      await assert.rejects(jobs.append([event]), /refuses its table/);
      mock.timers.tick(MS_PER_HOUR);
    }

    mock.restoreAll();
    await jobs.append([event]);

    assert.equal(await jobs.count(), 1);
  });
});
