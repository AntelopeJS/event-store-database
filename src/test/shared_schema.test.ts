import assert from "node:assert/strict";
import { Schema } from "@antelopejs/interface-database";
import {
  EventField,
  GetEventStream,
  internal,
  PurgeWorkspace,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";
import type { SchemaDefinition } from "@antelopejs/interface-database/schema";

import { auditStream } from "./helpers/audit-stream";
import { goneSince, listingOf, neighbourTables } from "./helpers/database";
import {
  AUDIT_ROWS,
  NEIGHBOUR_ROWS,
  NEIGHBOUR_TABLE,
  SHARED,
  WORKSPACES,
} from "./helpers/previous-rows";
import { testDatabase } from "./helpers/test-database";

const [WORKSPACE] = WORKSPACES;

describe("a schema shared with another module", () => {
  let tables: SchemaDefinition;

  before(async () => {
    tables = await neighbourTables();
  });

  const neighbourRows = (schema: Schema) =>
    schema
      .instance(WORKSPACE)
      .table(NEIGHBOUR_TABLE)
      .pluck(...Object.keys(NEIGHBOUR_ROWS[0]))
      .run();

  it("keeps everything of the other module when that module starts first", async () => {
    const { schema: id, stream } = SHARED.ownerFirst;
    const previous = await listingOf(id);

    const owner = new Schema(id, tables);
    const events = GetEventStream(auditStream(stream, id), WORKSPACE);

    assert.equal(await events.count(), AUDIT_ROWS.length);
    assert.deepEqual(await neighbourRows(owner), NEIGHBOUR_ROWS);
    assert.deepEqual(await goneSince(previous, id), []);
  });

  it("keeps everything of the other module when that module starts last", async () => {
    const { schema: id, stream } = SHARED.storeFirst;
    const previous = await listingOf(id);

    const events = GetEventStream(auditStream(stream, id), WORKSPACE);
    assert.equal(await events.count(), AUDIT_ROWS.length);
    const owner = new Schema(id, tables);

    assert.deepEqual(await neighbourRows(owner), NEIGHBOUR_ROWS);
    assert.equal(await events.count(), AUDIT_ROWS.length);
    assert.deepEqual(await neighbourRows(owner), NEIGHBOUR_ROWS);
    assert.deepEqual(await goneSince(previous, id), []);
  });

  it("lets the other module read its tables while both define the schema", async () => {
    const { schema: id, stream } = SHARED.storeFirst;
    const events = GetEventStream(auditStream(stream, id), WORKSPACE);
    await events.count();

    const owner = new Schema(id, tables);

    const [rows, counted] = await Promise.all([
      neighbourRows(owner),
      events.count(),
    ]);
    assert.deepEqual(rows, NEIGHBOUR_ROWS);
    assert.equal(counted, AUDIT_ROWS.length);
  });

  it("rejects the calls on a table the database refuses, and leaves the other module alone", async () => {
    const { schema: id, stream } = SHARED.refused;
    const previous = await listingOf(id);
    const owner = new Schema(id, tables);

    @RegisterEventStream(stream, {
      retention: "forever",
      storedIn: { schema: id },
    })
    class Mistyped extends WorkspaceEvent {
      @TimeField() declare at: Date;
      @EventField("boolean") declare action: boolean;
    }

    const counted = GetEventStream(Mistyped, WORKSPACE).count();
    if ((await testDatabase()).fitsTables) {
      await assert.rejects(counted, /the database refuses its table/);
    } else {
      assert.equal(await counted, AUDIT_ROWS.length);
    }
    assert.deepEqual(await neighbourRows(owner), NEIGHBOUR_ROWS);
    assert.deepEqual(await listingOf(id), previous);
    internal.streams.unregister(stream);
  });

  it("does not bring a deleted workspace back when its events are purged", async () => {
    const { schema: id } = SHARED.ownerFirst;
    const owner = Schema.list().get(id);
    await owner?.createInstance("departed").run();
    await owner?.destroyInstance("departed").run();

    await PurgeWorkspace("departed");

    assert.deepEqual(await owner?.listInstances().run(), [WORKSPACE]);
  });
});
