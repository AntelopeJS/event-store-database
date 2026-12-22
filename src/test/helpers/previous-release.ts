import path from "node:path";
import { Schema } from "@antelopejs/interface-database";
import { RegisterSchema } from "@antelopejs/interface-database-decorators";
import type { SchemaDefinition } from "@antelopejs/interface-database/schema";
import * as postgres from "@antelopejs/postgres";
import { WaitForAllIndexes } from "@antelopejs/postgres/dist/implementations/database/schema";

import {
  AUDIT_ROWS,
  NEIGHBOUR_ROWS,
  NEIGHBOUR_TABLE,
  REQUEST_ROWS,
  SHARED,
  WORKSPACES,
} from "./previous-rows";

const DMS = path.dirname(require.resolve("@antelopejs/dms/package.json"));
const DMS_API = path.dirname(
  require.resolve("@antelopejs/dms-api/package.json"),
);

/** Registers the tables of a DMS module as the module declares them. */
async function schemaOf(id: string, files: string[]): Promise<Schema> {
  for (const file of files) await import(file);
  await RegisterSchema(id);
  const schema = Schema.list().get(id);
  if (!schema) throw new Error(`The DMS modules declare no table in ${id}`);
  return schema;
}

async function writeShared(
  tables: SchemaDefinition,
  { schema: id, stream }: { schema: string; stream: string },
): Promise<void> {
  const schema = new Schema(id, {
    [NEIGHBOUR_TABLE]: tables[NEIGHBOUR_TABLE],
    [stream]: tables.audit_events,
  });
  const [workspace] = WORKSPACES;
  await schema.createInstance(workspace).run();
  await schema
    .instance(workspace)
    .table(NEIGHBOUR_TABLE)
    .insert(NEIGHBOUR_ROWS)
    .run();
  await schema.instance(workspace).table(stream).insert(AUDIT_ROWS).run();
}

/**
 * Writes what a project held before the event store, with the table declarations
 * of the DMS modules. It runs in a process of its own, so the process that tests
 * this module starts, like an upgraded project, without any of these schemas.
 */
async function writePreviousRelease(url: string): Promise<void> {
  await postgres.construct({ url });
  const tenants = await schemaOf("dms-tenant", [
    path.join(DMS, "dist/db/tables/auditEvents.table.js"),
    path.join(DMS, "dist/db/tables/mcpActionProposals.table.js"),
  ]);
  for (const workspace of WORKSPACES) {
    await tenants.createInstance(workspace).run();
    await tenants
      .instance(workspace)
      .table("audit_events")
      .insert(
        AUDIT_ROWS.map((row) => ({ ...row, _id: `${workspace}-${row._id}` })),
      )
      .run();
  }
  const api = await schemaOf("dms-api", [
    path.join(DMS_API, "dist/db/tables/request_log.table.js"),
  ]);
  await api.createInstance().run();
  await api.instance().table("request_log").insert(REQUEST_ROWS).run();
  for (const shared of Object.values(SHARED)) {
    await writeShared(tenants.definition, shared);
  }
  await WaitForAllIndexes();
  await postgres.destroy();
}

void writePreviousRelease(process.argv[2]);
