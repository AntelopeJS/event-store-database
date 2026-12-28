import path from "node:path";
import { Schema } from "@antelopejs/interface-database";
import { RegisterSchema } from "@antelopejs/interface-database-decorators";
import type { SchemaDefinition } from "@antelopejs/interface-database/schema";

import { useOwnDatabaseInterfaces } from "./own-interfaces";
import { NEIGHBOUR_TABLE } from "./previous-rows";
import { testDatabase } from "./test-database";

const DMS = path.dirname(require.resolve("@antelopejs/dms/package.json"));

export async function listingOf(schema: string): Promise<string[]> {
  const { EVENT_STORE_TEST_URL: url = "" } = process.env;
  const database = await testDatabase();
  await database.indexesBuilt();
  return database.listingNow(url, schema);
}

export async function goneSince(
  previous: readonly string[],
  schema: string,
): Promise<string[]> {
  const current = new Set(await listingOf(schema));
  return previous.filter((line) => !current.has(line));
}

export async function neighbourTables(): Promise<SchemaDefinition> {
  useOwnDatabaseInterfaces();
  await import(path.join(DMS, "dist/db/tables/mcpActionProposals.table.js"));
  await RegisterSchema("dms-tenant");
  const definition = Schema.list().get("dms-tenant")?.definition ?? {};
  return { [NEIGHBOUR_TABLE]: definition[NEIGHBOUR_TABLE] };
}
