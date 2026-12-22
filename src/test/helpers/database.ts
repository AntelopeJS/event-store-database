import path from "node:path";
import { Schema } from "@antelopejs/interface-database";
import { RegisterSchema } from "@antelopejs/interface-database-decorators";
import type { SchemaDefinition } from "@antelopejs/interface-database/schema";
import { WaitForAllIndexes } from "@antelopejs/postgres/dist/implementations/database/schema";
import { Client } from "pg";

import { NEIGHBOUR_TABLE } from "./previous-rows";

const DMS = path.dirname(require.resolve("@antelopejs/dms/package.json"));

async function queryDatabase(sql: string): Promise<{ line: string }[]> {
  const client = new Client({ connectionString: process.env.PG_TEST_URL });
  await client.connect();
  try {
    return (await client.query<{ line: string }>(sql)).rows;
  } finally {
    await client.end();
  }
}

/**
 * The columns and the indexes PostgreSQL has in a schema, once index builds are
 * over. An index that is built again gets another file.
 */
export async function listingOf(schema: string): Promise<string[]> {
  await WaitForAllIndexes();
  const rows = await queryDatabase(`
SELECT format('column %s.%s %s', c.relname, a.attname, format_type(a.atttypid, a.atttypmod)) AS line
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
WHERE c.relnamespace = '"${schema}"'::regnamespace AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
UNION ALL
SELECT format('index %s, file %s', pg_get_indexdef(oid), relfilenode)
FROM pg_class
WHERE relnamespace = '"${schema}"'::regnamespace AND relkind = 'i'
ORDER BY line`);
  return rows.map(({ line }) => line);
}

export async function neighbourTables(): Promise<SchemaDefinition> {
  await import(path.join(DMS, "dist/db/tables/mcpActionProposals.table.js"));
  await RegisterSchema("dms-tenant");
  const definition = Schema.list().get("dms-tenant")?.definition ?? {};
  return { [NEIGHBOUR_TABLE]: definition[NEIGHBOUR_TABLE] };
}
