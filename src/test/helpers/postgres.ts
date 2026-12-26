import { construct, destroy } from "@antelopejs/postgres";
import { Schema } from "@antelopejs/interface-database";
import {
  PostgreSqlContainer,
  type StartedPostgreSqlContainer,
} from "@testcontainers/postgresql";
import { Client } from "pg";

import type { TestDatabase } from "./test-database";

const IMAGE = "postgres:18-alpine";
const DATABASE = "event_store_database_test";

let container: StartedPostgreSqlContainer | undefined;

async function query<Row extends object>(
  url: string,
  sql: string,
): Promise<Row[]> {
  const client = new Client({ connectionString: url });
  await client.connect();
  try {
    return (await client.query<Row>(sql)).rows;
  } finally {
    await client.end();
  }
}

async function serverUrl(): Promise<string> {
  if (process.env.PG_TEST_URL) return process.env.PG_TEST_URL;
  container = await new PostgreSqlContainer(IMAGE).start();
  return container.getConnectionUri();
}

async function indexesBuilt(): Promise<void> {
  await Promise.allSettled(
    [...Schema.list().values()].map((schema) => schema.waitForIndexes().run()),
  );
}

export const postgres: TestDatabase = {
  fitsTables: true,
  async create() {
    const url = new URL(await serverUrl());
    const server = url.toString();
    await query(server, `DROP DATABASE IF EXISTS ${DATABASE} WITH (FORCE)`);
    await query(server, `CREATE DATABASE ${DATABASE}`);
    url.pathname = DATABASE;
    return url.toString();
  },
  async stop() {
    await container?.stop();
  },
  configOf: (url) => ({ url }),
  connect: (url) => construct({ url }),
  async disconnect() {
    await indexesBuilt();
    await destroy();
  },
  indexesBuilt,
  async listingNow(url, schema) {
    const rows = await query<{ line: string }>(
      url,
      `
SELECT format('column %s.%s %s', c.relname, a.attname, format_type(a.atttypid, a.atttypmod)) AS line
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
WHERE c.relnamespace = '"${schema}"'::regnamespace AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
UNION ALL
SELECT format('index %s, file %s', pg_get_indexdef(c.oid), c.relfilenode)
FROM pg_class c
JOIN pg_index i ON i.indexrelid = c.oid
WHERE c.relnamespace = '"${schema}"'::regnamespace AND i.indisvalid
ORDER BY line`,
    );
    return rows.map(({ line }) => line);
  },
};
