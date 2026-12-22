import { execFile } from "node:child_process";
import path from "node:path";
import { promisify } from "node:util";
import { defineConfig } from "@antelopejs/interface-core/config";
import {
  PostgreSqlContainer,
  type StartedPostgreSqlContainer,
} from "@testcontainers/postgresql";
import { Client } from "pg";

const POSTGRES_IMAGE = "postgres:18-alpine";
const TEST_DATABASE = "event_store_database_test";
const PREVIOUS_RELEASE = path.resolve("dist/test/helpers/previous-release.js");

let container: StartedPostgreSqlContainer | undefined;

/** The URL of an empty database, on `PG_TEST_URL` or else in a container. */
async function databaseUrl(): Promise<string> {
  const url = new URL(await serverUrl());
  const client = new Client({ connectionString: url.toString() });
  await client.connect();
  await client.query(`DROP DATABASE IF EXISTS ${TEST_DATABASE} WITH (FORCE)`);
  await client.query(`CREATE DATABASE ${TEST_DATABASE}`);
  await client.end();
  url.pathname = TEST_DATABASE;
  return url.toString();
}

async function serverUrl(): Promise<string> {
  if (process.env.PG_TEST_URL) return process.env.PG_TEST_URL;
  container = await new PostgreSqlContainer(POSTGRES_IMAGE).start();
  return container.getConnectionUri();
}

export default defineConfig({
  name: "event-store-database-test",
  cacheFolder: ".antelope/cache",
  modules: {
    local: { source: { type: "local", path: "." } },
    postgres: {
      source: { type: "local", path: "node_modules/@antelopejs/postgres" },
    },
  },
  test: {
    folder: "dist/test",
    async setup() {
      const url = await databaseUrl();
      await promisify(execFile)(process.execPath, [PREVIOUS_RELEASE, url]);
      process.env.PG_TEST_URL = url;
      return { modules: { postgres: { config: { url } } } };
    },
    async cleanup() {
      await container?.stop();
    },
  },
});
