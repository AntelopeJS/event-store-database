import { execFile } from "node:child_process";
import path from "node:path";
import { promisify } from "node:util";
import { defineConfig } from "@antelopejs/interface-core/config";

import { TEST_DATABASE, testDatabase } from "./helpers/test-database";

const PREVIOUS_RELEASE = path.resolve("dist/test/helpers/previous-release.js");

export default defineConfig({
  name: "event-store-database-test",
  cacheFolder: ".antelope/cache",
  modules: {
    local: { source: { type: "local", path: "." } },
    database: {
      source: {
        type: "local",
        path: `node_modules/@antelopejs/${TEST_DATABASE}`,
      },
    },
  },
  test: {
    folder: "dist/test",
    async setup() {
      const database = await testDatabase();
      const url = await database.create();
      await promisify(execFile)(process.execPath, [PREVIOUS_RELEASE, url]);
      process.env.EVENT_STORE_TEST_URL = url;
      return { modules: { database: { config: database.configOf(url) } } };
    },
    async cleanup() {
      await (await testDatabase()).stop();
    },
  },
});
