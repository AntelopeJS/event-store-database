import { construct, destroy } from "@antelopejs/mongodb";
import { MongoClient } from "mongodb";
import { MongoMemoryReplSet } from "mongodb-memory-server-core";

import type { TestDatabase } from "./test-database";

const VERSION = "8.0.8";
const DATABASE = "event_store_database_test";
const OPEN_FILES_NEEDED = 64_000;

let server: MongoMemoryReplSet | undefined;

/**
 * Each table and each index is an open file, for minutes after it is dropped. A
 * server that reaches its limit crashes in the middle of any test.
 */
async function checkOpenFiles(url: string): Promise<void> {
  const client = await MongoClient.connect(url);
  const { extra } = await client.db().admin().command({ hostInfo: 1 });
  await client.close();
  if (extra.maxOpenFiles < OPEN_FILES_NEEDED) {
    throw new Error(
      `The MongoDB of MONGO_TEST_URL may open ${extra.maxOpenFiles} files, and crashes once a few runs of the tests need more. Start it with a limit of ${OPEN_FILES_NEEDED}, as "ulimit -n" sets it.`,
    );
  }
}

async function serverUrl(): Promise<string> {
  const { MONGO_TEST_URL: given } = process.env;
  if (given) {
    await checkOpenFiles(given);
    return given;
  }
  server = await MongoMemoryReplSet.create({ binary: { version: VERSION } });
  return server.getUri();
}

const configOf = (url: string) => ({ url, database: DATABASE });

export const mongodb: TestDatabase = {
  fitsTables: false,
  async create() {
    const url = await serverUrl();
    const client = await MongoClient.connect(url);
    await client.db(DATABASE).dropDatabase();
    await client.close();
    return url;
  },
  async stop() {
    await server?.stop();
  },
  configOf,
  connect: (url) => construct(configOf(url)),
  disconnect: destroy,
  indexesBuilt: () => Promise.resolve(),
  async listingNow(url, schema) {
    const client = await MongoClient.connect(url);
    try {
      const collections = await client
        .db(DATABASE)
        .collections({ nameOnly: true });
      const listed = collections
        .filter(({ collectionName }) =>
          collectionName.startsWith(`${schema}__`),
        )
        .map(async (collection) => {
          const [stats] = await collection
            .aggregate<{
              storageStats: { indexDetails: Record<string, { uri: string }> };
            }>([{ $collStats: { storageStats: {} } }])
            .toArray();
          return (await collection.indexes()).map(
            ({ name = "", key }) =>
              `index ${collection.collectionName}.${name} ${JSON.stringify(key)}, file ${stats.storageStats.indexDetails[name].uri}`,
          );
        });
      return (await Promise.all(listed)).flat().sort();
    } finally {
      await client.close();
    }
  },
};
