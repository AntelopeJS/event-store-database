import { construct, destroy } from "@antelopejs/mongodb";
import { MongoClient } from "mongodb";
import { MongoMemoryReplSet } from "mongodb-memory-server-core";

import type { TestDatabase } from "./test-database";

const VERSION = "8.0.8";
const DATABASE = "event_store_database_test";

let server: MongoMemoryReplSet | undefined;

async function serverUrl(): Promise<string> {
  if (process.env.MONGO_TEST_URL) return process.env.MONGO_TEST_URL;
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
