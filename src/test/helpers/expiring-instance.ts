import type { EventPartition } from "@antelopejs/interface-event-store";

import { type DeclaredRollups, instanceDeclaring } from "./declaring-instance";
import { testDatabase } from "./test-database";

/** What the process expires, and the rollups it declares. */
export interface Expiry {
  partition: EventPartition;
  rollups: DeclaredRollups;
  /** The bound of each night, in milliseconds. */
  nights: number[];
}

async function expire({ partition, rollups, nights }: Expiry): Promise<void> {
  const database = await testDatabase();
  await database.connect(process.env.EVENT_STORE_TEST_URL ?? "");
  const instance = instanceDeclaring(partition.stream, rollups);
  for (const to of nights) {
    await instance.expireEvents(partition, new Date(to));
  }
  await database.disconnect();
  process.disconnect();
}

process.once("message", (expiry: Expiry) => void expire(expiry));
