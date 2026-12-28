import type { Query, Selection } from "@antelopejs/interface-database";

import type { StoredRows } from "./bookkeeping";

const DEADLOCK_IN_POSTGRESQL = "40P01";

/**
 * Runs a write, and answers whether PostgreSQL undid it to end a deadlock. A
 * second write then waited for its rows, held rows it waited for, and goes on.
 */
export async function WasUndone(write: Query<unknown>): Promise<boolean> {
  try {
    await write.run();
    return false;
  } catch (error) {
    const isDeadlock =
      error instanceof Error &&
      "code" in error &&
      error.code === DEADLOCK_IN_POSTGRESQL;
    if (isDeadlock) return true;
    throw error;
  }
}

/**
 * Deletes rows of `counted_spans`, which reads and purges of every instance
 * change at once. A delete locks its rows in an order that no query can choose,
 * so it is run again when a deadlock undid it, on the rows that are left.
 */
export async function DeleteSpans(spans: Selection<StoredRows>): Promise<void> {
  while (await WasUndone(spans.delete()));
}
