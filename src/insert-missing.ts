import {
  IsDuplicateKeyError,
  type Table,
} from "@antelopejs/interface-database";

/** Inserts the rows whose `_id` is not stored yet. */
export async function InsertMissing<Row extends { _id: string }>(
  table: Table<Row>,
  rows: readonly Row[],
  insert: (rows: Row[]) => Promise<string[]>,
): Promise<void> {
  try {
    await insert([...rows]);
  } catch (error) {
    if (!IsDuplicateKeyError(error) || error.index !== "_id") throw error;
    const stored = await table
      .getAll(rows.map(({ _id }) => _id))
      .pluck("_id")
      .run();
    const known = new Set(stored.map(({ _id }) => _id));
    const missing = rows.filter(({ _id }) => !known.has(_id));
    if (missing.length > 0) await InsertMissing(table, missing, insert);
  }
}
