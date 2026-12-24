import { setTimeout as sleep } from "node:timers/promises";
import {
  IsDuplicateKeyError,
  type Table,
} from "@antelopejs/interface-database";

type Insert<Row> = (rows: Row[]) => Promise<string[]>;

const TRIED_AGAIN_AFTER_MS = 200;
const IDS_IN_MESSAGE = 20;

/** Rows whose `_id` belongs to another workspace, on a database where all of them share it. */
export class TakenIdError extends Error {
  constructor(readonly ids: readonly string[]) {
    const shown = ids.slice(0, IDS_IN_MESSAGE).map((id) => JSON.stringify(id));
    const others = ids.length - shown.length;
    super(
      `Not stored, because the _id is already in use: ${shown.join(", ")}${others > 0 ? ` and ${others} more` : ""}`,
    );
    this.name = "TakenIdError";
  }
}

/**
 * Inserts the rows whose `_id` is not stored yet, and answers those that the
 * database refuses while a read does not find them.
 */
async function insertOnce<Row extends { _id: string }>(
  table: Table<Row>,
  rows: readonly Row[],
  insert: Insert<Row>,
): Promise<Row[]> {
  try {
    await insert([...rows]);
    return [];
  } catch (error) {
    if (!IsDuplicateKeyError(error) || error.index !== "_id") throw error;
  }
  const stored = await table
    .getAll(rows.map(({ _id }) => _id))
    .pluck("_id")
    .run();
  const known = new Set(stored.map(({ _id }) => _id));
  const missing = rows.filter(({ _id }) => !known.has(_id));
  if (missing.length === 0) return [];
  if (missing.length < rows.length) return insertOnce(table, missing, insert);
  if (missing.length === 1) return missing;
  const half = Math.ceil(missing.length / 2);
  return [
    ...(await insertOnce(table, missing.slice(0, half), insert)),
    ...(await insertOnce(table, missing.slice(half), insert)),
  ];
}

/**
 * Inserts the rows whose `_id` is not stored yet.
 *
 * A row can be refused and yet not be found because a purge deleted the one
 * that held its `_id` in between. So those are tried once more, after a while.
 *
 * @returns The ids that are taken outside the workspace, whose rows are not stored
 */
export async function InsertMissing<Row extends { _id: string }>(
  table: Table<Row>,
  rows: readonly Row[],
  insert: Insert<Row>,
): Promise<string[]> {
  const refused = await insertOnce(table, rows, insert);
  if (refused.length === 0) return [];
  await sleep(TRIED_AGAIN_AFTER_MS);
  const taken = await insertOnce(table, refused, insert);
  return taken.map(({ _id }) => _id);
}

export function RefuseTaken(ids: readonly string[]): void {
  if (ids.length > 0) throw new TakenIdError(ids);
}
