import type { CountedSpan, SpanPart } from "./bookkeeping";
import type { PlainValue } from "./event-values";
import type { RollupRow } from "./rollup-rows";

type RowsPart = Pick<SpanPart, "part" | "rowsByGroup">;

const PART_COUNTS = [1, 17, 257];
const MOST_CHARS_PER_PART = 32_000;
const HASH_FACTOR = 31;
const MOST_ROWS_PER_BATCH = 100;
const MOST_CHARS_PER_BATCH = 4_000_000;

/** Names a value of the first group among the rows of a part. */
export function GroupKey(value: PlainValue): string {
  return JSON.stringify(value);
}

function charsOf(row: CountedSpan | SpanPart): number {
  if ("rows" in row) return row.rows.length;
  return row.rowsByGroup
    .flatMap((byGroup) => Object.entries(byGroup).flat())
    .reduce((chars, text) => chars + text.length, 0);
}

/**
 * Spans and parts in their order, in batches for one insert each. An insert locks
 * the rows it replaces until it ends, while a read of another rollup may delete
 * the same rows in another order. PostgreSQL refuses one of two that wait for each
 * other, so a batch has few rows. A row longer than a batch comes alone.
 */
export function* BatchesOf<Row extends CountedSpan | SpanPart>(
  rows: Iterable<Row>,
): Generator<Row[]> {
  let batch: Row[] = [];
  let chars = 0;
  for (const row of rows) {
    const added = charsOf(row);
    const isFull =
      batch.length === MOST_ROWS_PER_BATCH ||
      chars + added > MOST_CHARS_PER_BATCH;
    if (isFull && batch.length > 0) {
      yield batch;
      batch = [];
      chars = 0;
    }
    batch.push(row);
    chars += added;
  }
  if (batch.length > 0) yield batch;
}

function partOf(key: string, count: number): number {
  let hash = 0;
  for (let at = 0; at < key.length; at += 1) {
    hash = (Math.imul(hash, HASH_FACTOR) + key.charCodeAt(at)) >>> 0;
  }
  return hash % count;
}

/** The parts that can hold the rows of a value, one for each number of parts a span is cut in. */
export function PartsWith(key: string): string[] {
  return PART_COUNTS.map((count) => `${partOf(key, count)}/${count}`);
}

/**
 * Cuts the rows of a span by the value of their first group, in more parts when
 * their JSON is longer. A part without rows is given too: a missing one was never
 * stored.
 */
export function CutInParts(
  rows: readonly RollupRow[],
  length: number,
): RowsPart[] {
  const count =
    PART_COUNTS.find((parts) => length <= parts * MOST_CHARS_PER_PART) ??
    PART_COUNTS[PART_COUNTS.length - 1];
  const byKey = new Map<string, RollupRow[]>();
  for (const row of rows) {
    const key = GroupKey(row.groups[0]);
    const alike = byKey.get(key);
    if (alike) alike.push(row);
    else byKey.set(key, [row]);
  }
  const parts = Array.from({ length: count }, (): [string, string][] => []);
  for (const [key, alike] of byKey) {
    parts[partOf(key, count)].push([key, JSON.stringify(alike)]);
  }
  return parts.map((entries, index) => ({
    part: `${index}/${count}`,
    rowsByGroup: [Object.fromEntries(entries)],
  }));
}

/** How long the rows of a part are with the names of their groups, in UTF-8. */
export function BytesOf({ rowsByGroup }: RowsPart): number {
  return rowsByGroup
    .flatMap((byGroup) => Object.entries(byGroup).flat())
    .reduce((bytes, text) => bytes + Buffer.byteLength(text), 0);
}
