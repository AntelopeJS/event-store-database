import { createHash } from "node:crypto";
import type { Selection, Table } from "@antelopejs/interface-database";
import type {
  EventPartition,
  EventRollupSelection,
  KeptRollupRow,
} from "@antelopejs/interface-event-store";

import { type KeptRow, NotesIn } from "./bookkeeping";
import { PlainOf, type PlainValue } from "./event-values";
import { InsertMissing, RefuseTaken } from "./insert-missing";
import {
  type OneGroup,
  type RollupRow,
  type RollupRows,
  type Rollup,
  RowKey,
} from "./rollup-rows";
import { RangeOf, type TimeRange } from "./time-range";

/** Throws once the turn to write in the partition is lost. */
export type CheckTurn = () => void;

const ROWS_PER_INSERT = 250;
const IDS_PER_QUERY = 1000;

/** Changes stored rows by their ids, a part at a time, the oldest first. */
export async function ChangeInParts(
  rows: readonly { _id: string; at: number }[],
  checkTurn: CheckTurn,
  change: (ids: string[], range: TimeRange) => Promise<number>,
): Promise<void> {
  const inOrder = [...rows].sort((left, right) => left.at - right.at);
  for (const part of ChunksOf(inOrder, IDS_PER_QUERY)) {
    checkTurn();
    await change(
      part.map(({ _id }) => _id),
      { from: part[0].at, to: part[part.length - 1].at + 1 },
    );
  }
}

/** The items, `size` at a time. */
export function* ChunksOf<Item>(
  items: readonly Item[],
  size: number,
): Generator<Item[]> {
  for (let at = 0; at < items.length; at += size) {
    yield items.slice(at, at + size);
  }
}

/** The kept rows of one rollup in one partition. Only the instance whose turn it is writes them. */
export class KeptRows {
  constructor(
    private readonly table: Table<KeptRow>,
    private readonly partition: EventPartition,
    private readonly rollup: Rollup,
  ) {}

  /** When the first bucket of a range starts. */
  async firstStart(range: TimeRange): Promise<number | undefined> {
    const [first] = await this.in(range)
      .orderBy("start", "asc")
      .slice(0, 1)
      .pluck("start")
      .run();
    return first?.start.getTime();
  }

  /** The rows of a range. Those that share a bucket and groups come apart. */
  async rowsIn(range: TimeRange, only?: OneGroup): Promise<RollupRow[]> {
    if (range.from >= range.to) return [];
    const kept = this.in(range);
    const asked = only
      ? kept.filter((row) =>
          row.key("groups").key(only.name).eq(PlainOf(only.value)),
        )
      : kept;
    const rows = await asked.run();
    return rows.map((row) => this.rollup.unnamed(row));
  }

  async find(selection: EventRollupSelection): Promise<KeptRow[]> {
    const isSelected = this.rollup.selector(selection);
    const rows = await this.in(RangeOf(selection)).run();
    return rows.filter((row) => isSelected(this.rollup.unnamed(row)));
  }

  /**
   * The first rows of a selection. Those that share a bucket and groups come
   * merged. One query gives a bucket whole, so a write meanwhile never splits it.
   */
  async page(
    selection: EventRollupSelection,
    limit: number,
  ): Promise<KeptRollupRow[]> {
    const isSelected = this.rollup.selector(selection);
    const page = this.rollup.gathered();
    const range = RangeOf(selection);
    let count = limit + 1;
    while (page.size < limit && range.from < range.to) {
      const rows = await this.in(range)
        .orderBy("start", "asc")
        .slice(0, count)
        .run();
      const cutBucket = rows.at(count - 1)?.start.getTime() ?? range.to;
      const sizeBefore = page.size;
      for (const row of rows.map((kept) => this.rollup.unnamed(kept))) {
        if (row.start < cutBucket && isSelected(row)) page.add(row);
      }
      range.from = cutBucket;
      if (page.size - sizeBefore < count / 2) count *= 2;
    }
    return [...page].slice(0, limit).map((row) => this.rollup.dated(row));
  }

  /** Stores the counted rows of a range whose bucket and groups have no kept row. */
  async insertMissing(
    counted: RollupRows,
    range: TimeRange,
    epoch: string,
    checkTurn: CheckTurn,
  ): Promise<void> {
    const missing = counted
      .without(this.rollup.gathered(await this.rowsIn(range)))
      .map((row) => this.noteOf(this.idOf(row, epoch), row));
    for (const batch of ChunksOf(missing, ROWS_PER_INSERT)) {
      checkTurn();
      const taken = await InsertMissing(this.table, batch, (rows) =>
        this.table.insert(rows).run(),
      );
      RefuseTaken(taken);
    }
  }

  /** Stores rows in the place of all those of the same bucket and groups. */
  async replace(
    rows: readonly RollupRow[],
    epoch: string,
    checkTurn: CheckTurn,
  ): Promise<void> {
    const starts = rows.map(({ start }) => start).sort((a, b) => a - b);
    const known = await this.in({
      from: starts[0],
      to: starts[starts.length - 1] + 1,
    }).run();
    const replaced = new Map<string, KeptRow[]>();
    for (const kept of known) {
      const key = RowKey(this.rollup.unnamed(kept));
      replaced.set(key, [...(replaced.get(key) ?? []), kept]);
    }
    const surplus: KeptRow[] = [];
    const notes = rows.map((row) => {
      const [first, ...others] = replaced.get(RowKey(row)) ?? [];
      surplus.push(...others);
      return this.noteOf(first?._id ?? this.idOf(row, epoch), row);
    });
    for (const batch of ChunksOf(notes, ROWS_PER_INSERT)) {
      checkTurn();
      await this.table.insert(batch, { conflict: "replace" }).run();
    }
    await this.delete(surplus, checkTurn);
  }

  /** Changes groups in place. Rows that then share a bucket and groups add up. */
  async regroup(
    rows: readonly KeptRow[],
    groups: Record<string, PlainValue>,
    checkTurn: CheckTurn,
  ): Promise<void> {
    await this.changeInParts(rows, checkTurn, (part) =>
      part.update((row) => ({ groups: row.key("groups").merge(groups) })).run(),
    );
  }

  async delete(rows: readonly KeptRow[], checkTurn: CheckTurn): Promise<void> {
    await this.changeInParts(rows, checkTurn, (part) => part.delete().run());
  }

  private changeInParts(
    rows: readonly KeptRow[],
    checkTurn: CheckTurn,
    change: (part: Selection<KeptRow>) => Promise<number>,
  ): Promise<void> {
    return ChangeInParts(
      rows.map(({ _id, start }) => ({ _id, at: start.getTime() })),
      checkTurn,
      (ids, range) => change(this.in(range, this.table.getAll(ids))),
    );
  }

  private in(
    range: TimeRange,
    rows: Selection<KeptRow> = this.table,
  ): Selection<KeptRow> {
    return NotesIn(rows, this.partition, range, this.rollup.name);
  }

  private idOf(row: RollupRow, epoch: string): string {
    return createHash("sha256")
      .update(JSON.stringify([epoch, this.rollup.name, RowKey(row)]))
      .digest("base64url");
  }

  private noteOf(_id: string, row: RollupRow): KeptRow {
    const { stream, tenantId = "" } = this.partition;
    return {
      _id,
      stream,
      tenant: tenantId,
      rollup: this.rollup.name,
      ...this.rollup.named(row),
    };
  }
}
