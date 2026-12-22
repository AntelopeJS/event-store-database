import { createHash } from "node:crypto";
import type { Selection, Table } from "@antelopejs/interface-database";
import type {
  EventPartition,
  EventRollupSelection,
  KeptRollupRow,
} from "@antelopejs/interface-event-store";

import { type KeptRow, NotesIn } from "./bookkeeping";
import type { PlainValue } from "./event-values";
import { InsertMissing } from "./insert-missing";
import {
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

/** Deletes rows by their ids, a part at a time. */
export async function DeleteRows<Row extends { _id: string }>(
  table: Table<Row>,
  ids: readonly string[],
  checkTurn: CheckTurn,
): Promise<void> {
  for (const chunk of ChunksOf(ids, IDS_PER_QUERY)) {
    checkTurn();
    await table.getAll(chunk).delete().run();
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

  /** When the first bucket starts. */
  async firstStart(): Promise<number | undefined> {
    const [first] = await this.in(RangeOf())
      .orderBy("start", "asc")
      .slice(0, 1)
      .pluck("start")
      .run();
    return first?.start.getTime();
  }

  /** The counted rows of a range, with the kept rows in the place of those they replace. */
  async over(counted: RollupRows, range: TimeRange): Promise<RollupRow[]> {
    if (range.from >= range.to) return [];
    const kept = this.gathered(await this.in(range).run());
    return [...counted.without(kept), ...kept];
  }

  async find(selection: EventRollupSelection): Promise<KeptRow[]> {
    const isSelected = this.rollup.selector(selection);
    const rows = await this.in(RangeOf(selection)).run();
    return rows.filter((row) => isSelected(this.rollup.unnamed(row)));
  }

  /** The first rows of a selection. Those that share a bucket and groups come merged. */
  async page(
    selection: EventRollupSelection,
    limit: number,
  ): Promise<KeptRollupRow[]> {
    const isSelected = this.rollup.selector(selection);
    const page = this.rollup.gathered();
    let bucket: number | undefined;
    const rows = this.in(RangeOf(selection)).orderBy("start", "asc");
    for await (const kept of rows.cursor()) {
      const row = this.rollup.unnamed(kept);
      if (row.start !== bucket && page.size >= limit) break;
      bucket = row.start;
      if (isSelected(row)) page.add(row);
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
      .without(this.gathered(await this.in(range).run()))
      .map((row) => this.noteOf(this.idOf(row, epoch), row));
    for (const batch of ChunksOf(missing, ROWS_PER_INSERT)) {
      checkTurn();
      await InsertMissing(this.table, batch, (rows) =>
        this.table.insert(rows).run(),
      );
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
    const replaced = new Map<string, string[]>();
    for (const kept of known) {
      const key = RowKey(this.rollup.unnamed(kept));
      replaced.set(key, [...(replaced.get(key) ?? []), kept._id]);
    }
    const surplus: string[] = [];
    const notes = rows.map((row) => {
      const [id = this.idOf(row, epoch), ...others] =
        replaced.get(RowKey(row)) ?? [];
      surplus.push(...others);
      return this.noteOf(id, row);
    });
    for (const batch of ChunksOf(notes, ROWS_PER_INSERT)) {
      checkTurn();
      await this.table.insert(batch, { conflict: "replace" }).run();
    }
    await DeleteRows(this.table, surplus, checkTurn);
  }

  /** Changes groups in place. Rows that then share a bucket and groups add up. */
  async regroup(
    rows: readonly KeptRow[],
    groups: Record<string, PlainValue>,
    checkTurn: CheckTurn,
  ): Promise<void> {
    for (const chunk of ChunksOf(
      rows.map(({ _id }) => _id),
      IDS_PER_QUERY,
    )) {
      checkTurn();
      await this.table
        .getAll(chunk)
        .update((row) => ({ groups: row.key("groups").merge(groups) }))
        .run();
    }
  }

  async delete(rows: readonly KeptRow[], checkTurn: CheckTurn): Promise<void> {
    await DeleteRows(
      this.table,
      rows.map(({ _id }) => _id),
      checkTurn,
    );
  }

  private in(range: TimeRange): Selection<KeptRow> {
    return NotesIn(this.table, this.partition, range, this.rollup.name);
  }

  private gathered(rows: readonly KeptRow[]): RollupRows {
    return this.rollup.gathered(rows.map((row) => this.rollup.unnamed(row)));
  }

  /**
   * Two instances that store the same row store it once, under this id. A renamed
   * row keeps the id of an epoch that is over, which tells nothing of the groups
   * it had.
   */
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
