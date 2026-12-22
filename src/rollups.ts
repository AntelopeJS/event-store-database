import {
  type EventAggregateRow,
  type EventPartition,
  type EventRollupRequest,
  type EventRollupSelection,
  type EventSelection,
  type EventStreamSchema,
  type EventValue,
  type KeptRollupRow,
  KeptRowsPurged,
  KeptRowsRewritten,
} from "@antelopejs/interface-event-store";

import { type Notes, NotesIn } from "./bookkeeping";
import { EventChanges, PartitionKey } from "./event-changes";
import {
  EachEventIn,
  type EventSource,
  EventsIn,
  FirstEventIn,
  TimeOf,
} from "./event-source";
import type { EventRow } from "./event-table";
import { PlainOf } from "./event-values";
import { type CheckTurn, DeleteRows, KeptRows } from "./kept-rows";
import { RollupReading } from "./rollup-reading";
import { Rollup } from "./rollup-rows";
import { DAY, Overlap, RangeOf, StartOf, type TimeRange } from "./time-range";
import { InTurn } from "./turns";

/** What a call that writes kept rows works with, once it is its turn. */
interface Writing {
  notes: Notes;
  checkTurn: CheckTurn;
}

function rollupOf({ definition, stored }: EventSource, name: string): Rollup {
  const schema = new Map(Object.entries(stored.rollups ?? {})).get(name);
  if (!schema) throw new Error(`${definition.name} has no rollup ${name}`);
  return new Rollup(definition, name, schema);
}

function keptRowsOf(
  notes: Notes,
  { partition }: EventSource,
  rollup: Rollup,
): KeptRows {
  return new KeptRows(notes.table("kept_rows"), partition, rollup);
}

/** The rollups of the streams. A stream that never had one costs no query more. */
export class Rollups {
  private readonly changes: EventChanges;

  constructor(private readonly open: () => Promise<Notes>) {
    this.changes = new EventChanges(open);
  }

  async whileAppending(
    source: EventSource,
    events: readonly EventRow[],
    append: () => Promise<void>,
  ): Promise<void> {
    if (!source.stored.rollups) return append();
    const times = events.map((event) => TimeOf(source, event));
    return this.changes.whileAppending(source.partition, times, append);
  }

  async read(
    source: EventSource,
    selection: EventRollupSelection,
    request: EventRollupRequest,
  ): Promise<EventAggregateRow[]> {
    const rollup = rollupOf(source, selection.rollup);
    const notes = await this.open();
    const reading = new RollupReading(notes, this.changes, source, rollup);
    const rows = await reading.rows(selection);
    return rollup.answer(rows.filter(rollup.selector(selection)), request);
  }

  async readKept(
    source: EventSource,
    selection: EventRollupSelection,
    limit: number,
  ): Promise<KeptRollupRow[]> {
    const rollup = rollupOf(source, selection.rollup);
    return keptRowsOf(await this.open(), source, rollup).page(selection, limit);
  }

  /** The workspaces that have kept rows of a stream. */
  async tenants({ name, rollups }: EventStreamSchema): Promise<string[]> {
    if (!rollups) return [];
    return (await this.open())
      .table("kept_rows")
      .filter((row) => row.key("stream").eq(name))
      .distinct("tenant")
      .run();
  }

  /** Keeps the figures of the events before `to`, then deletes these events. */
  async expire(source: EventSource, to: Date): Promise<void> {
    const expired = RangeOf({ to });
    if (!source.stored.rollups) {
      await EventsIn(source, expired).delete().run();
      return;
    }
    if ((await FirstEventIn(source, expired)) === undefined) return;
    await this.inTurn(source.partition, async (writing) => {
      for (;;) {
        const first = await FirstEventIn(source, expired);
        if (first === undefined) return;
        const start = StartOf(first, DAY);
        const day = Overlap({ from: start, to: start + DAY }, expired);
        await this.changes.whileChanging(source.partition, [start], () =>
          this.expireDay(source, day, writing),
        );
      }
    });
  }

  /** Purges events, then the kept rows that the purge reaches. */
  async purge(
    source: EventSource,
    selection: EventSelection,
    purgeEvents: () => Promise<void>,
  ): Promise<void> {
    if (!source.stored.rollups) return purgeEvents();
    await this.whileChangingAny(source, async ({ notes, checkTurn }) => {
      await purgeEvents();
      for (const reached of KeptRowsPurged(source.stored, selection)) {
        const kept = keptRowsOf(
          notes,
          source,
          rollupOf(source, reached.rollup),
        );
        await kept.delete(await kept.find(reached), checkTurn);
      }
    });
  }

  /** Rewrites events, then the kept rows that the rewrite reaches. */
  async rewrite(
    source: EventSource,
    selection: EventSelection,
    set: Readonly<Record<string, EventValue>>,
    rewriteEvents: () => Promise<void>,
  ): Promise<void> {
    if (!source.stored.rollups) return rewriteEvents();
    await this.whileChangingAny(source, async ({ notes, checkTurn }) => {
      await rewriteEvents();
      for (const change of KeptRowsRewritten(source.stored, selection, set)) {
        const { rollup } = change.selection;
        const kept = keptRowsOf(notes, source, rollupOf(source, rollup));
        const groups = Object.fromEntries(
          Object.entries(change.set).map(([name, value]) => [
            name,
            PlainOf(value),
          ]),
        );
        await kept.regroup(
          await kept.find(change.selection),
          groups,
          checkTurn,
        );
      }
    });
  }

  async writeKept(
    source: EventSource,
    name: string,
    rows: readonly KeptRollupRow[],
  ): Promise<void> {
    if (rows.length === 0) return;
    const { partition } = source;
    const rollup = rollupOf(source, name);
    const starts = rows.map(({ start }) => start.getTime());
    await this.inTurn(partition, async ({ notes, checkTurn }) => {
      const epoch = await this.changes.epochOf(partition);
      await this.changes.whileChanging(partition, starts, () =>
        keptRowsOf(notes, source, rollup).replace(
          rows.map((row) => rollup.unnamed(row)),
          epoch,
          checkTurn,
        ),
      );
    });
  }

  async purgeKept(
    source: EventSource,
    selection: EventRollupSelection,
  ): Promise<void> {
    const { partition } = source;
    const rollup = rollupOf(source, selection.rollup);
    const notes = await this.open();
    const kept = keptRowsOf(notes, source, rollup);
    if ((await kept.find(selection)).length > 0) {
      await this.inTurn(partition, async ({ checkTurn }) => {
        const rows = await kept.find(selection);
        const starts = rows.map(({ start }) => start.getTime());
        await this.changes.whileChanging(partition, starts, () =>
          kept.delete(rows, checkTurn),
        );
      });
    }
    await NotesIn(
      notes.table("counted_spans"),
      partition,
      RangeOf(selection),
      rollup.name,
    )
      .delete()
      .run();
  }

  private async expireDay(
    source: EventSource,
    day: TimeRange,
    { notes, checkTurn }: Writing,
  ): Promise<void> {
    const { partition, table, definition } = source;
    const counting = Object.keys(definition.rollups ?? {}).map((name) => {
      const rollup = rollupOf(source, name);
      return { rollup, rows: rollup.gathered() };
    });
    const ids: string[] = [];
    await EachEventIn(
      source,
      day,
      ["_id", ...counting.flatMap(({ rollup }) => rollup.columns)],
      (event) => {
        ids.push(event._id);
        for (const { rollup, rows } of counting) rows.add(rollup.rowOf(event));
      },
    );
    const epoch = await this.changes.epochOf(partition);
    for (const { rollup, rows } of counting) {
      const kept = keptRowsOf(notes, source, rollup);
      await kept.insertMissing(rows, day, epoch, checkTurn);
    }
    await DeleteRows(table, ids, checkTurn);
    await NotesIn(notes.table("counted_spans"), partition, day).delete().run();
  }

  private async inTurn(
    partition: EventPartition,
    work: (writing: Writing) => Promise<void>,
  ): Promise<void> {
    const notes = await this.open();
    await InTurn(notes.table("purges"), PartitionKey(partition), (checkTurn) =>
      work({ notes, checkTurn }),
    );
  }

  /** Runs a change that can reach any day, and forgets what was counted before: it may name what is erased. */
  private async whileChangingAny(
    { partition }: EventSource,
    work: (writing: Writing) => Promise<void>,
  ): Promise<void> {
    await this.inTurn(partition, (writing) =>
      this.changes.whileChangingAny(partition, async () => {
        await work(writing);
        await NotesIn(
          writing.notes.table("counted_spans"),
          partition,
          RangeOf(),
        )
          .delete()
          .run();
      }),
    );
  }
}
