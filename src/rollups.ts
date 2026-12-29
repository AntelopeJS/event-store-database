import { isDeepStrictEqual } from "node:util";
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
import { DeleteSpans } from "./deadlocks";
import { EventChanges, PartitionKey } from "./event-changes";
import {
  EachEventIn,
  type EventSource,
  EventsIn,
  EventsOf,
  FirstEventIn,
  TimeOf,
} from "./event-source";
import type { EventRow } from "./event-table";
import { PlainOf } from "./event-values";
import { ChangeInParts, type CheckTurn, KeptRows } from "./kept-rows";
import { RollupReading, SharedReading } from "./rollup-reading";
import { Rollup, type RollupRow } from "./rollup-rows";
import { SharedRuns } from "./shared-runs";
import { GroupKey } from "./span-parts";
import {
  DAY,
  DaysOf,
  Overlap,
  RangeOf,
  StartOf,
  type TimeRange,
} from "./time-range";
import { InTurn } from "./turns";

interface WritingTurn {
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

/**
 * The rollups of the streams. On a stream that never had one, only a purge, a
 * rewrite and an expiry cost more queries.
 */
export class Rollups {
  private readonly changes: EventChanges;
  private readonly readings = new SharedRuns<readonly RollupRow[]>();
  private readonly shared = new SharedReading();

  constructor(private readonly open: () => Promise<Notes>) {
    this.changes = new EventChanges(open);
  }

  async whileAppending<Result>(
    source: EventSource,
    events: readonly EventRow[],
    append: () => Promise<Result>,
  ): Promise<Result> {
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
    const days = DaysOf(selection);
    const only = rollup.oneGroupOf(selection.filter);
    const key = PartitionKey(
      source.partition,
      rollup.name,
      rollup.signature,
      days.from,
      days.to,
      ...(only ? [GroupKey(PlainOf(only.value))] : []),
    );
    const rows = await this.readings.run(key, () =>
      new RollupReading(
        notes,
        this.changes,
        source,
        { rollup, only },
        this.shared,
      ).rows(days),
    );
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

  /**
   * Keeps the figures of the events before `to` in every stored rollup, those that
   * this instance does not declare included, then deletes these events. The events
   * of a bucket that `to` cuts stay, whole, until a later call. It leaves them all
   * to a newer instance when that one keeps figures of them that this one does not
   * know.
   */
  async expire(source: EventSource, to: Date): Promise<void> {
    const rollups = Object.values(source.stored.rollups ?? {});
    const longestMs = Math.max(1, ...rollups.map(({ everyMs }) => everyMs));
    const expired = RangeOf({ to: new Date(StartOf(to.getTime(), longestMs)) });
    if (!source.stored.rollups) {
      await this.eachExpiredDay(source, expired, async (day) => {
        await EventsIn(source, day).delete().run();
      });
      return;
    }
    if ((await FirstEventIn(source, expired)) === undefined) return;
    await this.inTurn(source.partition, (writing) =>
      this.eachExpiredDay(source, expired, (day) =>
        this.changes.whileChangingKept(source.partition, [day.from], () =>
          this.changes.whileChangingEvents(source.partition, day.from, () =>
            this.expireDay(source, day, writing),
          ),
        ),
      ),
    );
  }

  /**
   * Runs a purge or a rewrite with the rollups that every instance has declared,
   * those that this one does not know included. An instance that declares one
   * meanwhile may have read the events before they changed, so the change then
   * runs again.
   */
  async withEveryRollup(
    source: EventSource,
    change: (known: EventSource) => Promise<void>,
  ): Promise<void> {
    let stored = await this.storedNow(source);
    for (;;) {
      await change({ ...source, stored });
      const storedSince = await this.storedNow(source);
      if (isDeepStrictEqual(storedSince, stored)) return;
      stored = storedSince;
    }
  }

  /** Purges events, then the kept rows that the purge reaches. */
  async purge(
    source: EventSource,
    selection: EventSelection,
    purgeEvents: () => Promise<void>,
  ): Promise<void> {
    if (!source.stored.rollups) return purgeEvents();
    await this.changeThenForgetCounted(source, async ({ notes, checkTurn }) => {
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

  /**
   * Rewrites events, then the kept rows that the rewrite reaches. It leaves every
   * stored figure as it is when no rollup reads a field of `set`.
   */
  async rewrite(
    source: EventSource,
    selection: EventSelection,
    set: Readonly<Record<string, EventValue>>,
    rewriteEvents: () => Promise<void>,
  ): Promise<void> {
    const isRead = Object.keys(source.stored.rollups ?? {}).some((name) =>
      rollupOf(source, name).columns.some((field) => Object.hasOwn(set, field)),
    );
    if (!isRead) return rewriteEvents();
    await this.changeThenForgetCounted(source, async ({ notes, checkTurn }) => {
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
      await this.changes.whileChangingKept(partition, starts, () =>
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
        await this.changes.whileChangingKept(partition, starts, () =>
          kept.delete(rows, checkTurn),
        );
      });
    }
    await DeleteSpans(
      NotesIn(
        notes.table("counted_spans"),
        partition,
        RangeOf(selection),
        rollup.name,
      ),
    );
  }

  private async storedNow({
    definition,
    stored,
  }: EventSource): Promise<EventStreamSchema> {
    const streams = (await this.open()).table("streams");
    return (await streams.get(definition.name).run())?.schema ?? stored;
  }

  /**
   * Whether a rollup, or a figure of one, was declared since this instance read
   * the stored declarations. One that nobody declares any more was there already.
   */
  private async isOutdated(source: EventSource): Promise<boolean> {
    const known = new Map(Object.entries(source.stored.rollups ?? {}));
    const { rollups = {} } = await this.storedNow(source);
    return Object.entries(rollups).some(([name, { figures }]) => {
      const knownFigures = known.get(name)?.figures ?? {};
      return Object.keys(figures).some(
        (figure) => !Object.hasOwn(knownFigures, figure),
      );
    });
  }

  /**
   * Runs `expire` on the expired events of one day at a time, the oldest first,
   * so no statement takes a whole backlog.
   */
  private async eachExpiredDay(
    source: EventSource,
    expired: TimeRange,
    expire: (day: TimeRange) => Promise<void>,
  ): Promise<void> {
    for (;;) {
      const first = await FirstEventIn(source, expired);
      if (first === undefined || (await this.isOutdated(source))) return;
      const start = StartOf(first.time, DAY);
      await expire(Overlap({ from: start, to: start + DAY }, expired));
    }
  }

  private async expireDay(
    source: EventSource,
    day: TimeRange,
    { notes, checkTurn }: WritingTurn,
  ): Promise<void> {
    const { partition, stored } = source;
    const counting = Object.keys(stored.rollups ?? {}).map((name) => {
      const rollup = rollupOf(source, name);
      return { rollup, rows: rollup.gathered() };
    });
    const counted: { _id: string; at: number }[] = [];
    await EachEventIn(
      source,
      day,
      ["_id", ...counting.flatMap(({ rollup }) => rollup.columns)],
      (event) => {
        counted.push({ _id: event._id, at: TimeOf(source, event) });
        for (const { rollup, rows } of counting) rows.add(rollup.rowOf(event));
      },
    );
    const epoch = await this.changes.epochOf(partition);
    for (const { rollup, rows } of counting) {
      const kept = keptRowsOf(notes, source, rollup);
      await kept.insertMissing(rows, day, epoch, checkTurn);
    }
    await ChangeInParts(counted, checkTurn, (ids, range) =>
      EventsOf(source, ids, range).delete().run(),
    );
    await DeleteSpans(NotesIn(notes.table("counted_spans"), partition, day));
  }

  private async inTurn(
    partition: EventPartition,
    work: (writing: WritingTurn) => Promise<void>,
  ): Promise<void> {
    const notes = await this.open();
    await InTurn(notes.table("purges"), PartitionKey(partition), (checkTurn) =>
      work({ notes, checkTurn }),
    );
  }

  private async changeThenForgetCounted(
    { partition }: EventSource,
    work: (writing: WritingTurn) => Promise<void>,
  ): Promise<void> {
    await this.inTurn(partition, (writing) =>
      this.changes.whileChangingAny(partition, async () => {
        await work(writing);
        await DeleteSpans(
          NotesIn(writing.notes.table("counted_spans"), partition, RangeOf()),
        );
      }),
    );
  }
}
