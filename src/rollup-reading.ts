import type { EventRollupSelection } from "@antelopejs/interface-event-store";

import { type CountedSpan, type Notes, NotesIn } from "./bookkeeping";
import {
  type DayState,
  type EventChanges,
  PartitionKey,
  SETTLED_AFTER_MS,
} from "./event-changes";
import { EachEventIn, type EventSource, FirstEventIn } from "./event-source";
import { ChunksOf, KeptRows } from "./kept-rows";
import {
  type Rollup,
  type RollupRow,
  type RollupRows,
  RowsFrom,
} from "./rollup-rows";
import {
  DAY,
  HOUR,
  JoinedDays,
  Overlap,
  RangeOf,
  StartOf,
  StartsIn,
  type TimeRange,
} from "./time-range";

type StateOf = (day: number) => DayState;
/** Rows by the start of their hour or day. */
type Spans = Map<number, RollupRow[]>;

const LONGEST_STORED_MS = 3660 * DAY;
const LONGEST_ROWS = 4_000_000;
const SPANS_PER_INSERT = 10;

/**
 * One read of a rollup.
 *
 * It takes the rows of each day that ended from `counted_spans`, and what each
 * ended hour adds to the current day, when nothing has changed since they were
 * counted. It counts the others and stores them for the next read. The events of
 * the current hour are counted each time.
 *
 * An event is deleted only once its row is kept, so a reading that takes the
 * state of the days first, then the events, then the kept rows, misses none.
 */
export class RollupReading {
  private readonly spans;
  private readonly kept;

  constructor(
    notes: Notes,
    private readonly changes: EventChanges,
    private readonly source: EventSource,
    private readonly rollup: Rollup,
  ) {
    this.spans = notes.table("counted_spans");
    this.kept = new KeptRows(
      notes.table("kept_rows"),
      source.partition,
      rollup,
    );
  }

  async rows({ from, to }: EventRollupSelection): Promise<RollupRow[]> {
    const firstEvent = await FirstEventIn(this.source, RangeOf());
    const firstKept = await this.kept.firstStart();
    const first = Math.min(firstEvent ?? Infinity, firstKept ?? Infinity);
    if (!Number.isFinite(first)) return [];

    const now = Date.now() - SETTLED_AFTER_MS;
    const today = StartOf(now, DAY);
    const thisHour = StartOf(now, HOUR);
    const oldest = today - LONGEST_STORED_MS;
    const wanted = {
      from: StartOf(Math.max(first, RangeOf({ from }).from), DAY),
      to: to ? StartOf(to.getTime() + DAY - 1, DAY) : Infinity,
    };
    const older = Overlap(wanted, { from: wanted.from, to: oldest });
    const ended = Overlap(wanted, { from: oldest, to: today });
    const current = Overlap(wanted, { from: today, to: wanted.to });

    const stateOf = await this.changes.statesOf(this.source.partition, [
      ...StartsIn(ended, DAY),
      today,
    ]);
    const days = await this.stored(ended, DAY, stateOf, (starts) =>
      this.countDays(starts),
    );
    const hours = await this.stored(
      Overlap(current, { from: today, to: thisHour }),
      HOUR,
      stateOf,
      (starts) => this.countHours(starts),
    );
    const recent = this.rollup.gathered([
      ...hours,
      ...(await this.count(Overlap(current, { from: thisHour, to: Infinity }))),
    ]);
    return [
      ...(await this.kept.over(await this.count(older), older)),
      ...days,
      ...(await this.kept.over(recent, current)),
    ];
  }

  private async count(range: TimeRange): Promise<RollupRows> {
    const rows = this.rollup.gathered();
    await EachEventIn(this.source, range, this.rollup.columns, (event) => {
      rows.add(this.rollup.rowOf(event));
    });
    return rows;
  }

  private async countDays(days: readonly number[]): Promise<Spans> {
    const spans: Spans = new Map(days.map((day) => [day, []]));
    for (const range of JoinedDays(days)) {
      const rows = await this.kept.over(await this.count(range), range);
      for (const row of rows) spans.get(StartOf(row.start, DAY))?.push(row);
    }
    return spans;
  }

  private async countHours(hours: readonly number[]): Promise<Spans> {
    const spans: Spans = new Map();
    for (const from of hours) {
      spans.set(from, [...(await this.count({ from, to: from + HOUR }))]);
    }
    return spans;
  }

  /** The rows of the hours or the days of a range: those stored, and the others counted now. */
  private async stored(
    range: TimeRange,
    lengthMs: number,
    stateOf: StateOf,
    count: (starts: readonly number[]) => Promise<Spans>,
  ): Promise<RollupRow[]> {
    const starts = StartsIn(range, lengthMs);
    if (starts.length === 0) return [];
    const found = await this.spans
      .getAll(starts.map((start) => this.idOf(start, lengthMs)))
      .run();
    const known = new Map(found.map((span) => [span.start.getTime(), span]));
    const rows: RollupRow[][] = [];
    const missing: number[] = [];
    for (const start of starts) {
      const stored = this.rowsOf(known.get(start), stateOf);
      if (stored) rows.push(stored);
      else missing.push(start);
    }
    if (missing.length > 0) {
      const counted = await count(missing);
      rows.push(...counted.values());
      await this.store(counted, lengthMs, stateOf);
    }
    return rows.flat();
  }

  private rowsOf(
    span: CountedSpan | undefined,
    stateOf: StateOf,
  ): RollupRow[] | undefined {
    if (!span || span.signature !== this.rollup.signature) return undefined;
    const { basis } = stateOf(StartOf(span.start.getTime(), DAY));
    return span.basis === basis ? RowsFrom(span.rows) : undefined;
  }

  /**
   * Stores what was counted, then deletes what this leaves behind: rows that a
   * change has made wrong meanwhile, and the hours of the days that ended.
   */
  private async store(
    counted: Spans,
    lengthMs: number,
    stateOf: StateOf,
  ): Promise<void> {
    const { partition } = this.source;
    const spans = [...counted].flatMap<CountedSpan>(([start, rows]) => {
      const { basis, isSettled } = stateOf(StartOf(start, DAY));
      const text = JSON.stringify(rows);
      if (!isSettled || text.length > LONGEST_ROWS) return [];
      return {
        _id: this.idOf(start, lengthMs),
        stream: partition.stream,
        tenant: partition.tenantId ?? "",
        rollup: this.rollup.name,
        start: new Date(start),
        lengthMs,
        signature: this.rollup.signature,
        basis,
        rows: text,
      };
    });
    if (spans.length === 0) return;
    for (const chunk of ChunksOf(spans, SPANS_PER_INSERT)) {
      await this.spans.insert(chunk, { conflict: "replace" }).run();
    }
    const starts = [...counted.keys()];
    const range = {
      from: Math.min(...starts),
      to: Math.max(...starts) + lengthMs,
    };
    await this.changes.forgetStale(partition, range);
    if (lengthMs !== DAY) return;
    await NotesIn(this.spans, partition, range, this.rollup.name)
      .filter((span) => span.key("lengthMs").eq(HOUR))
      .delete()
      .run();
  }

  private idOf(start: number, lengthMs: number): string {
    return PartitionKey(
      this.source.partition,
      this.rollup.name,
      lengthMs,
      start,
    );
  }
}
