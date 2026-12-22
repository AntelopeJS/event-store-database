import type { EventRollupSelection } from "@antelopejs/interface-event-store";

import type { CountedSpan, Notes } from "./bookkeeping";
import {
  type DayState,
  type EventChanges,
  PartitionKey,
  SETTLED_AFTER_MS,
} from "./event-changes";
import { EachEventIn, type EventSource, FirstEventIn } from "./event-source";
import { KeptRows } from "./kept-rows";
import {
  type Rollup,
  type RollupRow,
  type RollupRows,
  RowsFrom,
} from "./rollup-rows";
import {
  DAY,
  HOUR,
  Overlap,
  RangeOf,
  StartOf,
  StartsIn,
  type TimeRange,
} from "./time-range";

type StateOf = (day: number) => DayState;

const LONGEST_STORED_MS = 3660 * DAY;
const LONGEST_ROWS = 4_000_000;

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
    const days = await this.stored(ended, DAY, stateOf, async (day) =>
      this.kept.over(await this.count(day), day),
    );
    const hours = await this.stored(
      Overlap(current, { from: today, to: thisHour }),
      HOUR,
      stateOf,
      async (hour) => [...(await this.count(hour))],
    );
    const recent = this.rollup.gathered([
      ...hours.flat(),
      ...(await this.count(Overlap(current, { from: thisHour, to: Infinity }))),
    ]);
    return [
      ...(await this.kept.over(await this.count(older), older)),
      ...days.flat(),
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

  /** The rows of each hour or day of a range: those stored, or counted now. */
  private async stored(
    range: TimeRange,
    length: number,
    stateOf: StateOf,
    count: (span: TimeRange) => Promise<RollupRow[]>,
  ): Promise<RollupRow[][]> {
    const starts = StartsIn(range, length);
    if (starts.length === 0) return [];
    const found = await this.spans
      .getAll(starts.map((start) => this.idOf(start, length)))
      .run();
    const known = new Map(found.map((span) => [span.start.getTime(), span]));
    const rows: RollupRow[][] = [];
    const counted: number[] = [];
    for (const start of starts) {
      const span = known.get(start);
      const basis = this.basisOf(start, stateOf);
      const stored = span?.basis === basis ? RowsFrom(span.rows) : undefined;
      if (stored) {
        rows.push(stored);
        continue;
      }
      const missing = await count({ from: start, to: start + length });
      rows.push(missing);
      if (!stateOf(StartOf(start, DAY)).isSettled) continue;
      if (await this.store(start, length, basis, missing)) counted.push(start);
    }
    await this.forget(counted, length, stateOf);
    return rows;
  }

  private async store(
    start: number,
    length: number,
    basis: string,
    rows: readonly RollupRow[],
  ): Promise<boolean> {
    const text = JSON.stringify(rows);
    if (text.length > LONGEST_ROWS) return false;
    const { stream, tenantId = "" } = this.source.partition;
    const span: CountedSpan = {
      _id: this.idOf(start, length),
      stream,
      tenant: tenantId,
      rollup: this.rollup.name,
      start: new Date(start),
      basis,
      rows: text,
    };
    await this.spans.insert(span, { conflict: "replace" }).run();
    return true;
  }

  /**
   * Deletes what was just stored and is no longer needed: the hours of a day that
   * ended, and rows that a purge or a rewrite made wrong meanwhile, since they may
   * name what it erased.
   */
  private async forget(
    counted: readonly number[],
    length: number,
    stateOf: StateOf,
  ): Promise<void> {
    if (counted.length === 0) return;
    const stateNow = await this.changes.statesOf(
      this.source.partition,
      counted.map((start) => StartOf(start, DAY)),
    );
    const wrong = counted.filter(
      (start) => this.basisOf(start, stateNow) !== this.basisOf(start, stateOf),
    );
    const replaced =
      length === DAY
        ? counted.flatMap((day) => StartsIn({ from: day, to: day + DAY }, HOUR))
        : [];
    const ids = [
      ...wrong.map((start) => this.idOf(start, length)),
      ...replaced.map((hour) => this.idOf(hour, HOUR)),
    ];
    if (ids.length > 0) await this.spans.getAll(ids).delete().run();
  }

  private idOf(start: number, length: number): string {
    return PartitionKey(
      this.source.partition,
      this.rollup.name,
      length === DAY ? "day" : "hour",
      start,
    );
  }

  private basisOf(start: number, stateOf: StateOf): string {
    return `${this.rollup.signature} ${stateOf(StartOf(start, DAY)).basis}`;
  }
}
