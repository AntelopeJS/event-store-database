import type { EventRollupSelection } from "@antelopejs/interface-event-store";

import { type CountedSpan, type Notes, NotesIn } from "./bookkeeping";
import {
  type EventChanges,
  PartitionKey,
  SETTLED_AFTER_MS,
  type StateOfDay,
} from "./event-changes";
import { EachEventIn, type EventSource, FirstEventIn } from "./event-source";
import { GroupedRows } from "./grouped-rows";
import { ChunksOf, KeptRows } from "./kept-rows";
import { type Rollup, type RollupRow, RowKey, RowsFrom } from "./rollup-rows";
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

type RowsByStart = Map<number, RollupRow[]>;
type SpanKind = Pick<CountedSpan, "origin" | "lengthMs">;

const EVENTS_BY_DAY: SpanKind = { origin: "events", lengthMs: DAY };
const EVENTS_BY_HOUR: SpanKind = { origin: "events", lengthMs: HOUR };
const KEPT_ROWS_BY_DAY: SpanKind = { origin: "kept_rows", lengthMs: DAY };

const LONGEST_STORED_MS = 3660 * DAY;
const LONGEST_ROWS = 4_000_000;
const SPANS_PER_INSERT = 10;

/** One read of a rollup. It counts only the events that no read before it counted. */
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

  /**
   * The rows of the days of a selection. An event goes only once its row is kept,
   * so the kept rows are read last. Each takes the place of what the events give
   * for its bucket and groups.
   */
  async rows({ from, to }: EventRollupSelection): Promise<RollupRow[]> {
    const wanted = {
      from: StartOf(RangeOf({ from }).from, DAY),
      to: to ? StartOf(to.getTime() + DAY - 1, DAY) : Infinity,
    };
    const counted = await this.countedRows(wanted);
    const kept = await this.keptRows(wanted);
    const countedBuckets = new Set(counted.map(({ start }) => start));
    const replaced = new Set(
      kept.filter(({ start }) => countedBuckets.has(start)).map(RowKey),
    );
    return [...counted.filter((row) => !replaced.has(RowKey(row))), ...kept];
  }

  private async countedRows(wanted: TimeRange): Promise<RollupRow[]> {
    const first = await FirstEventIn(this.source, wanted);
    if (first === undefined) return [];
    const now = Date.now() - SETTLED_AFTER_MS;
    const today = StartOf(now, DAY);
    const thisHour = StartOf(now, HOUR);
    const oldest = today - LONGEST_STORED_MS;
    const { to } = wanted;
    const from = StartOf(first, DAY);
    const ended = Overlap({ from, to }, { from: oldest, to: today });
    const hours = Overlap({ from, to }, { from: today, to: thisHour });

    const stateOf = await this.changes.statesOf(
      this.source.partition,
      "events",
      [...StartsIn(ended, DAY), today],
    );
    return [
      ...(await this.count({ from, to: Math.min(to, oldest) })),
      ...(await this.storedOrRead(EVENTS_BY_DAY, ended, stateOf, (days) =>
        this.readDays(days, (range) => this.count(range)),
      )),
      ...(await this.storedOrRead(EVENTS_BY_HOUR, hours, stateOf, (starts) =>
        this.countHours(starts),
      )),
      ...(await this.count({ from: Math.max(from, thisHour), to })),
    ];
  }

  private async keptRows(wanted: TimeRange): Promise<RollupRow[]> {
    const first = await this.kept.firstStart(wanted);
    if (first === undefined) return [];
    const today = StartOf(Date.now(), DAY);
    const oldest = today - LONGEST_STORED_MS;
    const { to } = wanted;
    const from = StartOf(first, DAY);
    const ended = Overlap({ from, to }, { from: oldest, to: today });

    const stateOf = await this.changes.statesOf(
      this.source.partition,
      "kept_rows",
      StartsIn(ended, DAY),
    );
    return [
      ...(await this.kept.rowsIn({ from, to: Math.min(to, oldest) })),
      ...(await this.storedOrRead(KEPT_ROWS_BY_DAY, ended, stateOf, (days) =>
        this.readDays(days, (range) => this.kept.rowsIn(range)),
      )),
      ...(await this.kept.rowsIn({ from: Math.max(from, today), to })),
    ];
  }

  private async count(range: TimeRange): Promise<RollupRow[]> {
    const grouped = await GroupedRows(this.source, range, this.rollup);
    if (grouped) return [...grouped];
    const rows = this.rollup.gathered();
    await EachEventIn(this.source, range, this.rollup.columns, (event) => {
      rows.add(this.rollup.rowOf(event));
    });
    return [...rows];
  }

  private async readDays(
    days: readonly number[],
    read: (range: TimeRange) => Promise<RollupRow[]>,
  ): Promise<RowsByStart> {
    const spans: RowsByStart = new Map(days.map((day) => [day, []]));
    for (const range of JoinedDays(days)) {
      for (const row of await read(range)) {
        spans.get(StartOf(row.start, DAY))?.push(row);
      }
    }
    return spans;
  }

  private async countHours(hours: readonly number[]): Promise<RowsByStart> {
    const spans: RowsByStart = new Map();
    for (const from of hours) {
      spans.set(from, await this.count({ from, to: from + HOUR }));
    }
    return spans;
  }

  private async storedOrRead(
    kind: SpanKind,
    range: TimeRange,
    stateOf: StateOfDay,
    read: (starts: readonly number[]) => Promise<RowsByStart>,
  ): Promise<RollupRow[]> {
    const starts = StartsIn(range, kind.lengthMs);
    if (starts.length === 0) return [];
    const found = await NotesIn(
      this.spans,
      this.source.partition,
      range,
      this.rollup.name,
    )
      .filter((span) =>
        span
          .key("lengthMs")
          .eq(kind.lengthMs)
          .and(span.key("origin").eq(kind.origin)),
      )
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
      const readNow = await read(missing);
      rows.push(...readNow.values());
      await this.store(kind, readNow, stateOf);
    }
    return rows.flat();
  }

  private rowsOf(
    span: CountedSpan | undefined,
    stateOf: StateOfDay,
  ): RollupRow[] | undefined {
    if (!span || span.signature !== this.rollup.signature) return undefined;
    const { basis } = stateOf(StartOf(span.start.getTime(), DAY));
    return span.basis === basis ? RowsFrom(span.rows) : undefined;
  }

  private async store(
    kind: SpanKind,
    read: RowsByStart,
    stateOf: StateOfDay,
  ): Promise<void> {
    const { partition } = this.source;
    const spans = [...read].flatMap<CountedSpan>(([start, rows]) => {
      const { basis, isSettled } = stateOf(StartOf(start, DAY));
      const text = JSON.stringify(rows);
      if (!isSettled || text.length > LONGEST_ROWS) return [];
      return {
        _id: PartitionKey(
          partition,
          this.rollup.name,
          kind.origin,
          kind.lengthMs,
          start,
        ),
        stream: partition.stream,
        tenant: partition.tenantId ?? "",
        rollup: this.rollup.name,
        start: new Date(start),
        ...kind,
        signature: this.rollup.signature,
        basis,
        rows: text,
      };
    });
    if (spans.length === 0) return;
    for (const chunk of ChunksOf(spans, SPANS_PER_INSERT)) {
      await this.spans.insert(chunk, { conflict: "replace" }).run();
    }
    await this.deleteReplaced(kind, [...read.keys()]);
  }

  private async deleteReplaced(
    kind: SpanKind,
    starts: readonly number[],
  ): Promise<void> {
    const { partition } = this.source;
    const range = {
      from: Math.min(...starts),
      to: Math.max(...starts) + kind.lengthMs,
    };
    await this.changes.forgetStale(partition, kind.origin, range);
    if (kind !== EVENTS_BY_DAY) return;
    const hoursOfEndedDays = NotesIn(
      this.spans,
      partition,
      range,
      this.rollup.name,
    ).filter((span) => span.key("lengthMs").eq(HOUR));
    await hoursOfEndedDays.delete().run();
  }
}
