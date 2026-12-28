import { randomUUID } from "node:crypto";
import type { Selection } from "@antelopejs/interface-database";

import {
  type CountedSpan,
  type Notes,
  NotesIn,
  type SpanPart,
  type StoredRows,
} from "./bookkeeping";
import { DeleteSpans, WasUndone } from "./deadlocks";
import {
  type EventChanges,
  PartitionKey,
  SETTLED_AFTER_MS,
  type StateOfDay,
} from "./event-changes";
import {
  EachEventIn,
  type EventSource,
  EventsIn,
  type FirstEvent,
  FirstEventIn,
} from "./event-source";
import { GroupedRows, IsAlikeInQueries } from "./grouped-rows";
import { ChunksOf, KeptRows } from "./kept-rows";
import { PlainOf, type PlainValue } from "./event-values";
import { ParsedSpans } from "./parsed-spans";
import {
  type OneGroup,
  Rollup,
  type RollupRow,
  RowKey,
  RowsFrom,
} from "./rollup-rows";
import { SharedRuns } from "./shared-runs";
import { BytesOf, CutInParts, GroupKey, PartsWith } from "./span-parts";
import {
  DAY,
  HOUR,
  JoinedSpans,
  Overlap,
  StartOf,
  StartsIn,
  type TimeRange,
} from "./time-range";

type RowsByStart = Map<number, RollupRow[]>;
type SpanKind = Pick<CountedSpan, "origin" | "lengthMs">;
type StoredIn = (notes: Selection<StoredRows>) => Selection<StoredRows>;
type StillHolds = (span: Pick<StoredRows, "start" | "basis">) => boolean;

/** Stored rows that are not read back from their JSON yet. */
interface FoundRows {
  start: Date;
  basis: string;
  read: () => readonly RollupRow[] | undefined;
}

const EVENTS_BY_DAY: SpanKind = { origin: "events", lengthMs: DAY };
const EVENTS_BY_HOUR: SpanKind = { origin: "events", lengthMs: HOUR };
const KEPT_ROWS_BY_DAY: SpanKind = { origin: "kept_rows", lengthMs: DAY };

const LONGEST_STORED_MS = 3660 * DAY;
const LONGEST_ROWS_IN_BYTES = 15_000_000;
const SPANS_PER_INSERT = 10;
const PARTS_PER_INSERT = 100;
const MOST_EVENTS_JOINED = 32_000;
const NO_ROWS = "[]";

interface AskedRows {
  rollup: Rollup;
  /** The value of the first group they have, when the read is about one. */
  only: OneGroup | undefined;
}

/** What the reads of an instance share. */
export class SharedReading {
  readonly parsed = new ParsedSpans();
  readonly runningHours = new SharedRuns<readonly RollupRow[]>();
}

/** One read of a rollup. It counts only the events that no read before it counted. */
export class RollupReading {
  private readonly rollup;
  private readonly only;
  private readonly spans;
  private readonly kept;

  constructor(
    notes: Notes,
    private readonly changes: EventChanges,
    private readonly source: EventSource,
    { rollup, only }: AskedRows,
    private readonly shared: SharedReading,
  ) {
    this.rollup = rollup;
    this.only = only;
    this.spans = notes.table("counted_spans");
    this.kept = new KeptRows(
      notes.table("kept_rows"),
      source.partition,
      rollup,
    );
  }

  /**
   * The rows of whole days. A read about one value of the first group takes only
   * the rows of that value out of the database, except on a day or an hour that it
   * counts for good, for every value. An event goes only once its row is kept, so
   * the kept rows are read last. Each takes the place of what the events give for
   * its bucket and groups.
   */
  async rows(wanted: TimeRange): Promise<RollupRow[]> {
    const counted = await this.countedRows(wanted);
    const kept = await this.keptRows(wanted);
    if (kept.length === 0) return counted;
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
    const count = (range: TimeRange) => this.count(range, first);
    const { to } = wanted;
    const from = StartOf(first.time, DAY);
    const ended = Overlap({ from, to }, { from: oldest, to: today });
    const hours = Overlap({ from, to }, { from: today, to: thisHour });

    const stateOf = await this.changes.statesOf(
      this.source.partition,
      "events",
      [...StartsIn(ended, DAY), today],
    );
    return [
      ...(await count({ from, to: Math.min(to, oldest) })),
      ...(await this.storedOrRead(EVENTS_BY_DAY, ended, stateOf, (days) =>
        this.readSpans(days, DAY, count),
      )),
      ...(await this.storedOrRead(EVENTS_BY_HOUR, hours, stateOf, (starts) =>
        this.countHours(starts, first),
      )),
      ...(await this.countRunningHour(
        { from: Math.max(from, thisHour), to },
        first,
      )),
    ];
  }

  /**
   * The rows of what is not over yet, which no span keeps. Reads of any range
   * that start together and take the same groups count it once. On MongoDB, a read
   * about `null` counts every group: the rows of `null` include the values of
   * another type than their field, which a query for `null` misses.
   */
  private countRunningHour(
    range: TimeRange,
    first: FirstEvent,
  ): Promise<readonly RollupRow[]> {
    const { definition, partition } = this.source;
    const asked = this.only && {
      field: this.only.path,
      op: "eq" as const,
      value: this.only.value,
    };
    const isMissedByQuery = first.ranksNull && asked?.value === null;
    const filter =
      asked && !isMissedByQuery && IsAlikeInQueries(definition, asked)
        ? [asked]
        : [];
    const key = PartitionKey(
      partition,
      this.rollup.name,
      this.rollup.signature,
      range.from,
      range.to,
      ...filter.map(({ value }) => GroupKey(PlainOf(value))),
    );
    return this.shared.runningHours.run(key, () =>
      this.count(range, first, { ...this.source, filter }),
    );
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
      ...(await this.kept.rowsIn(
        { from, to: Math.min(to, oldest) },
        this.only,
      )),
      ...(await this.storedOrRead(KEPT_ROWS_BY_DAY, ended, stateOf, (days) =>
        this.readSpans(days, DAY, (range) => this.kept.rowsIn(range)),
      )),
      ...(await this.kept.rowsIn(
        { from: Math.max(from, today), to },
        this.only,
      )),
    ];
  }

  private async count(
    range: TimeRange,
    first: FirstEvent,
    source = this.source,
    rollup = this.rollup,
  ): Promise<RollupRow[]> {
    const grouped = await GroupedRows(source, range, rollup, first);
    if (grouped) return [...grouped];
    const rows = rollup.gathered();
    await EachEventIn(source, range, rollup.columns, (event) => {
      rows.add(rollup.rowOf(event));
    });
    return [...rows];
  }

  private async readSpans(
    starts: readonly number[],
    length: number,
    read: (range: TimeRange) => Promise<RollupRow[]>,
  ): Promise<RowsByStart> {
    const spans: RowsByStart = new Map(starts.map((start) => [start, []]));
    for (const range of JoinedSpans(starts, length)) {
      for (const row of await read(range)) {
        spans.get(StartOf(row.start, length))?.push(row);
      }
    }
    return spans;
  }

  /** Counts by the hour, whatever the buckets of the rollup, so each row tells its hour. */
  private async countHours(
    hours: readonly number[],
    first: FirstEvent,
  ): Promise<RowsByStart> {
    const { name, schema } = this.rollup;
    const hourly = new Rollup(this.source.definition, name, {
      ...schema,
      everyMs: HOUR,
    });
    const spans = await this.readSpans(hours, HOUR, async (joined) => {
      const rows: RollupRow[][] = [];
      for (const range of await this.rangesToCount(joined)) {
        rows.push(await this.count(range, first, this.source, hourly));
      }
      return rows.flat();
    });
    const inBuckets = (row: RollupRow) => ({
      ...row,
      start: StartOf(row.start, schema.everyMs),
    });
    return new Map(
      [...spans].map(([hour, rows]) => [hour, rows.map(inBuckets)]),
    );
  }

  /**
   * Joined hours together, or one by one when they hold many events: the parts of
   * a range are alike in length, so one of them would hold a whole burst.
   */
  private async rangesToCount(joined: TimeRange): Promise<TimeRange[]> {
    const hours = StartsIn(joined, HOUR);
    if (hours.length === 1) return [joined];
    const events = await EventsIn(this.source, joined)
      .slice(0, MOST_EVENTS_JOINED)
      .count()
      .run();
    if (events < MOST_EVENTS_JOINED) return [joined];
    return hours.map((from) => ({ from, to: from + HOUR }));
  }

  private async storedOrRead(
    kind: SpanKind,
    range: TimeRange,
    stateOf: StateOfDay,
    read: (starts: readonly number[]) => Promise<RowsByStart>,
  ): Promise<RollupRow[]> {
    const starts = StartsIn(range, kind.lengthMs);
    if (starts.length === 0) return [];
    const known = await this.knownRows(kind, range, stateOf);
    const rows: (readonly RollupRow[])[] = [];
    const missing: number[] = [];
    for (const start of starts) {
      const stored = known.get(start);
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

  /** The stored rows that still hold, by the start of their span. */
  private async knownRows(
    kind: SpanKind,
    range: TimeRange,
    stateOf: StateOfDay,
  ): Promise<ReadonlyMap<number, readonly RollupRow[]>> {
    const storedIn: StoredIn = (notes) =>
      NotesIn(notes, this.source.partition, range, this.rollup.name).filter(
        (span) =>
          span
            .key("origin")
            .eq(kind.origin)
            .and(span.key("signature").eq(this.rollup.signature)),
      );
    const stillHolds: StillHolds = ({ start, basis }) =>
      basis === stateOf(StartOf(start.getTime(), DAY)).basis;
    const found = this.only
      ? await this.partsOfValue(
          storedIn(this.spans),
          kind,
          PlainOf(this.only.value),
        )
      : await this.wholeSpans(
          (notes) =>
            storedIn(notes).filter((span) =>
              span.key("lengthMs").eq(kind.lengthMs),
            ),
          StartsIn(range, kind.lengthMs).map((start) => this.idOf(kind, start)),
          stillHolds,
        );
    const known = new Map<number, readonly RollupRow[]>();
    for (const { start, read } of found.filter(stillHolds)) {
      const rows = read();
      if (rows) known.set(start.getTime(), rows);
    }
    return known;
  }

  /** Downloads the rows of the spans that the instance does not hold already. */
  private async wholeSpans(
    storedIn: StoredIn,
    ids: readonly string[],
    stillHolds: StillHolds,
  ): Promise<FoundRows[]> {
    const { parsed } = this.shared;
    const download = async (notes: Selection<StoredRows>) =>
      (await storedIn(notes).run()).map((span) => ({
        ...span,
        read: () => parsed.rowsOf(span),
      }));
    if (!parsed.holdsVersionOfAny(ids)) return download(this.spans);

    const listed = await storedIn(this.spans)
      .pluck("_id", "start", "basis", "part")
      .run();
    const held: FoundRows[] = [];
    const missing: string[] = [];
    for (const span of listed.filter(stillHolds)) {
      const { signature } = this.rollup;
      const rows = parsed.heldRowsOf({ ...span, signature });
      if (rows) held.push({ ...span, read: () => rows });
      else missing.push(span._id);
    }
    if (missing.length === 0) return held;
    return [...held, ...(await download(this.spans.getAll(missing)))];
  }

  /** Reads of each part that can hold a value only the rows of that value. */
  private async partsOfValue(
    stored: Selection<StoredRows>,
    { lengthMs }: SpanKind,
    value: PlainValue,
  ): Promise<FoundRows[]> {
    const key = GroupKey(value);
    const names = PartsWith(key);
    const parts = await stored
      .filter((part) => part.key("partOfMs").eq(lengthMs))
      .filter((part) =>
        names
          .map((name) => part.key("part").eq(name))
          .reduce((met, isNamed) => met.or(isNamed)),
      )
      .map((part) => ({
        start: part.key("start"),
        basis: part.key("basis"),
        rows: part
          .key("rowsByGroup")
          .cast<Record<string, string>[]>()
          .index(0)
          .key(key)
          .default(NO_ROWS),
      }))
      .run();
    return parts.map(({ start, basis, rows }) => ({
      start,
      basis,
      read: () => RowsFrom(rows),
    }));
  }

  /**
   * Stores what was read, for the reads to come. It stops at an insert that a
   * deadlock undid: the other write went on, so these rows may be the older ones.
   */
  private async store(
    kind: SpanKind,
    read: RowsByStart,
    stateOf: StateOfDay,
  ): Promise<void> {
    const { partition } = this.source;
    const spans = [...read].flatMap<CountedSpan>(([start, rows]) => {
      const { basis, isSettled } = stateOf(StartOf(start, DAY));
      const text = JSON.stringify(rows);
      if (!isSettled || Buffer.byteLength(text) > LONGEST_ROWS_IN_BYTES) {
        return [];
      }
      return {
        _id: this.idOf(kind, start),
        stream: partition.stream,
        tenant: partition.tenantId ?? "",
        rollup: this.rollup.name,
        start: new Date(start),
        ...kind,
        signature: this.rollup.signature,
        basis,
        part: randomUUID(),
        rows: text,
      };
    });
    if (spans.length === 0) return;
    for (const rows of this.insertsOf(spans, read)) {
      const insert = this.spans.insert(rows, { conflict: "replace" });
      if (await WasUndone(insert)) break;
    }
    await this.deleteReplaced(kind, [...read.keys()]);
  }

  private *insertsOf(
    spans: readonly CountedSpan[],
    read: RowsByStart,
  ): Generator<(CountedSpan | SpanPart)[]> {
    for (const chunk of ChunksOf(spans, SPANS_PER_INSERT)) {
      yield chunk;
      const parts = chunk.flatMap((span) =>
        this.partsOf(span, read.get(span.start.getTime()) ?? []),
      );
      yield* ChunksOf(parts, PARTS_PER_INSERT);
    }
  }

  private idOf(
    { origin, lengthMs }: SpanKind,
    start: number,
    ...part: string[]
  ): string {
    return PartitionKey(
      this.source.partition,
      this.rollup.name,
      origin,
      lengthMs,
      start,
      ...part,
    );
  }

  private partsOf(
    { rows: text, lengthMs, ...span }: CountedSpan,
    rows: readonly RollupRow[],
  ): SpanPart[] {
    if (Object.keys(this.rollup.schema.groups).length === 0) return [];
    const kind = { origin: span.origin, lengthMs };
    return CutInParts(rows, text.length)
      .filter((cut) => BytesOf(cut) <= LONGEST_ROWS_IN_BYTES)
      .map((cut) => ({
        ...span,
        _id: this.idOf(kind, span.start.getTime(), cut.part),
        partOfMs: lengthMs,
        ...cut,
      }));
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
    ).filter((span) =>
      span.key("lengthMs").eq(HOUR).or(span.key("partOfMs").eq(HOUR)),
    );
    await DeleteSpans(hoursOfEndedDays);
  }
}
