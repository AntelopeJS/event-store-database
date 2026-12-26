import { createHash } from "node:crypto";
import type {
  EventAggregateRow,
  EventAverage,
  EventFigureSchema,
  EventRollupRequest,
  EventRollupSchema,
  EventRollupSelection,
  EventScalar,
  EventStreamSchema,
  KeptRollupRow,
} from "@antelopejs/interface-event-store";

import type { EventRow } from "./event-table";
import {
  Compare,
  FieldConditionsIn,
  IsNumber,
  IsPlainValue,
  PlainOf,
  type PlainValue,
  type Reader,
  ReaderAt,
  TestOf,
} from "./event-values";

/** A figure that merges: an average as its sum and its count, a date as its milliseconds, `null` when empty. */
export type PlainFigure = number | EventAverage | null;

/** The figures of one bucket and one set of groups, in the order the rollup declares them. */
export interface RollupRow {
  start: number;
  groups: readonly PlainValue[];
  figures: readonly PlainFigure[];
}

/** A row by the names of its groups and figures, as `kept_rows` stores it. */
export interface NamedRow {
  start: Date;
  groups: Record<string, PlainValue>;
  figures: Record<string, PlainFigure>;
}

interface Group {
  name: string;
  isDate: boolean;
  read: Reader<EventRow>;
}

interface Figure {
  name: string;
  isDate: boolean;
  op: EventFigureSchema["op"];
  read: (event: EventRow) => PlainFigure;
}

/** The one value of the first group that a read is about. */
export interface OneGroup {
  name: string;
  /** What the group reads of an event. */
  path: string;
  value: EventScalar | null;
}

interface Split {
  name: string;
  isDate: boolean;
  read: Reader<RollupRow>;
}

const START = "start";

function figureReader(schema: EventFigureSchema): Figure["read"] {
  if (schema.op === "count") {
    const isCounted = TestOf({ all: schema.where ?? [] }, ReaderAt);
    return (event) => (isCounted(event) ? 1 : null);
  }
  const read = ReaderAt(schema.path);
  const isAverage = schema.op === "avg";
  return (event) => {
    const value = read(event);
    if (!IsNumber(value)) return null;
    return isAverage ? { sum: value, count: 1 } : value;
  };
}

function merged(
  op: Figure["op"],
  left: PlainFigure,
  right: PlainFigure,
): PlainFigure {
  if (left === null || right === null) return left ?? right;
  if (IsNumber(left) && IsNumber(right)) {
    if (op === "min") return Math.min(left, right);
    return op === "max" ? Math.max(left, right) : left + right;
  }
  if (IsNumber(left) || IsNumber(right)) return null;
  return { sum: left.sum + right.sum, count: left.count + right.count };
}

function answerOf({ op }: Figure, figure: PlainFigure): number | null {
  if (figure === null) return op === "count" || op === "sum" ? 0 : null;
  if (IsNumber(figure)) return figure;
  return figure.count > 0 ? figure.sum / figure.count : null;
}

function datedIf<Value extends EventScalar | PlainFigure>(
  isDate: boolean,
  value: Value,
): Value | Date {
  return isDate && IsNumber(value) ? new Date(value) : value;
}

function pathsOf(figure: EventFigureSchema): string[] {
  return figure.op === "count"
    ? (figure.where ?? []).flatMap(FieldConditionsIn).map(({ field }) => field)
    : [figure.path];
}

function isPlainFigure(value: unknown): value is PlainFigure {
  if (value === null || IsNumber(value)) return true;
  return (
    typeof value === "object" &&
    "sum" in value &&
    "count" in value &&
    IsNumber(value.sum) &&
    IsNumber(value.count)
  );
}

function isRollupRow(value: unknown): value is RollupRow {
  return (
    typeof value === "object" &&
    value !== null &&
    "start" in value &&
    "groups" in value &&
    "figures" in value &&
    IsNumber(value.start) &&
    Array.isArray(value.groups) &&
    value.groups.every(IsPlainValue) &&
    Array.isArray(value.figures) &&
    value.figures.every(isPlainFigure)
  );
}

/** Reads rows back from their JSON, or nothing when it holds something else. */
export function RowsFrom(text: string): RollupRow[] | undefined {
  const rows: unknown = JSON.parse(text);
  return Array.isArray(rows) && rows.every(isRollupRow) ? rows : undefined;
}

/** Names the bucket and the groups of a row. */
export function RowKey({
  start,
  groups,
}: Pick<RollupRow, "start" | "groups">): string {
  return JSON.stringify([start, ...groups]);
}

/** Rows of a rollup, one per bucket and set of groups. Those that share both are merged. */
export class RollupRows implements Iterable<RollupRow> {
  private readonly rows = new Map<
    string,
    RollupRow & { figures: PlainFigure[] }
  >();

  constructor(private readonly figures: readonly Pick<Figure, "op">[]) {}

  get size(): number {
    return this.rows.size;
  }

  add({ start, groups, figures }: RollupRow): void {
    const key = RowKey({ start, groups });
    const known = this.rows.get(key);
    if (!known) {
      this.rows.set(key, { start, groups, figures: [...figures] });
      return;
    }
    for (const [index, { op }] of this.figures.entries()) {
      known.figures[index] = merged(op, known.figures[index], figures[index]);
    }
  }

  /** The rows whose bucket and groups `others` does not have. */
  without(others: RollupRows): RollupRow[] {
    return [...this.rows].flatMap(([key, row]) =>
      others.rows.has(key) ? [] : row,
    );
  }

  [Symbol.iterator](): Iterator<RollupRow> {
    return this.rows.values();
  }
}

/** How the rows of a rollup are counted from events, stored and read. */
export class Rollup {
  /** The fields that its groups and figures read. */
  readonly columns: readonly string[];
  /** Differs between two declarations whose rows differ. */
  readonly signature: string;
  private readonly timeOf: Reader<EventRow>;
  private readonly groups: readonly Group[];
  private readonly figures: readonly Figure[];

  constructor(
    { timeField, fields }: EventStreamSchema,
    readonly name: string,
    readonly schema: EventRollupSchema,
  ) {
    const { everyMs, groups, figures } = schema;
    const isDate = (path: string) =>
      Object.hasOwn(fields, path) && fields[path].type === "date";
    this.columns = [
      ...Object.values(groups),
      ...Object.values(figures).flatMap(pathsOf),
    ].map((path) => path.split(".")[0]);
    this.signature = createHash("sha256")
      .update(JSON.stringify([everyMs, groups, figures]))
      .digest("base64url");
    this.timeOf = ReaderAt(timeField);
    this.groups = Object.entries(groups).map(([group, path]) => ({
      name: group,
      isDate: isDate(path),
      read: ReaderAt(path),
    }));
    this.figures = Object.entries(figures).map(([figure, schema]) => ({
      name: figure,
      isDate: schema.op !== "count" && isDate(schema.path),
      op: schema.op,
      read: figureReader(schema),
    }));
  }

  gathered(rows: Iterable<RollupRow> = []): RollupRows {
    const gathering = new RollupRows(this.figures);
    for (const row of rows) gathering.add(row);
    return gathering;
  }

  /** The row that one event gives alone. */
  rowOf(event: EventRow): RollupRow {
    const { everyMs } = this.schema;
    const time = Number(this.timeOf(event));
    return {
      start: Math.floor(time / everyMs) * everyMs,
      groups: this.groups.map(({ read }) => read(event)),
      figures: this.figures.map(({ read }) => read(event)),
    };
  }

  unnamed({ start, groups, figures }: KeptRollupRow): RollupRow {
    return {
      start: start.getTime(),
      groups: this.groups.map(({ name }) => PlainOf(groups[name])),
      figures: this.figures.map(({ name }) => {
        const figure = figures[name] ?? null;
        return figure instanceof Date ? figure.getTime() : figure;
      }),
    };
  }

  named({ start, groups, figures }: RollupRow): NamedRow {
    return {
      start: new Date(start),
      groups: Object.fromEntries(
        this.groups.map(({ name }, index) => [name, groups[index]]),
      ),
      figures: Object.fromEntries(
        this.figures.map(({ name }, index) => [name, figures[index]]),
      ),
    };
  }

  /** A kept row as the contract gives it, with its dates. */
  dated(row: RollupRow): KeptRollupRow {
    const { start, groups, figures } = this.named(row);
    return {
      start,
      groups: Object.fromEntries(
        this.groups.map(({ name, isDate }) => [
          name,
          datedIf<EventScalar | null>(isDate, groups[name]),
        ]),
      ),
      figures: Object.fromEntries(
        this.figures.map(({ name, isDate }) => [
          name,
          datedIf(isDate, figures[name]),
        ]),
      ),
    };
  }

  /** The value a filter asks of the first group, or nothing when it takes several. */
  oneGroupOf(filter: EventRollupSelection["filter"]): OneGroup | undefined {
    const [first] = Object.entries(this.schema.groups);
    if (!first) return undefined;
    const [name, path] = first;
    for (const condition of filter) {
      if (!("op" in condition) || condition.op !== "eq") continue;
      if (condition.field === name) {
        return { name, path, value: condition.value };
      }
    }
    return undefined;
  }

  /** Whether a selection is about a row. */
  selector({
    from,
    to,
    filter,
  }: Omit<EventRollupSelection, "stream">): (row: RollupRow) => boolean {
    const isMet = TestOf({ all: filter }, (name) => this.splitOn(name).read);
    return (row) =>
      (!from || row.start >= from.getTime()) &&
      (!to || row.start < to.getTime()) &&
      isMet(row);
  }

  /** Merges, orders and bounds rows as a read asks. */
  answer(
    rows: Iterable<RollupRow>,
    { groupBy, order, limit }: EventRollupRequest,
  ): EventAggregateRow[] {
    const splits = groupBy.map((name) => this.splitOn(name));
    const merging = this.gathered();
    if (splits.length === 0) {
      const figures = this.figures.map(() => null);
      merging.add({ start: 0, groups: [], figures });
    }
    for (const row of rows) {
      const groups = splits.map(({ read }) => read(row));
      merging.add({ start: 0, groups, figures: row.figures });
    }
    const dates = new Set(
      [...splits, ...this.figures].flatMap(({ name, isDate }) =>
        isDate ? name : [],
      ),
    );
    return [...merging]
      .map(({ groups, figures }) => {
        const values: Record<string, PlainValue> = {};
        for (const [index, { name }] of splits.entries()) {
          values[name] = groups[index];
        }
        for (const [index, figure] of this.figures.entries()) {
          values[figure.name] = answerOf(figure, figures[index]);
        }
        return values;
      })
      .sort((left, right) => {
        for (const { field, direction } of order) {
          const difference = Compare(left[field] ?? null, right[field] ?? null);
          if (difference !== 0) {
            return direction === "asc" ? difference : -difference;
          }
        }
        return 0;
      })
      .slice(0, limit)
      .map((values) => {
        const row: EventAggregateRow = values;
        for (const name of dates) {
          row[name] = datedIf(true, values[name]);
        }
        return row;
      });
  }

  private splitOn(name: string): Split {
    if (name === START) {
      return { name, isDate: true, read: ({ start }) => start };
    }
    const index = this.groups.findIndex((group) => group.name === name);
    if (index < 0) throw new Error(`The rollup ${this.name} has no ${name}`);
    const { isDate } = this.groups[index];
    return { name, isDate, read: ({ groups }) => groups[index] };
  }
}
