import { Logging } from "@antelopejs/interface-core/logging";
import type {
  Selection,
  Stream,
  ValueProxy,
} from "@antelopejs/interface-database";
import type {
  EventFieldType,
  EventFigureSchema,
  EventRollupSchema,
  EventScalar,
  EventStreamSchema,
  EventValue,
} from "@antelopejs/interface-event-store";

import { EpochOf } from "./aggregate";
import {
  EARLIEST,
  HoldsJson,
  IsNumberAt,
  IsText,
  Meets,
  type RowProxy,
  ValueAt,
} from "./conditions";
import { type EventSource, EventsIn, type FirstEvent } from "./event-source";
import type { EventRow } from "./event-table";
import {
  type FieldCondition,
  FieldConditionsIn,
  IsNumber,
  PlainOf,
} from "./event-values";
import { IsContainer } from "./stored-event";
import type { PlainFigure, Rollup, RollupRow, RollupRows } from "./rollup-rows";
import { LATEST } from "./selection";
import {
  DAY,
  HOUR,
  Overlap,
  PartsOf,
  StartsIn,
  type TimeRange,
} from "./time-range";

type FieldValue = ValueProxy<EventScalar | null>;
type Test = ValueProxy<boolean>;
type ColumnType = Exclude<EventFieldType, "json">;
type AverageOfNumbers = { sum: number; count: number };

interface GroupedRow {
  group: { start: number } & Record<`g${number}`, EventValue | undefined>;
  figures: Record<`f${number}`, EventValue | AverageOfNumbers | undefined>;
  mistypedEvents: number;
}

const PARTS_AT_ONCE = 4;
const EVENTS_PER_PART = 2000;
const MOST_ROUNDS = 8;
const LIST_INDEX = /\.\d+(?:\.|$)/;

const HAS_TYPE: Record<ColumnType, (row: RowProxy, field: string) => Test> = {
  string: (row, field) => ValueAt(row, field).cast<string>().match(""),
  number: IsNumberAt,
  boolean: (row, field) =>
    ValueAt(row, field).eq(true).or(ValueAt(row, field).eq(false)),
  date: (row, field) => {
    const date = ValueAt(row, field).cast<Date>();
    return date.ge(EARLIEST).and(date.le(LATEST));
  },
};

/**
 * Whether every database takes the rows on a condition that this module does. They
 * differ on the case and the order of texts, on whether an object in a `json`
 * field is a value, and on a path into a list.
 */
export function IsAlikeInQueries(
  schema: EventStreamSchema,
  condition: FieldCondition,
): boolean {
  if (LIST_INDEX.test(condition.field)) return false;
  switch (condition.op) {
    case "eq":
    case "ne":
      return condition.value !== null || !HoldsJson(schema, condition.field);
    case "in":
      return true;
    case "contains":
    case "notContains":
      return false;
    default:
      return !IsText(condition.value);
  }
}

/** Whether every database gives the figures of a rollup as this module does. */
function isGroupable(
  schema: EventStreamSchema,
  { groups, figures }: EventRollupSchema,
): boolean {
  const conditions = Object.values(figures).flatMap((figure) =>
    figure.op === "count"
      ? (figure.where ?? []).flatMap(FieldConditionsIn)
      : [],
  );
  const paths = [
    ...Object.values(groups),
    ...Object.values(figures).flatMap((figure) =>
      figure.op === "count" ? [] : figure.path,
    ),
  ];
  return (
    conditions.every((condition) => IsAlikeInQueries(schema, condition)) &&
    !paths.some((path) => LIST_INDEX.test(path))
  );
}

function numbered<Value>(
  letter: string,
  values: readonly Value[],
): Record<string, Value> {
  return Object.fromEntries(
    values.map((value, index) => [`${letter}${index}`, value]),
  );
}

/** Whether one of the fields holds a value of another type, which MongoDB allows. */
function isMistyped(
  row: RowProxy,
  schema: EventStreamSchema,
  fields: readonly string[],
): Test {
  return fields.reduce<Test>(
    (met, field) => {
      const { type } = schema.fields[field];
      if (type === "json") return met;
      const isFilled = Meets(row, schema, { field, op: "ne", value: null });
      return met.or(isFilled.and(HAS_TYPE[type](row, field).not()));
    },
    Meets(row, schema, { any: [] }),
  );
}

function figureOf(
  events: Stream<EventRow>,
  name: string,
  schema: EventStreamSchema,
  figure: EventFigureSchema,
) {
  if (figure.op === "count") {
    return figure.where
      ? events.filter((event) => event.key(name).cast<boolean>()).count()
      : events.count();
  }
  const numbers = events.filter((event) => IsNumberAt(event, name));
  if (figure.op === "avg") {
    return { sum: numbers.sum(name), count: numbers.count() };
  }
  return (HoldsJson(schema, figure.path) ? numbers : events)[figure.op](name);
}

function groupedQuery(
  events: Selection<EventRow>,
  schema: EventStreamSchema,
  { schema: { everyMs, groups, figures }, columns }: Rollup,
): Stream<GroupedRow> {
  const measured = Object.values(figures);
  const fields = Object.keys(schema.fields).filter((field) =>
    columns.includes(field),
  );
  return events
    .map((row) => ({
      group: {
        start: EpochOf(ValueAt(row, schema.timeField)).div(everyMs).floor(),
        ...numbered(
          "g",
          Object.values(groups).map((path) => ValueAt(row, path)),
        ),
      },
      mistyped: isMistyped(row, schema, fields),
      ...numbered(
        "f",
        measured.map((figure): FieldValue | Test =>
          figure.op === "count"
            ? Meets(row, schema, { all: figure.where ?? [] })
            : ValueAt(row, figure.path),
        ),
      ),
    }))
    .cast<EventRow>()
    .group("group", (grouped, group) => ({
      group,
      figures: numbered(
        "f",
        measured.map((figure, index) =>
          figureOf(grouped, `f${index}`, schema, figure),
        ),
      ),
      mistypedEvents: grouped
        .filter((event) => event.key("mistyped").cast<boolean>())
        .count(),
    }))
    .cast<GroupedRow>();
}

function isAverage(value: EventValue | undefined): value is AverageOfNumbers {
  return IsContainer(value) && "sum" in value && "count" in value;
}

function plainFigureOf(value: EventValue | undefined): PlainFigure {
  if (isAverage(value)) return value.count > 0 ? value : null;
  const plain = PlainOf(value);
  return IsNumber(plain) ? plain : null;
}

function rowOf(
  { group, figures }: GroupedRow,
  { everyMs, groups, figures: measured }: EventRollupSchema,
): RollupRow {
  return {
    start: group.start * everyMs,
    groups: Object.keys(groups).map((_, index) =>
      PlainOf(group[`g${index}` as const]),
    ),
    figures: Object.keys(measured).map((_, index) =>
      plainFigureOf(figures[`f${index}` as const]),
    ),
  };
}

/**
 * The parts to group a range in, none when it is empty, and nothing when the module
 * counts it faster. MongoDB, which ranks `null`, can group one part slower than the
 * module counts it. It gets more parts, because one that holds a whole burst of
 * events takes as long alone.
 */
async function partsOf(
  source: EventSource,
  range: TimeRange,
  { ranksNull }: FirstEvent,
): Promise<TimeRange[] | undefined> {
  const days = (range.to - range.from) / DAY;
  if (!Number.isFinite(days) || days < PARTS_AT_ONCE) {
    if (range.from >= range.to) return [];
    const [fewest, most] = ranksNull ? [4, 16] : [1, 4];
    const events = await EventsIn(source, range)
      .slice(0, most * EVENTS_PER_PART)
      .count()
      .run();
    if (events === 0) return [];
    const parts = Math.floor(events / EVENTS_PER_PART);
    return parts < fewest ? undefined : PartsOf(range, parts);
  }
  const rounds = Math.min(MOST_ROUNDS, Math.floor(days / PARTS_AT_ONCE));
  const hours = Math.ceil((days * 24) / (rounds * PARTS_AT_ONCE));
  const length = hours * HOUR;
  return StartsIn(range, length).map((from) =>
    Overlap({ from, to: from + length }, range),
  );
}

/**
 * The rows that the database counts from the events of a range, a few parts of it
 * at a time. It gives nothing when they could differ from those that `rowOf` of
 * the rollup gives for each event, when the database refuses the query, or when
 * the module counts the range faster.
 */
export async function GroupedRows(
  source: EventSource,
  range: TimeRange,
  rollup: Rollup,
  first: FirstEvent,
): Promise<RollupRows | undefined> {
  const { definition } = source;
  if (!isGroupable(definition, rollup.schema)) return undefined;
  const parts = await partsOf(source, range, first);
  if (!parts) return undefined;
  const rows = rollup.gathered();
  const waiting = parts.values();
  let isAnswered = true;
  const countParts = async () => {
    for (const part of waiting) {
      const events = EventsIn(source, part);
      const grouped = await groupedQuery(events, definition, rollup)
        .run()
        .catch((error: unknown) => {
          Logging.Debug(
            `Counting the rollup ${rollup.name} without the database:`,
            error,
          );
          return undefined;
        });
      isAnswered &&=
        grouped?.every(({ mistypedEvents }) => mistypedEvents === 0) ?? false;
      if (!isAnswered || !grouped) return;
      for (const row of grouped) rows.add(rowOf(row, rollup.schema));
    }
  };
  await Promise.all(Array.from({ length: PARTS_AT_ONCE }, countParts));
  return isAnswered ? rows : undefined;
}
