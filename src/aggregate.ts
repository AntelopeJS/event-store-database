import type { Selection, ValueProxy } from "@antelopejs/interface-database";
import type {
  EventAggregateRequest,
  EventAggregateRow,
  EventGroupRequest,
  EventMeasureRequest,
  EventScalar,
  EventStreamSchema,
} from "@antelopejs/interface-event-store";

import { type RowProxy, ValueAt } from "./conditions";
import type { EventRow } from "./event-table";

/** A value the database computes: a date crosses as its epoch in milliseconds. */
type Reading = EventScalar | null;

/** What an aggregate reads of an event: its group, then a value per measure. */
interface EventReadings {
  group: Reading[];
  [measure: string]: Reading | Reading[];
}

const MS_PER_SECOND = 1000;

function isDate({ fields }: EventStreamSchema, path: string): boolean {
  return Object.hasOwn(fields, path) && fields[path].type === "date";
}

function epochAt(row: RowProxy, path: string): ValueProxy<number> {
  return ValueAt(row, path).cast<Date>().epoch().mul(MS_PER_SECOND).round();
}

function readingAt(
  row: RowProxy,
  schema: EventStreamSchema,
  path: string,
): ValueProxy<Reading> {
  return isDate(schema, path)
    ? epochAt(row, path).cast<Reading>()
    : ValueAt(row, path);
}

function groupOf(
  row: RowProxy,
  schema: EventStreamSchema,
  group: EventGroupRequest,
): ValueProxy<Reading> {
  if ("path" in group) return readingAt(row, schema, group.path);
  return epochAt(row, schema.timeField)
    .sub(group.origin.getTime())
    .div(group.everyMs)
    .floor()
    .cast<Reading>();
}

function isEmpty(value: Reading | undefined): value is null | undefined {
  return value === null || value === undefined;
}

function valueOfGroup(
  schema: EventStreamSchema,
  group: EventGroupRequest,
  value: Reading | undefined,
): Reading {
  if (isEmpty(value)) return null;
  if ("everyMs" in group) {
    return new Date(group.origin.getTime() + Number(value) * group.everyMs);
  }
  return isDate(schema, group.path) ? new Date(Number(value)) : value;
}

function figureOf(
  schema: EventStreamSchema,
  measure: EventMeasureRequest,
  value: Reading | undefined,
): Reading {
  if (isEmpty(value)) {
    return measure.op === "count" || measure.op === "sum" ? 0 : null;
  }
  return measure.op !== "count" && isDate(schema, measure.path)
    ? new Date(Number(value))
    : value;
}

/** Computes one row per group in one query. Without groups, there is always one row. */
export async function AggregateEvents(
  selected: Selection<EventRow>,
  schema: EventStreamSchema,
  { groups, measures }: EventAggregateRequest,
): Promise<EventAggregateRow[]> {
  const readings = selected
    .map((row) => ({
      group: groups.map((group) => groupOf(row, schema, group)),
      ...Object.fromEntries(
        measures.flatMap((measure, index) =>
          measure.op === "count"
            ? []
            : [[String(index), readingAt(row, schema, measure.path)]],
        ),
      ),
    }))
    .cast<EventReadings>();
  const computed = await readings
    .group("group", (events, group) => ({
      group,
      figures: measures.map(({ op }, index) =>
        op === "count" ? events.count() : events[op](String(index)),
      ),
    }))
    .cast<{ group: Reading[]; figures: Reading[] }>()
    .run();
  if (groups.length === 0 && computed.length === 0) {
    computed.push({ group: [], figures: [] });
  }
  return computed.map(({ group: values, figures }) =>
    Object.fromEntries([
      ...groups.map(
        (group, index) =>
          [group.as, valueOfGroup(schema, group, values[index])] as const,
      ),
      ...measures.map(
        (measure, index) =>
          [measure.as, figureOf(schema, measure, figures[index])] as const,
      ),
    ]),
  );
}
