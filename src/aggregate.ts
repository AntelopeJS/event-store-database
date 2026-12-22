import type { Selection, ValueProxy } from "@antelopejs/interface-database";
import type {
  EventAggregateRequest,
  EventAggregateRow,
  EventGroupRequest,
  EventMeasureRequest,
  EventScalar,
  EventStreamSchema,
} from "@antelopejs/interface-event-store";

import { HoldsJson, IsNumberAt, type RowProxy, ValueAt } from "./conditions";
import type { EventRow } from "./event-table";

type EpochOrScalar = EventScalar | null;

interface EventReadings {
  group: EpochOrScalar[];
  [measure: string]: EpochOrScalar | EpochOrScalar[];
}

interface ComputedGroup {
  group: EpochOrScalar[];
  figures: EpochOrScalar[];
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
): ValueProxy<EpochOrScalar> {
  return isDate(schema, path)
    ? epochAt(row, path).cast<EpochOrScalar>()
    : ValueAt(row, path);
}

function groupOf(
  row: RowProxy,
  schema: EventStreamSchema,
  group: EventGroupRequest,
): ValueProxy<EpochOrScalar> {
  if ("path" in group) return readingAt(row, schema, group.path);
  return epochAt(row, schema.timeField)
    .sub(group.origin.getTime())
    .div(group.everyMs)
    .floor()
    .cast<EpochOrScalar>();
}

function isEmpty(value: EpochOrScalar | undefined): value is null | undefined {
  return value === null || value === undefined;
}

function isFigure(value: EpochOrScalar | undefined): value is number {
  return typeof value === "number";
}

function valueOfGroup(
  schema: EventStreamSchema,
  group: EventGroupRequest,
  value: EpochOrScalar | undefined,
): EpochOrScalar {
  if (isEmpty(value)) return null;
  if ("everyMs" in group) {
    return new Date(group.origin.getTime() + Number(value) * group.everyMs);
  }
  return isDate(schema, group.path) ? new Date(Number(value)) : value;
}

function figureOf(
  schema: EventStreamSchema,
  measure: EventMeasureRequest,
  value: EpochOrScalar | undefined,
): EpochOrScalar {
  if (!isFigure(value)) {
    return measure.op === "count" || measure.op === "sum" ? 0 : null;
  }
  return measure.op !== "count" && isDate(schema, measure.path)
    ? new Date(value)
    : value;
}

function countedField(
  schema: EventStreamSchema,
  { groups, measures }: EventAggregateRequest,
): string | undefined {
  const [group] = groups;
  if (groups.length !== 1 || !("path" in group)) return undefined;
  const { path } = group;
  const isPlain =
    Object.hasOwn(schema.fields, path) &&
    !isDate(schema, path) &&
    !HoldsJson(schema, path);
  return isPlain && measures.every(({ op }) => op === "count")
    ? path
    : undefined;
}

async function countBy(
  selected: Selection<EventRow>,
  field: string,
  { measures }: EventAggregateRequest,
): Promise<ComputedGroup[]> {
  const counted = await selected
    .group(field, (events, value) => ({ value, count: events.count() }))
    .cast<{ value: EpochOrScalar; count: number }>()
    .run();
  return counted.map(({ value, count }) => ({
    group: [value],
    figures: measures.map(() => count),
  }));
}

async function compute(
  selected: Selection<EventRow>,
  schema: EventStreamSchema,
  request: EventAggregateRequest,
): Promise<ComputedGroup[]> {
  const field = countedField(schema, request);
  if (field !== undefined) return countBy(selected, field, request);
  const { groups, measures } = request;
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
  return readings
    .group("group", (events, group) => ({
      group,
      figures: measures.map(({ op }, index) =>
        op === "count" ? events.count() : events[op](String(index)),
      ),
    }))
    .cast<ComputedGroup>()
    .run();
}

/**
 * Computes one row per group. Without groups, there is always one row.
 *
 * MongoDB ranks a text or a boolean above every number, so a `max` over a path
 * that holds both may answer one. That `max` is then computed again over the
 * numbers alone. `min` needs no second query: a number comes first.
 */
export async function AggregateEvents(
  selected: Selection<EventRow>,
  schema: EventStreamSchema,
  request: EventAggregateRequest,
): Promise<EventAggregateRow[]> {
  const { groups, measures } = request;
  const computed = await compute(selected, schema, request);
  for (const [index, measure] of measures.entries()) {
    if (
      measure.op !== "max" ||
      computed.every(
        ({ figures }) => isFigure(figures[index]) || isEmpty(figures[index]),
      )
    ) {
      continue;
    }
    const ofNumbers = await compute(
      selected.filter((row) => IsNumberAt(row, measure.path)),
      schema,
      { groups, measures: [measure] },
    );
    const largest = new Map(
      ofNumbers.map(({ group, figures }) => [
        JSON.stringify(group),
        figures[0],
      ]),
    );
    for (const { group, figures } of computed) {
      figures[index] = largest.get(JSON.stringify(group)) ?? null;
    }
  }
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
