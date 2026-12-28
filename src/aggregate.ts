import { type Selection, ValueProxy } from "@antelopejs/interface-database";
import type {
  EventAggregateRequest,
  EventAggregateRow,
  EventGroupRequest,
  EventMeasureRequest,
  EventScalar,
  EventStreamSchema,
} from "@antelopejs/interface-event-store";

import {
  HoldsJson,
  IsNumberAt,
  IsScalarAt,
  type RowProxy,
  ValueAt,
} from "./conditions";
import type { EventRow } from "./event-table";
import { IsContainer } from "./stored-event";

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

export function EpochOf(value: ValueProxy<EpochOrScalar>): ValueProxy<number> {
  return value.cast<Date>().epoch().mul(MS_PER_SECOND).round();
}

function readingOf(
  value: ValueProxy<EpochOrScalar>,
  schema: EventStreamSchema,
  path: string,
): ValueProxy<EpochOrScalar> {
  return isDate(schema, path) ? EpochOf(value).cast<EpochOrScalar>() : value;
}

function readingAt(
  row: RowProxy,
  schema: EventStreamSchema,
  path: string,
): ValueProxy<EpochOrScalar> {
  return readingOf(ValueAt(row, path), schema, path);
}

function groupOf(
  row: RowProxy,
  schema: EventStreamSchema,
  group: EventGroupRequest,
): ValueProxy<EpochOrScalar> {
  if ("path" in group) return readingAt(row, schema, group.path);
  return EpochOf(ValueAt(row, schema.timeField))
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

function groupedColumn(
  schema: EventStreamSchema,
  groups: readonly EventGroupRequest[],
): string | undefined {
  const [group] = groups;
  if (groups.length !== 1 || !("path" in group)) return undefined;
  return HoldsJson(schema, group.path) ? undefined : group.path;
}

async function computeByColumn(
  selected: Selection<EventRow>,
  schema: EventStreamSchema,
  column: string,
  measures: readonly EventMeasureRequest[],
): Promise<ComputedGroup[]> {
  return selected
    .group(column, (events, value) => ({
      group: [readingOf(value.cast<EpochOrScalar>(), schema, column)],
      figures: measures.map((measure) => {
        if (measure.op === "count") return events.count();
        const { op, path } = measure;
        return HoldsJson(schema, path)
          ? events.map((row) => ValueAt(row, path))[op]()
          : readingOf(
              ValueProxy.constant(events[op](path)).cast<EpochOrScalar>(),
              schema,
              path,
            );
      }),
    }))
    .cast<ComputedGroup>()
    .run();
}

async function compute(
  selected: Selection<EventRow>,
  schema: EventStreamSchema,
  request: EventAggregateRequest,
): Promise<ComputedGroup[]> {
  const { groups, measures } = request;
  const column = groupedColumn(schema, groups);
  if (column !== undefined) {
    return computeByColumn(selected, schema, column, measures);
  }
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
 * MongoDB ranks a text or a boolean above every number, so a `max` over a path
 * that holds both may answer one. That `max` is then computed again over the
 * numbers alone. `min` needs no second query: a number comes first.
 */
async function computeNumbers(
  selected: Selection<EventRow>,
  schema: EventStreamSchema,
  request: EventAggregateRequest,
): Promise<ComputedGroup[]> {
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
  return computed;
}

/**
 * Puts the events whose path holds a list or an object in the group of `null`,
 * as a rollup does. The database gives each list a group of its own, so the
 * events without a single value are then computed again together.
 */
async function computeScalars(
  selected: Selection<EventRow>,
  schema: EventStreamSchema,
  request: EventAggregateRequest,
): Promise<ComputedGroup[]> {
  let computed = await computeNumbers(selected, schema, request);
  for (const [index, group] of request.groups.entries()) {
    if (
      !("path" in group) ||
      !computed.some(({ group: values }) => IsContainer(values[index]))
    ) {
      continue;
    }
    const withoutValue = await computeScalars(
      selected.filter((row) => IsScalarAt(row, group.path).not()),
      schema,
      { ...request, groups: request.groups.filter((other) => other !== group) },
    );
    computed = [
      ...computed.filter(
        ({ group: values }) =>
          !isEmpty(values[index]) && !IsContainer(values[index]),
      ),
      ...withoutValue.map(({ group: values, figures }) => ({
        group: [...values.slice(0, index), null, ...values.slice(index)],
        figures,
      })),
    ];
  }
  return computed;
}

/** Computes one row per group. Without groups, there is always one row. */
export async function AggregateEvents(
  selected: Selection<EventRow>,
  schema: EventStreamSchema,
  request: EventAggregateRequest,
): Promise<EventAggregateRow[]> {
  const { groups, measures } = request;
  const computed = await computeScalars(selected, schema, request);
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
