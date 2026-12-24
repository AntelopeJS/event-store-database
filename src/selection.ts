import type { Selection, Stream, Table } from "@antelopejs/interface-database";
import type {
  EventCondition,
  EventNewestRequest,
  EventPageRequest,
  EventSelection,
  EventStreamSchema,
} from "@antelopejs/interface-event-store";

import { EARLIEST, Meets } from "./conditions";
import type { EventRow } from "./event-table";

interface Slice {
  direction: EventPageRequest["sort"]["direction"];
  offset: number;
  limit: number;
  /** Every column when absent. */
  columns?: string[];
}

type EventRange = Pick<EventSelection, "from" | "to" | "filter">;

/** The last date that PostgreSQL writes as JavaScript reads it. */
export const LATEST = new Date("9999-12-31T23:59:59.999Z");
const NEXT_MILLISECOND = 1;
const VALUES_PER_QUERY = 500;

export function SelectEvents(
  table: Table<EventRow>,
  schema: EventStreamSchema,
  { from, to, filter }: EventRange,
): Selection<EventRow> {
  const ranged =
    from || to
      ? table.between(schema.timeField, from ?? EARLIEST, to ?? LATEST)
      : table;
  return filter.reduce<Selection<EventRow>>(
    (rows, condition) => rows.filter((row) => Meets(row, schema, condition)),
    ranged,
  );
}

function rangeAfter(
  { timeField }: EventStreamSchema,
  { from, to, filter }: EventRange,
  { sort: { direction }, after }: EventPageRequest,
): EventRange {
  if (!after) return { from, to, filter };
  const past = direction === "asc" ? "gt" : "lt";
  const further: EventCondition = {
    any: [
      { field: timeField, op: past, value: after.time },
      { field: "_id", op: past, value: after.id },
    ],
  };
  const next = new Date(after.time.getTime() + NEXT_MILLISECOND);
  return {
    from:
      direction === "asc" && (!from || from < after.time) ? after.time : from,
    to: direction === "desc" && (!to || to > next) ? next : to,
    filter: [...filter, further],
  };
}

/**
 * The selection in the parts that follow each other in the order asked for.
 * Databases disagree on where an empty field sorts, so it gets a part of its own.
 */
function partsOf(
  { timeField }: EventStreamSchema,
  range: EventRange,
  { field, direction }: EventPageRequest["sort"],
): EventRange[] {
  if (field === timeField || field === "_id") return [range];
  const empty: EventCondition = { field, op: "eq", value: null };
  const filled: EventCondition = { field, op: "ne", value: null };
  const parts = direction === "asc" ? [empty, filled] : [filled, empty];
  return parts.map((part) => ({ ...range, filter: [...range.filter, part] }));
}

function columnsOf(
  { timeField }: EventStreamSchema,
  fields: readonly string[] | undefined,
): string[] | undefined {
  return (
    fields && [
      ...new Set([
        "_id",
        timeField,
        ...fields.map((path) => path.split(".")[0]),
      ]),
    ]
  );
}

function sliceOf(
  selected: Selection<EventRow>,
  order: readonly string[],
  { direction, offset, limit, columns }: Slice,
): Stream<EventRow> {
  const rows = order
    .reduce<Stream<EventRow>>(
      (sorted, field) => sorted.orderBy(field, direction),
      selected,
    )
    .slice(offset, limit);
  return columns ? rows.pluck(...columns).cast<EventRow>() : rows;
}

export async function ReadPage(
  table: Table<EventRow>,
  schema: EventStreamSchema,
  selection: EventRange,
  page: EventPageRequest,
): Promise<EventRow[]> {
  const { sort, limit, fields } = page;
  const order =
    sort.field === "_id"
      ? ["_id"]
      : [...new Set(["_id", schema.timeField, sort.field])];
  const columns = columnsOf(schema, fields);
  const found: EventRow[] = [];
  let toSkip = page.offset;
  for (const part of partsOf(
    schema,
    rangeAfter(schema, selection, page),
    sort,
  )) {
    const selected = SelectEvents(table, schema, part);
    const read = await sliceOf(selected, order, {
      direction: sort.direction,
      offset: toSkip,
      limit: limit - found.length,
      columns,
    }).run();
    for (const row of read) found.push(row);
    if (found.length === limit) break;
    if (read.length > 0) toSkip = 0;
    else if (toSkip > 0) toSkip -= await selected.count().run();
  }
  return found;
}

/**
 * Joins the queries by halves. PostgreSQL takes more than 5 seconds to plan a
 * chain of 300, and MongoDB refuses one of 1,000.
 */
function unionOf(queries: readonly Stream<EventRow>[]): Stream<EventRow> {
  if (queries.length === 1) return queries[0];
  const half = Math.ceil(queries.length / 2);
  return unionOf(queries.slice(0, half)).union(unionOf(queries.slice(half)));
}

/**
 * Reads the newest events of each value. One query takes the slice of each value
 * from the index of the field, up to the number of values it can hold.
 */
export async function ReadNewest(
  table: Table<EventRow>,
  schema: EventStreamSchema,
  { from, to, filter }: EventRange,
  { field, values, limit, fields }: EventNewestRequest,
): Promise<EventRow[]> {
  const columns = columnsOf(schema, fields);
  const slices = values.map((value) => {
    const holdsValue: EventCondition = { field, op: "eq", value };
    const range = { from, to, filter: [...filter, holdsValue] };
    return sliceOf(
      SelectEvents(table, schema, range),
      ["_id", schema.timeField],
      { direction: "desc", offset: 0, limit, columns },
    );
  });
  const found: EventRow[][] = [];
  for (let start = 0; start < slices.length; start += VALUES_PER_QUERY) {
    const some = slices.slice(start, start + VALUES_PER_QUERY);
    found.push(await unionOf(some).run());
  }
  return found.flat();
}
