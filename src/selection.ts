import type { Selection, Stream, Table } from "@antelopejs/interface-database";
import type {
  EventCondition,
  EventPageRequest,
  EventSelection,
  EventStreamSchema,
} from "@antelopejs/interface-event-store";

import { EARLIEST, Meets } from "./conditions";
import type { EventRow } from "./event-table";

type EventRange = Pick<EventSelection, "from" | "to" | "filter">;

/** The last date that PostgreSQL writes as JavaScript reads it. */
export const LATEST = new Date("9999-12-31T23:59:59.999Z");
const NEXT_MILLISECOND = 1;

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
  const columns = fields && [
    ...new Set([
      "_id",
      schema.timeField,
      ...fields.map((path) => path.split(".")[0]),
    ]),
  ];
  const found: EventRow[] = [];
  let toSkip = page.offset;
  for (const part of partsOf(
    schema,
    rangeAfter(schema, selection, page),
    sort,
  )) {
    const selected = SelectEvents(table, schema, part);
    const rows = order
      .reduce<Stream<EventRow>>(
        (sorted, field) => sorted.orderBy(field, sort.direction),
        selected,
      )
      .slice(toSkip, limit - found.length);
    const read = await (
      columns ? rows.pluck(...columns).cast<EventRow>() : rows
    ).run();
    for (const row of read) found.push(row);
    if (found.length === limit) break;
    if (read.length > 0) toSkip = 0;
    else if (toSkip > 0) toSkip -= await selected.count().run();
  }
  return found;
}
