import type { Selection, Table } from "@antelopejs/interface-database";
import type {
  EventCondition,
  EventPartition,
  EventStreamDefinition,
  EventStreamSchema,
} from "@antelopejs/interface-event-store";

import type { EventRow } from "./event-table";
import { ReaderAt } from "./event-values";
import { SelectEvents } from "./selection";
import { BoundsOf, type TimeRange } from "./time-range";

/** The events of a partition, and what their stream is. */
export interface EventSource {
  partition: EventPartition;
  table: Table<EventRow>;
  definition: EventStreamDefinition;
  /** What is stored of the declarations, the rollups no longer declared included. */
  stored: EventStreamSchema;
  /** The conditions that `EventsIn` takes the events on. Every event when left out. */
  filter?: readonly EventCondition[];
}

export function TimeOf(
  { definition }: Pick<EventSource, "definition">,
  event: EventRow,
): number {
  return Number(ReaderAt(definition.timeField)(event));
}

export function EventsIn(
  { table, definition, filter = [] }: EventSource,
  range: TimeRange,
): Selection<EventRow> {
  return SelectEvents(table, definition, { ...BoundsOf(range), filter });
}

/**
 * Some events of a range, by their ids. Given ids alone, MongoDB may read every
 * event of the partition.
 */
export function EventsOf(
  { table, definition }: EventSource,
  ids: string[],
  { from, to }: TimeRange,
): Selection<EventRow> {
  return table.getAll(ids).filter((event) => {
    const time = event.key(definition.timeField).cast<Date>();
    return time.ge(new Date(from)).and(time.lt(new Date(to)));
  });
}

export interface FirstEvent {
  time: number;
  /** Whether the database orders `null` among values, as MongoDB does and SQL does not. */
  ranksNull: boolean;
}

export async function FirstEventIn(
  source: EventSource,
  range: TimeRange,
): Promise<FirstEvent | undefined> {
  const { timeField } = source.definition;
  const [first] = await EventsIn(source, range)
    .orderBy(timeField, "asc")
    .slice(0, 1)
    .map((event) => {
      const time = event.key(timeField);
      return {
        time: time.cast<Date>(),
        ranksNull: time.cast<string | null>().gt(null).default(false),
      };
    })
    .run();
  return first && { ...first, time: first.time.getTime() };
}

/** Reads some fields of each event of a range, without holding all the events. */
export async function EachEventIn(
  source: EventSource,
  range: TimeRange,
  columns: readonly string[],
  visit: (event: EventRow) => void,
): Promise<void> {
  if (range.from >= range.to) return;
  const events = EventsIn(source, range)
    .pluck(...new Set([source.definition.timeField, ...columns]))
    .cast<EventRow>();
  for await (const event of events.cursor()) visit(event);
}
