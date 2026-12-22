import {
  Schema,
  type SchemaInstance,
  type Selection,
} from "@antelopejs/interface-database";
import type {
  EventPartition,
  EventStreamSchema,
} from "@antelopejs/interface-event-store";

import type { NamedRow } from "./rollup-rows";
import { BoundsOf, type TimeRange } from "./time-range";
import type { Turn } from "./turns";

/** What the events of a stream were last stored under. */
interface StoredStream {
  _id: string;
  schema: EventStreamSchema;
}

/** Something stored about a rollup in one partition. */
interface NoteOfRollup {
  _id: string;
  stream: string;
  /** Empty for a project-wide stream. */
  tenant: string;
  rollup: string;
  start: Date;
}

/** A row of a rollup that stands alone, because its events are gone or never were stored. */
export interface KeptRow extends NoteOfRollup, NamedRow {}

/**
 * The rows of a rollup for a day that ended, or what the events of an hour of
 * the current day add to them. Losing one costs a count of its events.
 */
export interface CountedSpan extends NoteOfRollup {
  /** The length of an hour or of a day. */
  lengthMs: number;
  /** The declaration of the rollup the rows were counted for. */
  signature: string;
  /** The changes the rows were counted after. They hold only while there is no other. */
  basis: string;
  /** The rows, as JSON. */
  rows: string;
}

/** That events which may be counted already have changed: those of one day, or of a whole partition. */
export interface EventChange {
  _id: string;
  stream: string;
  /** Empty for a project-wide stream. */
  tenant: string;
  /** The start of the day. Left out for a whole partition. */
  day?: Date;
  /** Changes each time, before the events do. */
  revision: string;
  /** Until when the change may still be going on. */
  underWayUntil: Date;
}

interface BookkeepingTables {
  streams: StoredStream;
  purges: Turn;
  kept_rows: KeptRow;
  counted_spans: CountedSpan;
  event_changes: EventChange;
}

/** The tables where the module keeps its own notes. */
export type Notes = SchemaInstance<BookkeepingTables>;

const BOOKKEEPING_SCHEMA = "event-store-database";

export function Bookkeeping(): () => Promise<Notes> {
  const schema = new Schema<BookkeepingTables>(BOOKKEEPING_SCHEMA, {
    streams: { fields: { schema: "any" }, indexes: {} },
    purges: {
      fields: { revision: "string", heldUntil: "date", doneNight: "string" },
      indexes: {},
    },
    kept_rows: {
      fields: {
        stream: "string",
        tenant: "string",
        rollup: "string",
        start: "date",
        groups: "any",
        figures: "any",
      },
      indexes: {
        rollup_start: { fields: ["stream", "tenant", "rollup", "start"] },
      },
    },
    counted_spans: {
      fields: {
        stream: "string",
        tenant: "string",
        rollup: "string",
        start: "date",
        lengthMs: "number",
        signature: "string",
        basis: "string",
        rows: "string",
      },
      indexes: {
        rollup_start: { fields: ["stream", "tenant", "rollup", "start"] },
      },
    },
    event_changes: {
      fields: {
        stream: "string",
        tenant: "string",
        day: "date",
        revision: "string",
        underWayUntil: "date",
      },
      indexes: {},
    },
  });
  let created: Promise<string> | undefined;
  return async () => {
    created ??= schema
      .createInstance()
      .run()
      .catch((error: unknown) => {
        created = undefined;
        throw error;
      });
    await created;
    return schema.instance();
  };
}

/**
 * The notes on the rollups of a partition whose hour or day starts in a range.
 *
 * @param notes A table, or some notes by their ids. Given ids alone, MongoDB may
 * read the notes of every partition
 */
export function NotesIn<Note extends NoteOfRollup>(
  notes: Selection<Note>,
  { stream, tenantId = "" }: EventPartition,
  range: TimeRange,
  rollup?: string,
): Selection<Note> {
  const { from, to } = BoundsOf(range);
  return notes.filter((row) => {
    const note = row.cast<NoteOfRollup>();
    const ofPartition = note
      .key("stream")
      .eq(stream)
      .and(note.key("tenant").eq(tenantId));
    const ofRollup =
      rollup === undefined
        ? ofPartition
        : ofPartition.and(note.key("rollup").eq(rollup));
    const started = ofRollup.and(note.key("start").ge(from));
    return to ? started.and(note.key("start").lt(to)) : started;
  });
}
