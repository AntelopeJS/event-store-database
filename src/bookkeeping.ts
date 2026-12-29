import {
  Schema,
  type SchemaInstance,
  type Selection,
} from "@antelopejs/interface-database";
import type {
  EventPartition,
  EventStreamSchema,
} from "@antelopejs/interface-event-store";

import type { ReadRetention } from "./declared-retentions";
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

/** What gives the rows of a rollup. Each changes without the other. */
export type RowOrigin = "events" | "kept_rows";

/** What tells whether stored rows of a span still hold. */
interface RowsOfSpan extends NoteOfRollup {
  origin: RowOrigin;
  /** The declaration of the rollup the rows were read for. */
  signature: string;
  /** The changes the rows were read after. They hold only while there is no other. */
  basis: string;
}

/**
 * Rows of a rollup, stored to be read again at once: what the events of a day or
 * of an hour give, or a copy of the kept rows of a day. Losing a span costs a
 * count of its events, or a read of its kept rows.
 */
export interface CountedSpan extends RowsOfSpan {
  /** The length of an hour or of a day. */
  lengthMs: number;
  /**
   * Another random value each time the rows are stored. It takes the signature, the
   * basis and this value to name the rows: a basis comes back with other rows once
   * the night forgets a change, and release 0.1.2, which does not know the column,
   * leaves this value as it is when it replaces the rows on PostgreSQL. Rows of an
   * earlier release can have no value, and only their JSON tells them apart.
   */
  part?: string;
  /** The rows, as JSON. */
  rows: string;
}

/**
 * Some rows of a span apart, for the reads about one value of the first group. It
 * is stored beside the span and holds on its own. What deletes the spans of a
 * partition deletes it too, on an instance that knows no parts as well. Such an
 * instance never reads one, because it has no `lengthMs`.
 */
export interface SpanPart extends RowsOfSpan {
  /** The length of the span. */
  partOfMs: number;
  /** Which part it is, and of how many. A span has a random value here instead. */
  part: string;
  /**
   * The rows of each value, as JSON, by the JSON of the value. A list of one:
   * PostgreSQL stores a list as it is, but takes an object apart and refuses one
   * of more than 50 keys.
   */
  rowsByGroup: Record<string, string>[];
}

/**
 * The last change of what spans may hold already: the events or the kept rows of
 * one day, or all of a partition. The name in the ids of kept rows has a row too.
 */
export interface EventChange {
  _id: string;
  stream: string;
  /** Empty for a project-wide stream. */
  tenant: string;
  /** The start of the day. Left out for a whole partition, with `origin`. */
  day?: Date;
  /** What changes on that day. */
  origin?: RowOrigin;
  /** Changes each time, before the events or the kept rows do. */
  revision: string;
  /** Until when the change may still be going on. */
  underWayUntil: Date;
}

/** An instance of the project, and the retentions it declares. */
export interface RunningInstance {
  _id: string;
  /** Moved forward while the instance runs. */
  runningUntil: Date;
  /** The night it read its retentions for, as `YYYY-MM-DD`. Empty before the first one. */
  night: string;
  retentions: ReadRetention[];
}

interface BookkeepingTables {
  streams: StoredStream;
  purges: Turn;
  instances: RunningInstance;
  kept_rows: KeptRow;
  counted_spans: StoredRows;
  event_changes: EventChange;
}

/** A row of `counted_spans`: a span or a part of one. */
export type StoredRows = CountedSpan & Partial<SpanPart>;

/** The tables where the module keeps its own notes. */
export type Notes = SchemaInstance<BookkeepingTables>;

const BOOKKEEPING_SCHEMA = "event-store-database";

function defineNotes(): Schema<BookkeepingTables> {
  return new Schema<BookkeepingTables>(BOOKKEEPING_SCHEMA, {
    streams: { fields: { schema: "any" }, indexes: {} },
    purges: {
      fields: { revision: "string", heldUntil: "date", doneNight: "string" },
      indexes: {},
    },
    instances: {
      fields: { runningUntil: "date", night: "string", retentions: "any" },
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
        origin: "string",
        lengthMs: "number",
        signature: "string",
        basis: "string",
        rows: "string",
        partOfMs: "number",
        part: "string",
        rowsByGroup: "any",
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
        origin: "string",
        revision: "string",
        underWayUntil: "date",
      },
      indexes: {},
    },
  });
}

async function notesIn(schema: Schema<BookkeepingTables>): Promise<Notes> {
  await schema.createInstance().run();
  return schema.instance();
}

/**
 * Defines the tables of the notes, and answers what opens them. After a failure,
 * the next call defines them again: a database module can refuse for good a
 * schema that it once failed to define.
 */
export function Bookkeeping(): () => Promise<Notes> {
  let schema: Schema<BookkeepingTables> | undefined = defineNotes();
  let notes: Promise<Notes> | undefined;
  return async () => {
    schema ??= defineNotes();
    notes ??= notesIn(schema).catch((error: unknown) => {
      schema = undefined;
      notes = undefined;
      throw error;
    });
    return notes;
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
