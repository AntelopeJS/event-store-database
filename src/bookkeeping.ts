import { Schema } from "@antelopejs/interface-database";
import type { EventStreamSchema } from "@antelopejs/interface-event-store";

/** What the events of a stream were last stored under. */
export interface StoredStream {
  _id: string;
  schema: EventStreamSchema;
}

/** The nightly purge, as the instances of the project share it. */
export interface PurgeTurn {
  _id: string;
  /** Changes with every write, so two instances cannot take the same turn. */
  revision: string;
  /** Until when the instance that took the turn has it to itself. */
  heldUntil: Date;
  /** The last night whose purge succeeded, as `YYYY-MM-DD`. */
  doneNight?: string;
}

const BOOKKEEPING_SCHEMA = "event-store-database";

/** Declares what the module writes down for itself, apart from the events. */
export function Bookkeeping() {
  const schema = new Schema<{ streams: StoredStream; purges: PurgeTurn }>(
    BOOKKEEPING_SCHEMA,
    {
      streams: { fields: { schema: "any" }, indexes: {} },
      purges: {
        fields: { revision: "string", heldUntil: "date", doneNight: "string" },
        indexes: {},
      },
    },
  );
  return async () => {
    await schema.createInstance().run();
    return schema.instance();
  };
}
