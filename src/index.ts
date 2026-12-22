import { ImplementInterface } from "@antelopejs/interface-core";
import * as eventStore from "@antelopejs/interface-event-store";

import { Bookkeeping } from "./bookkeeping";
import { type Options, PurgeHourOf } from "./config";
import { DefineEventSchemasAgain, EventSchemas } from "./event-schemas";
import { NightlyPurge } from "./nightly-purge";
import { CreateProvider } from "./provider";
import { EventStreams } from "./streams";

export type { Options } from "./config";

let purge: NightlyPurge | undefined;

/** Provides the event store on the database module of the project. */
export function construct(options?: Options): void {
  const purgeHour = PurgeHourOf(options);
  const open = Bookkeeping();
  DefineEventSchemasAgain();
  const streams = new EventStreams(open);
  ImplementInterface(eventStore, {
    internal: CreateProvider(streams, new EventSchemas(streams)),
  });
  purge = new NightlyPurge(open, purgeHour);
}

/** Starts the nightly purge. */
export function start(): void {
  purge?.start();
}

/** Stops the nightly purge. A purge under way runs to its end. */
export function stop(): void {
  purge?.stop();
}
