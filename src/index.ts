import { ImplementInterface } from "@antelopejs/interface-core";
import * as eventStore from "@antelopejs/interface-event-store";

import { Bookkeeping } from "./bookkeeping";
import { type Options, PurgeHourOf } from "./config";
import { RestoreEventSchemas, EventSchemas } from "./event-schemas";
import { NightlyPurge } from "./nightly-purge";
import { CreateProvider } from "./provider";
import { Rollups } from "./rollups";
import { EventStreams } from "./streams";

export type { Options } from "./config";

let purge: NightlyPurge | undefined;

/** Provides the event store on the database module of the project. */
export function construct(options?: Options): void {
  const purgeHour = PurgeHourOf(options);
  const open = Bookkeeping();
  RestoreEventSchemas();
  const streams = new EventStreams(open);
  const provider = CreateProvider(
    streams,
    new EventSchemas(streams),
    new Rollups(open),
  );
  ImplementInterface(eventStore, { internal: provider });
  eventStore.OfferNewestOfEach(provider.readNewestOfEach);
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
