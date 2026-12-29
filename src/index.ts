import { ImplementInterface } from "@antelopejs/interface-core";
import { Events } from "@antelopejs/interface-core/modules";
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
let schemas: EventSchemas | undefined;

const defineDeclared = () => schemas?.defineDeclared();

/** Provides the event store on the database module of the project. */
export function construct(options?: Options): void {
  const purgeHour = PurgeHourOf(options);
  const open = Bookkeeping();
  RestoreEventSchemas();
  const streams = new EventStreams(open);
  schemas = new EventSchemas(streams);
  const provider = CreateProvider(streams, schemas, new Rollups(open));
  ImplementInterface(eventStore, { internal: provider });
  eventStore.OfferNewestOfEach(provider.readNewestOfEach);
  purge = new NightlyPurge(open, purgeHour);
}

/**
 * Starts the nightly purge, once the tables of the declared streams are ready and
 * the wait for their indexes is over. The other modules start meanwhile and can
 * declare a stream, or define a schema without its event tables, so the tables
 * are defined again once all started.
 */
export async function start(): Promise<void> {
  Events.ModulesStarted.register(defineDeclared);
  await schemas?.defineIndexed();
  await purge?.start();
}

/** Stops the nightly purge. A purge under way runs to its end. */
export function stop(): void {
  Events.ModulesStarted.unregister(defineDeclared);
  purge?.stop();
}
