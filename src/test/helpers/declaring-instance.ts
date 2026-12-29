import type {
  EventRetentionPolicy,
  EventRollupDefinition,
  EventStoreProvider,
  EventStreamDefinition,
} from "@antelopejs/interface-event-store";

import { Bookkeeping } from "../../bookkeeping";
import { EventSchemas } from "../../event-schemas";
import { CreateProvider } from "../../provider";
import { Rollups } from "../../rollups";
import { EventStreams } from "../../streams";

export type DeclaredRollups = Record<string, EventRollupDefinition<[string]>>;

type Change = () => Promise<void>;

const MS_PER_DAY = 86_400_000;

/** A daily rollup of a stream of calls. */
export const callsPerDay = (
  retention: EventRetentionPolicy<[string]> = "forever",
): EventRollupDefinition<[string]> => ({
  everyMs: MS_PER_DAY,
  groups: { route: "route" },
  figures: { calls: { op: "count" } },
  retention,
});

/** A workspace stream of calls. */
export const callsStream = (
  name: string,
  rollups: DeclaredRollups,
  retention: EventRetentionPolicy<[string]> = "forever",
): EventStreamDefinition => ({
  name,
  scope: "workspace",
  timeField: "at",
  fields: {
    at: { type: "date", filterable: true },
    route: { type: "string", filterable: false },
    userName: { type: "string", filterable: true },
  },
  rollups,
  retention,
});

/** An instance of the project. `around` runs each change of its events. */
export function instanceDeclaring(
  stream: string,
  rollups: DeclaredRollups,
  around: (changeEvents: Change) => Promise<void> = (change) => change(),
): EventStoreProvider {
  class ObservedRollups extends Rollups {
    override purge(
      ...[source, selection, change]: Parameters<Rollups["purge"]>
    ) {
      return super.purge(source, selection, () => around(change));
    }

    override rewrite(
      ...[source, selection, set, change]: Parameters<Rollups["rewrite"]>
    ) {
      return super.rewrite(source, selection, set, () => around(change));
    }
  }
  const open = Bookkeeping();
  const streams = new EventStreams(open);
  const provider = CreateProvider(
    streams,
    new EventSchemas(streams),
    new ObservedRollups(open),
  );
  provider.streams.register(stream, callsStream(stream, rollups));
  return provider;
}
