import type {
  EventStoreProvider,
  EventValue,
  ReadNewestOfEach,
  StoredEvent,
} from "@antelopejs/interface-event-store";

import { AggregateEvents } from "./aggregate";
import type { EventSchemas } from "./event-schemas";
import { InsertMissing, RefuseTaken } from "./insert-missing";
import type { Rollups } from "./rollups";
import { ReadNewest, ReadPage, SelectEvents } from "./selection";
import { IsContainer, StoredEventOf } from "./stored-event";
import type { EventStreams } from "./streams";

const VALUES_PER_INSERT = 20_000;

function countValues(values: readonly (EventValue | undefined)[]): number {
  return values.reduce<number>(
    (total, value) =>
      total + 1 + (IsContainer(value) ? countValues(Object.values(value)) : 0),
    0,
  );
}

/**
 * The events, each `_id` once, in batches one statement can take: SQL databases
 * bound the values of a statement, and the ones inside a `json` field count.
 */
function* batchesOf(events: readonly StoredEvent[]): Generator<StoredEvent[]> {
  let batch: StoredEvent[] = [];
  let values = 0;
  for (const event of new Map(
    events.map((each) => [each._id, each]),
  ).values()) {
    const added = countValues(Object.values(event));
    if (batch.length > 0 && values + added > VALUES_PER_INSERT) {
      yield batch;
      batch = [];
      values = 0;
    }
    batch.push(event);
    values += added;
  }
  yield batch;
}

interface Provider extends EventStoreProvider {
  readNewestOfEach: ReadNewestOfEach;
}

export function CreateProvider(
  streams: EventStreams,
  schemas: EventSchemas,
  rollups: Rollups,
): Provider {
  return {
    streams: {
      register: (name, definition) => streams.register(name, definition),
      unregister: (name) => streams.unregister(name),
    },
    append: async (partition, events) => {
      const taken = await schemas.withNewTable(partition, (source) =>
        rollups.whileAppending(source, events, async () => {
          const refused: string[] = [];
          for (const batch of batchesOf(events)) {
            const ids = await InsertMissing(source.table, batch, (rows) =>
              source.table.insert(rows).run(),
            );
            refused.push(...ids);
          }
          return refused;
        }),
      );
      RefuseTaken(taken);
    },
    read: (selection, page) =>
      schemas.withTable(selection, async ({ table, definition }) => {
        const rows = await ReadPage(table, definition, selection, page);
        return rows.map((row) => StoredEventOf(row, definition, page.fields));
      }),
    readNewestOfEach: (selection, request) =>
      schemas.withTable(selection, async ({ table, definition }) => {
        const rows = await ReadNewest(table, definition, selection, request);
        return rows.map((row) =>
          StoredEventOf(row, definition, request.fields),
        );
      }),
    count: (selection, limit) =>
      schemas.withTable(selection, ({ table, definition }) => {
        const selected = SelectEvents(table, definition, selection);
        const counted =
          limit === undefined ? selected : selected.slice(0, limit);
        return counted.count().run();
      }),
    aggregate: (selection, request) =>
      schemas.withTable(selection, ({ table, definition }) =>
        AggregateEvents(
          SelectEvents(table, definition, selection),
          definition,
          request,
        ),
      ),
    purge: (selection) =>
      schemas.withTable(selection, (declared) =>
        rollups.withEveryRollup(declared, (source) =>
          rollups.purge(source, selection, async () => {
            const { table, definition } = source;
            await SelectEvents(table, definition, selection).delete().run();
          }),
        ),
      ),
    rewrite: (selection, set) =>
      schemas.withTable(selection, (declared) =>
        rollups.withEveryRollup(declared, (source) =>
          rollups.rewrite(source, selection, set, async () => {
            const { table, definition } = source;
            await SelectEvents(table, definition, selection).update(set).run();
          }),
        ),
      ),
    listStreams: async () => streams.definitions(),
    listTenants: async (stream) => {
      const tenants = new Set(
        await schemas.withStream(stream, ({ stored }) =>
          rollups.tenants(stored),
        ),
      );
      for (const tenantId of await schemas.listInstances(stream)) {
        if (tenants.has(tenantId)) continue;
        const events = await schemas.withTable(
          { stream, tenantId },
          ({ table }) => table.slice(0, 1).count().run(),
        );
        if (events > 0) tenants.add(tenantId);
      }
      return [...tenants];
    },
    expireEvents: (partition, to) =>
      schemas.withTable(partition, (source) => rollups.expire(source, to)),
    readRollup: (selection, request) =>
      schemas.withTable(selection, (source) =>
        rollups.read(source, selection, request),
      ),
    readKeptRows: (selection, limit) =>
      schemas.withTable(selection, (source) =>
        rollups.readKept(source, selection, limit),
      ),
    writeKeptRows: (partition, rollup, rows) =>
      schemas.withTable(partition, (source) =>
        rollups.writeKept(source, rollup, rows),
      ),
    purgeKeptRows: (selection) =>
      schemas.withTable(selection, (source) =>
        rollups.purgeKept(source, selection),
      ),
  };
}
