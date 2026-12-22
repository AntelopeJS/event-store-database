import {
  IsDuplicateKeyError,
  type Table,
} from "@antelopejs/interface-database";
import type {
  EventStoreProvider,
  EventValue,
  StoredEvent,
} from "@antelopejs/interface-event-store";

import { AggregateEvents } from "./aggregate";
import type { EventSchemas } from "./event-schemas";
import type { EventRow } from "./event-table";
import { ReadPage, SelectEvents } from "./selection";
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

/**
 * Inserts the events whose `_id` the table does not hold. A stored event is left
 * as it is, so sending a batch again never undoes a rewrite.
 */
async function insertMissing(
  table: Table<EventRow>,
  events: readonly StoredEvent[],
): Promise<void> {
  try {
    await table.insert([...events]).run();
  } catch (error) {
    if (!IsDuplicateKeyError(error) || error.index !== "_id") throw error;
    const stored = await table
      .getAll(events.map(({ _id }) => _id))
      .pluck("_id")
      .run();
    const known = new Set(stored.map(({ _id }) => _id));
    const missing = events.filter(({ _id }) => !known.has(_id));
    if (missing.length > 0) await insertMissing(table, missing);
  }
}

/** The event store on `interface-database`. */
export function CreateProvider(
  streams: EventStreams,
  schemas: EventSchemas,
): EventStoreProvider {
  return {
    streams: {
      register: (name, definition) => streams.register(name, definition),
      unregister: (name) => streams.unregister(name),
    },
    append: (partition, events) =>
      schemas.withNewTable(partition, async (table) => {
        for (const batch of batchesOf(events)) {
          await insertMissing(table, batch);
        }
      }),
    read: (selection, page) =>
      schemas.withTable(selection, async (table, definition) => {
        const rows = await ReadPage(table, definition, selection, page);
        return rows.map((row) => StoredEventOf(row, definition, page.fields));
      }),
    count: (selection, limit) =>
      schemas.withTable(selection, (table, definition) => {
        const selected = SelectEvents(table, definition, selection);
        const counted =
          limit === undefined ? selected : selected.slice(0, limit);
        return counted.count().run();
      }),
    aggregate: (selection, request) =>
      schemas.withTable(selection, (table, definition) =>
        AggregateEvents(
          SelectEvents(table, definition, selection),
          definition,
          request,
        ),
      ),
    purge: (selection) =>
      schemas.withTable(selection, async (table, definition) => {
        await SelectEvents(table, definition, selection).delete().run();
      }),
    rewrite: (selection, set) =>
      schemas.withTable(selection, async (table, definition) => {
        await SelectEvents(table, definition, selection).update(set).run();
      }),
    listStreams: async () => streams.definitions(),
    listTenants: async (stream) => {
      const tenants: string[] = [];
      for (const tenantId of await schemas.listInstances(stream)) {
        const events = await schemas.withTable({ stream, tenantId }, (table) =>
          table.slice(0, 1).count().run(),
        );
        if (events > 0) tenants.push(tenantId);
      }
      return tenants;
    },
  };
}
