import { Schema, type Table } from "@antelopejs/interface-database";
import type {
  EventPartition,
  EventStreamDefinition,
} from "@antelopejs/interface-event-store";
import type {
  SchemaDefinition,
  TableDefinition,
} from "@antelopejs/interface-database/schema";

import { type EventRow, EventTableOf, IsEventTable } from "./event-table";
import type { EventStreams } from "./streams";

type EventSchema = Schema<Record<string, EventRow>>;

type TableWork<Result> = (
  table: Table<EventRow>,
  definition: EventStreamDefinition,
) => Promise<Result>;

const EVENTS_SCHEMA = "event-store";

function schemaIdOf({ storedIn }: EventStreamDefinition): string {
  return storedIn?.schema ?? EVENTS_SCHEMA;
}

function tableNamed(
  definition: SchemaDefinition,
  name: string,
): TableDefinition | undefined {
  return Object.hasOwn(definition, name) ? definition[name] : undefined;
}

/** Refuses a table of another module that has no column for a declared field. */
function checkColumns(
  { name, fields }: EventStreamDefinition,
  table: TableDefinition,
): void {
  const missing = Object.keys(fields).filter(
    (field) => !Object.hasOwn(table.fields, field),
  );
  if (missing.length > 0) {
    throw new Error(
      `Event stream ${name}: another module defines its table without ${missing.join(", ")}`,
    );
  }
}

/** Resolves once the database module takes a definition, rejects when it refuses it. */
async function taken(schema: EventSchema): Promise<EventSchema> {
  await schema.listInstances().run();
  return schema;
}

function isCurrent(schema: EventSchema): boolean {
  return Schema.list().get(schema.id) === schema;
}

/**
 * Defines the schemas that hold event tables again, as they are.
 *
 * A reload of this module takes the schemas it defined away from the database
 * module, with the tables other modules keep in them. And a database module may
 * skip the indexes of a definition that follows another closely, until the next.
 */
export function DefineEventSchemasAgain(): void {
  for (const [id, { definition }] of Schema.list()) {
    if (Object.values(definition).some(IsEventTable)) {
      new Schema(id, definition);
    }
  }
}

/**
 * Opens the tables of the streams.
 *
 * A database module knows one definition per schema, the last one, while a table
 * that predates the event store shares its schema with tables of other modules.
 * So a definition made here adds to the current one, and is made again when
 * another module has defined the schema since.
 */
export class EventSchemas {
  private readonly instances = new Set<string>();
  private readonly opening = new Map<string, Promise<EventSchema>>();
  private readonly tables = new WeakMap<
    EventStreamDefinition,
    TableDefinition
  >();
  private readonly refusals = new WeakMap<EventStreamDefinition, Error>();

  constructor(private readonly streams: EventStreams) {}

  /** Runs `work` on the table that holds a partition, once its workspace is listed. */
  async withNewTable<Result>(
    { stream, tenantId }: EventPartition,
    work: TableWork<Result>,
  ): Promise<Result> {
    return this.withSchema(stream, async (schema, definition) => {
      const instance = tenantId ?? definition.storedIn?.instance;
      await this.createInstance(schema, instance);
      return work(schema.instance(instance).table(stream), definition);
    });
  }

  /**
   * Runs `work` on the table that holds a partition. The workspace is not listed
   * for it, or purging a deleted workspace would bring it back, unless the
   * database refuses the workspaces it does not list.
   */
  async withTable<Result>(
    partition: EventPartition,
    work: TableWork<Result>,
  ): Promise<Result> {
    const { stream, tenantId } = partition;
    if (tenantId === undefined) return this.withNewTable(partition, work);
    try {
      return await this.withSchema(stream, (schema, definition) =>
        work(schema.instance(tenantId).table(stream), definition),
      );
    } catch (error) {
      if ((await this.listInstances(stream)).includes(tenantId)) throw error;
      return this.withNewTable(partition, work);
    }
  }

  /** The workspaces known to the schema that holds a stream. */
  async listInstances(stream: string): Promise<string[]> {
    return this.withSchema(stream, (schema) => schema.listInstances().run());
  }

  /**
   * Runs `work`, again when another module defined the schema meanwhile: its
   * queries may then have failed on a table the definition did not have.
   */
  private async withSchema<Result>(
    stream: string,
    work: (
      schema: EventSchema,
      definition: EventStreamDefinition,
    ) => Promise<Result>,
  ): Promise<Result> {
    for (;;) {
      const definition = await this.streams.admitted(stream);
      const schema = await this.open(schemaIdOf(definition));
      const table = tableNamed(schema.definition, stream);
      const refusal = this.refusals.get(definition);
      if (!table && refusal) throw refusal;
      if (!table) continue;
      checkColumns(definition, table);
      try {
        return await work(schema, definition);
      } catch (error) {
        if (isCurrent(schema)) throw error;
      }
    }
  }

  /** The schema with the tables of its streams, defined once for the calls that arrive together. */
  private async open(schemaId: string): Promise<EventSchema> {
    const opening =
      this.opening.get(schemaId) ??
      this.define(schemaId).finally(() => this.opening.delete(schemaId));
    this.opening.set(schemaId, opening);
    return opening;
  }

  private async define(schemaId: string): Promise<EventSchema> {
    const streams = await this.streams.allAdmitted();
    const current = Schema.list().get(schemaId);
    const defined = current?.definition ?? {};
    const added = streams.filter((stream) => {
      if (schemaIdOf(stream) !== schemaId) return false;
      if (this.refusals.has(stream)) return false;
      const table = tableNamed(defined, stream.name);
      return !table || (IsEventTable(table) && table !== this.tableOf(stream));
    });
    if (current && added.length === 0) return current;
    const schema = new Schema(schemaId, {
      ...defined,
      ...Object.fromEntries(
        added.map((stream) => [stream.name, this.tableOf(stream)]),
      ),
    });
    try {
      return await taken(schema);
    } catch {
      return isCurrent(schema)
        ? this.defineOneByOne(schemaId, defined, added)
        : this.define(schemaId);
    }
  }

  /**
   * Adds the tables that the database module takes to a schema, and keeps out
   * the others: a refused table makes it refuse every table of the schema.
   */
  private async defineOneByOne(
    schemaId: string,
    defined: SchemaDefinition,
    added: readonly EventStreamDefinition[],
  ): Promise<EventSchema> {
    let schema = await taken(new Schema(schemaId, defined));
    for (const stream of added) {
      if (!isCurrent(schema)) return this.define(schemaId);
      const next = new Schema(schemaId, {
        ...schema.definition,
        [stream.name]: this.tableOf(stream),
      });
      try {
        schema = await taken(next);
      } catch (cause) {
        if (!isCurrent(next)) return this.define(schemaId);
        schema = await taken(new Schema(schemaId, schema.definition));
        this.refusals.set(
          stream,
          new Error(
            `Event stream ${stream.name}: the database refuses its table`,
            { cause },
          ),
        );
      }
    }
    return schema;
  }

  private tableOf(stream: EventStreamDefinition): TableDefinition {
    const known = this.tables.get(stream);
    if (known) return known;
    const table = EventTableOf(stream);
    this.tables.set(stream, table);
    return table;
  }

  private async createInstance(
    schema: EventSchema,
    instance: string | undefined,
  ): Promise<void> {
    const key = JSON.stringify([schema.id, instance]);
    if (this.instances.has(key)) return;
    await schema.createInstance(instance).run();
    this.instances.add(key);
  }
}
