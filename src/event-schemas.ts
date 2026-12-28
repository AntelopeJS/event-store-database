import { AsyncLocalStorage } from "node:async_hooks";
import { setTimeout as sleep } from "node:timers/promises";
import { Logging } from "@antelopejs/interface-core/logging";
import { Schema, ValueProxy } from "@antelopejs/interface-database";
import type {
  EventPartition,
  EventStreamDefinition,
} from "@antelopejs/interface-event-store";
import type {
  SchemaDefinition,
  TableDefinition,
} from "@antelopejs/interface-database/schema";

import type { EventSource } from "./event-source";
import { type EventRow, EventTableOf, IsEventTable } from "./event-table";
import { UnionOf } from "./selection";
import type { AdmittedStream, EventStreams } from "./streams";

type EventSchema = Schema<Record<string, EventRow>>;

type SourceWork<Result> = (source: EventSource) => Promise<Result>;

/** A table that could not be defined, because of its columns or of a lost connection. */
interface Refusal {
  error: Error;
  waitMs: number;
  triedAgainAt: number;
}

const EVENTS_SCHEMA = "event-store";
const LONGEST_START_S = 90;
const MS_PER_S = 1000;
const REFUSED_FOR_MS = 60_000;
const LONGEST_REFUSED_FOR_MS = 3_600_000;
const INSTANCES_PER_QUERY = 50;

function schemaIdOf({ storedIn }: EventStreamDefinition): string {
  return storedIn?.schema ?? EVENTS_SCHEMA;
}

function tableNamed(
  definition: SchemaDefinition,
  name: string,
): TableDefinition | undefined {
  return Object.hasOwn(definition, name) ? definition[name] : undefined;
}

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

async function whenAccepted(schema: EventSchema): Promise<EventSchema> {
  await schema.listInstances().run();
  return schema;
}

async function whenIndexed(
  schema: EventSchema,
  deadline: Promise<void>,
): Promise<void> {
  try {
    await Promise.race([
      schema.waitForIndexes().run(),
      deadline.then(() => {
        throw new Error(`no answer ${LONGEST_START_S} s into the start`);
      }),
    ]);
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    Logging.Warn(
      `The start goes on, but the indexes of schema ${schema.id} may not be ready: ${reason}`,
    );
  }
}

function isCurrent(schema: EventSchema): boolean {
  return Schema.list().get(schema.id) === schema;
}

/**
 * Defines again the schemas that held event tables before this module was
 * reloaded. The reload took them away from the database module, with the tables
 * other modules keep in them.
 */
export function RestoreEventSchemas(): void {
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
  private readonly refusals = new WeakMap<EventStreamDefinition, Refusal>();
  private readonly outsideCallerContext = AsyncLocalStorage.snapshot();

  constructor(private readonly streams: EventStreams) {}

  /**
   * Defines the table of every declared stream, so that no call on a stream has
   * to build it, and answers the schemas that hold them. A stream that fails is
   * logged, and the next call on it answers with the error or defines its table.
   */
  async defineDeclared(): Promise<EventSchema[]> {
    const defined = await Promise.all(
      this.streams.definitions().map(({ name }) =>
        this.withSchema(name, whenAccepted).catch((error: unknown) => {
          Logging.Error(`Event stream ${name} is not ready:`, error);
        }),
      ),
    );
    const schemas = defined.filter((schema) => schema !== undefined);
    return [...new Map(schemas.map((each) => [each.id, each])).values()];
  }

  /**
   * Defines the table of every declared stream, then waits for their indexes,
   * which a database module can build in the background. When it cannot tell, or
   * when the start nears the 120 s after which AntelopeJS stops a project, the
   * reason is logged and the wait ends.
   */
  async defineIndexed(): Promise<void> {
    const deadline = sleep(LONGEST_START_S * MS_PER_S, undefined, {
      ref: false,
    });
    const schemas = await this.defineDeclared();
    await Promise.all(schemas.map((schema) => whenIndexed(schema, deadline)));
  }

  /** Runs `work` on the table that holds a partition, once its workspace is listed. */
  async withNewTable<Result>(
    { stream, tenantId }: EventPartition,
    work: SourceWork<Result>,
  ): Promise<Result> {
    return this.withSchema(stream, async (schema, admitted) => {
      const instance = tenantId ?? admitted.definition.storedIn?.instance;
      await this.createInstance(schema, instance, tenantId);
      const table = schema.instance(instance).table(stream);
      return work({ partition: { stream, tenantId }, table, ...admitted });
    });
  }

  /**
   * Runs `work` on the table that holds a partition. The workspace is not listed
   * for it, or purging a deleted workspace would bring it back, unless the
   * database refuses the workspaces it does not list.
   */
  async withTable<Result>(
    partition: EventPartition,
    work: SourceWork<Result>,
  ): Promise<Result> {
    const { stream, tenantId } = partition;
    if (tenantId === undefined) return this.withNewTable(partition, work);
    try {
      return await this.withSchema(stream, (schema, admitted) => {
        const table = schema.instance(tenantId).table(stream);
        return work({ partition: { stream, tenantId }, table, ...admitted });
      });
    } catch (error) {
      if ((await this.listInstances(stream)).includes(tenantId)) throw error;
      return this.withNewTable(partition, work);
    }
  }

  /** The workspaces known to the schema that holds a stream. */
  async listInstances(stream: string): Promise<string[]> {
    return this.withSchema(stream, (schema) => schema.listInstances().run());
  }

  /** Which of these workspaces hold an event of a stream. */
  async instancesWithEvents(
    stream: string,
    instances: readonly string[],
  ): Promise<string[]> {
    const holding: string[] = [];
    for (let at = 0; at < instances.length; at += INSTANCES_PER_QUERY) {
      const some = instances.slice(at, at + INSTANCES_PER_QUERY);
      const found = await this.instancesFoundAtOnce(stream, some).catch(() =>
        this.instancesFoundOneByOne(stream, some),
      );
      holding.push(...found);
    }
    return holding;
  }

  /** Runs `work` on what is stored about a stream besides its events. */
  async withStream<Result>(
    stream: string,
    work: (admitted: AdmittedStream) => Promise<Result>,
  ): Promise<Result> {
    return this.withSchema(stream, (_, admitted) => work(admitted));
  }

  private async instancesFoundAtOnce(
    stream: string,
    instances: readonly string[],
  ): Promise<string[]> {
    const rows = await this.withSchema(stream, (schema) =>
      UnionOf(
        instances.map((instance) =>
          schema
            .instance(instance)
            .table(stream)
            .slice(0, 1)
            .map(() => ({ instance: ValueProxy.constant(instance) }))
            .cast<{ instance: string }>(),
        ),
      ).run(),
    );
    return rows.map(({ instance }) => instance);
  }

  /** For a database that refuses a query on several workspaces, or one of these. */
  private async instancesFoundOneByOne(
    stream: string,
    instances: readonly string[],
  ): Promise<string[]> {
    const found: string[] = [];
    for (const tenantId of instances) {
      const events = await this.withTable({ stream, tenantId }, ({ table }) =>
        table.slice(0, 1).count().run(),
      );
      if (events > 0) found.push(tenantId);
    }
    return found;
  }

  /**
   * Runs `work`, again when another module defined the schema meanwhile: its
   * queries may then have failed on a table the definition did not have.
   *
   * It runs outside the async context of the caller. A module that observes the
   * writes made in a request would otherwise take a stored event for a change
   * its member made.
   */
  private async withSchema<Result>(
    stream: string,
    work: (schema: EventSchema, admitted: AdmittedStream) => Promise<Result>,
  ): Promise<Result> {
    return this.outsideCallerContext(async () => {
      for (;;) {
        const admitted = await this.streams.admitted(stream);
        const { definition } = admitted;
        const schema = await this.open(schemaIdOf(definition));
        const table = tableNamed(schema.definition, stream);
        const refusal = this.refusals.get(definition);
        if (!table && refusal) throw refusal.error;
        if (!table) continue;
        checkColumns(definition, table);
        try {
          return await work(schema, admitted);
        } catch (error) {
          if (isCurrent(schema)) throw error;
        }
      }
    });
  }

  private async open(schemaId: string): Promise<EventSchema> {
    const opening =
      this.opening.get(schemaId) ??
      this.define(schemaId).finally(() => this.opening.delete(schemaId));
    this.opening.set(schemaId, opening);
    return opening;
  }

  /**
   * Waits for the current definition before it replaces it: a database module can
   * refuse the calls that wait for a definition which is replaced meanwhile.
   */
  private async define(schemaId: string): Promise<EventSchema> {
    const streams = await this.streams.allAdmitted();
    const current = Schema.list().get(schemaId);
    const defined = current?.definition ?? {};
    const definitions = streams.map(({ definition }) => definition);
    const added = definitions.filter((stream) => {
      if (schemaIdOf(stream) !== schemaId) return false;
      if (this.isRefused(stream)) return false;
      const table = tableNamed(defined, stream.name);
      return !table || (IsEventTable(table) && table !== this.tableOf(stream));
    });
    if (current && added.length === 0) return current;
    if (current) {
      await whenAccepted(current).catch(() => undefined);
      if (!isCurrent(current)) return this.define(schemaId);
    }
    const schema = new Schema(schemaId, {
      ...defined,
      ...Object.fromEntries(
        added.map((stream) => [stream.name, this.tableOf(stream)]),
      ),
    });
    try {
      await whenAccepted(schema);
      for (const stream of added) this.refusals.delete(stream);
      return schema;
    } catch {
      return isCurrent(schema)
        ? this.defineOneByOne(schemaId, defined, added)
        : this.define(schemaId);
    }
  }

  /**
   * Adds the tables that the database module takes to a schema, and keeps out
   * the others: a refused table makes it refuse every table of the schema. So a
   * refused one is tried again later, after twice as long each time, up to an hour.
   */
  private async defineOneByOne(
    schemaId: string,
    defined: SchemaDefinition,
    added: readonly EventStreamDefinition[],
  ): Promise<EventSchema> {
    let schema = await whenAccepted(new Schema(schemaId, defined));
    for (const stream of added) {
      if (!isCurrent(schema)) return this.define(schemaId);
      const next = new Schema(schemaId, {
        ...schema.definition,
        [stream.name]: this.tableOf(stream),
      });
      try {
        schema = await whenAccepted(next);
        this.refusals.delete(stream);
      } catch (cause) {
        if (!isCurrent(next)) return this.define(schemaId);
        schema = await whenAccepted(new Schema(schemaId, schema.definition));
        this.refuse(stream, cause);
      }
    }
    return schema;
  }

  private isRefused(stream: EventStreamDefinition): boolean {
    const refusal = this.refusals.get(stream);
    return refusal !== undefined && refusal.triedAgainAt > Date.now();
  }

  private refuse(stream: EventStreamDefinition, cause: unknown): void {
    const last = this.refusals.get(stream);
    const waitMs = last
      ? Math.min(last.waitMs * 2, LONGEST_REFUSED_FOR_MS)
      : REFUSED_FOR_MS;
    this.refusals.set(stream, {
      error: new Error(
        `Event stream ${stream.name}: the database refuses its table`,
        { cause },
      ),
      waitMs,
      triedAgainAt: Date.now() + waitMs,
    });
  }

  private tableOf(stream: EventStreamDefinition): TableDefinition {
    const known = this.tables.get(stream);
    if (known) return known;
    const table = EventTableOf(stream);
    this.tables.set(stream, table);
    return table;
  }

  /**
   * Lists a workspace again on each append: another module can have destroyed it
   * since, and retention finds only the workspaces that are listed.
   */
  private async createInstance(
    schema: EventSchema,
    instance: string | undefined,
    tenantId: string | undefined,
  ): Promise<void> {
    const isProjectWide = tenantId === undefined;
    const key = JSON.stringify([schema.id, instance]);
    if (isProjectWide && this.instances.has(key)) return;
    await schema.createInstance(instance).run();
    if (isProjectWide) this.instances.add(key);
  }
}
