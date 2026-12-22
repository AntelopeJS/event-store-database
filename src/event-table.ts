import type {
  EventFieldType,
  EventStreamDefinition,
  EventValue,
} from "@antelopejs/interface-event-store";
import type {
  IndexDefinition,
  TableDefinition,
} from "@antelopejs/interface-database/schema";

/** An event as its table holds it. */
export interface EventRow {
  _id: string;
  [field: string]: EventValue | undefined;
}

const COLUMN_TYPES: Record<EventFieldType, string> = {
  string: "string",
  number: "number",
  boolean: "boolean",
  date: "date",
  json: "any",
};

const MADE_HERE = Symbol.for("@antelopejs/event-store-database/EventTable");

/**
 * Whether this module defined `table`, before a reload of it included. A table
 * that another module defines keeps the definition of that module.
 */
export function IsEventTable(table: TableDefinition): boolean {
  return Object.hasOwn(table, MADE_HERE);
}

function indexName(fields: ReadonlySet<string>, name: string): string {
  return fields.has(name) ? indexName(fields, `${name}_index`) : name;
}

/**
 * The table of a stream. Its indexes carry the names and the fields of those the
 * DMS modules gave their log tables, such as `at_id` and `actorId_at`, so a table
 * that predates the event store keeps the ones it has.
 */
export function EventTableOf({
  timeField,
  fields,
  indexes: declaredGroups = [],
}: EventStreamDefinition): TableDefinition {
  const names = new Set(Object.keys(fields));
  const indexes = new Map<string, IndexDefinition>([
    [timeField, {}],
    [indexName(names, `${timeField}_id`), { fields: [timeField, "_id"] }],
  ]);
  const filtered = Object.keys(fields).filter(
    (name) =>
      fields[name].filterable &&
      fields[name].type !== "json" &&
      name !== timeField,
  );
  for (const group of [
    ...filtered.map((name) => [name, timeField]),
    ...declaredGroups,
  ]) {
    indexes.set(indexName(names, group.join("_")), { fields: [...group] });
  }
  const definition: TableDefinition = {
    fields: Object.fromEntries(
      Object.entries(fields).map(([name, { type }]) => [
        name,
        COLUMN_TYPES[type],
      ]),
    ),
    indexes: Object.fromEntries(indexes),
  };
  return Object.defineProperty(definition, MADE_HERE, { value: true });
}
