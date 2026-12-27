import type {
  EventFieldType,
  EventStreamDefinition,
  EventValue,
} from "@antelopejs/interface-event-store";
import type {
  IndexDefinition,
  TableDefinition,
} from "@antelopejs/interface-database/schema";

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

function indexName(taken: ReadonlySet<string>, name: string): string {
  return taken.has(name) ? indexName(taken, `${name}_index`) : name;
}

/**
 * The table of a stream. Its indexes carry the names and the fields of those the
 * DMS modules gave their log tables, such as `at_id` and `actorId_at`, so a table
 * that predates the event store keeps the ones it has. When the names of two
 * groups of fields join alike, the one declared last has the plain name.
 */
export function EventTableOf({
  timeField,
  fields,
  indexes: declaredGroups = [],
}: EventStreamDefinition): TableDefinition {
  const filtered = Object.keys(fields).filter(
    (name) =>
      fields[name].filterable &&
      fields[name].index !== false &&
      fields[name].type !== "json" &&
      name !== timeField,
  );
  const groups = new Map(
    [
      [timeField, "_id"],
      ...filtered.map((name) => [name, timeField]),
      ...declaredGroups,
    ].map((group) => [JSON.stringify(group), group]),
  );
  const names = new Set(Object.keys(fields));
  const indexes = new Map<string, IndexDefinition>([[timeField, {}]]);
  for (const group of [...groups.values()].reverse()) {
    const joined = group
      .map((field) => (field === "_id" ? "id" : field))
      .join("_");
    const name = indexName(names, joined);
    names.add(name);
    indexes.set(name, { fields: [...group] });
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
