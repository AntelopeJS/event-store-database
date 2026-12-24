import type {
  EventStreamSchema,
  EventValue,
  JsonValue,
  StoredEvent,
} from "@antelopejs/interface-event-store";

import type { EventRow } from "./event-table";

/** The keys that lead to a value. */
export type Path = readonly string[];
type JsonContainer = Extract<JsonValue, object>;

/** The rest of each path, by its first key. */
export function ByFirstKey(paths: Iterable<Path>): Map<string, Path[]> {
  const nested = new Map<string, Path[]>();
  for (const [key, ...rest] of paths) {
    nested.set(key, [...(nested.get(key) ?? []), rest]);
  }
  return nested;
}

export function IsContainer(
  value: EventValue | undefined,
): value is JsonContainer {
  return (
    typeof value === "object" && value !== null && !(value instanceof Date)
  );
}

function pick(
  value: JsonValue | undefined,
  paths: readonly Path[],
): JsonValue | undefined {
  if (paths.some((path) => path.length === 0)) return value ?? undefined;
  if (!IsContainer(value)) return undefined;
  const values = new Map(Object.entries(value));
  const picked = [...ByFirstKey(paths)].flatMap(([key, rest]) => {
    const found = pick(values.get(key), rest);
    return found === undefined ? [] : [[key, found] as const];
  });
  return picked.length > 0 ? Object.fromEntries(picked) : undefined;
}

/**
 * The event a row holds, without its empty fields and without what the stream
 * does not declare, or with only the `paths` asked for.
 */
export function StoredEventOf(
  row: EventRow,
  { timeField, fields }: EventStreamSchema,
  paths: readonly string[] = Object.keys(fields),
): StoredEvent {
  const event: StoredEvent = { _id: row._id };
  const wanted = [timeField, ...paths].map((path) => path.split("."));
  for (const [field, nested] of ByFirstKey(wanted)) {
    const value = row[field];
    const picked = value instanceof Date ? value : pick(value, nested);
    if (picked !== undefined) event[field] = picked;
  }
  return event;
}
