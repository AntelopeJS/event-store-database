import { ValueProxy } from "@antelopejs/interface-database";
import type {
  EventCondition,
  EventScalar,
} from "@antelopejs/interface-event-store";

import type { EventRow } from "./event-table";

export type RowProxy = ValueProxy<EventRow>;

interface JsonObject {
  [key: string]: JsonObject;
}

const REGEX_SYNTAX = /[\\^$.*+?()[\]{}|]/g;

/** The value of a field of a row, or at a path into a `json` field. */
export function ValueAt(
  row: RowProxy,
  path: string,
): ValueProxy<EventScalar | null> {
  const [root, ...keys] = path.split(".");
  return keys
    .reduce((value, key) => value.key(key), row.key(root).cast<JsonObject>())
    .cast<EventScalar | null>();
}

function containing(text: string): string {
  return `(?i)${text.replace(REGEX_SYNTAX, String.raw`\$&`)}`;
}

function anyOf(tests: readonly ValueProxy<boolean>[]): ValueProxy<boolean> {
  if (tests.length === 0) return ValueProxy.constant(false).cast<boolean>();
  if (tests.length === 1) return tests[0];
  const half = Math.ceil(tests.length / 2);
  return anyOf(tests.slice(0, half)).or(anyOf(tests.slice(half)));
}

/** Whether a row meets a condition, as `EventCondition` defines it. */
export function Meets(
  row: RowProxy,
  condition: EventCondition,
): ValueProxy<boolean> {
  if ("any" in condition) {
    return anyOf(condition.any.map((each) => Meets(row, each)));
  }
  if ("all" in condition) {
    return condition.all.reduce(
      (met, each) => met.and(Meets(row, each)),
      ValueProxy.constant(true).cast<boolean>(),
    );
  }
  const value = ValueAt(row, condition.field);
  const ordered = value.cast<string | number | Date>();
  const text = value.cast<string>();
  switch (condition.op) {
    case "eq":
      return value.eq(condition.value);
    case "ne":
      return value.ne(condition.value);
    case "in":
      return anyOf(condition.value.map((each) => value.eq(each)));
    case "lt":
      return ordered.lt(condition.value);
    case "lte":
      return ordered.le(condition.value);
    case "gt":
      return ordered.gt(condition.value);
    case "gte":
      return ordered.ge(condition.value);
    case "contains":
      return text.match(containing(condition.value));
    case "notContains":
      return text.match(containing(condition.value)).not();
  }
}
