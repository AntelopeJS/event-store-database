import { ValueProxy } from "@antelopejs/interface-database";
import type {
  EventCondition,
  EventScalar,
  EventStreamSchema,
} from "@antelopejs/interface-event-store";

import type { EventRow } from "./event-table";

export type RowProxy = ValueProxy<EventRow>;

type FieldValue = ValueProxy<EventScalar | null>;
type Ordered = string | number | Date;

export interface JsonObject {
  [key: string]: JsonObject;
}

/** The first date a read reaches. */
export const EARLIEST = new Date("0001-01-01T00:00:00.000Z");

const REGEX_SYNTAX = /[\\^$.*+?()[\]{}|]/g;
const EVERY_TEXT = "";
const LIST_INDEX = /\.\d+(?:\.|$)/;

/** Whether a path may read an element of a list, which databases do each in their way. */
export function MayReadList(path: string): boolean {
  return LIST_INDEX.test(path);
}

/** The value of a field of a row, or at a path into a `json` field. */
export function ValueAt(row: RowProxy, path: string): FieldValue {
  const [root, ...keys] = path.split(".");
  return keys
    .reduce((value, key) => value.key(key), row.key(root).cast<JsonObject>())
    .cast<EventScalar | null>();
}

/**
 * The value at a path, `null` when nothing is stored there. The `null` at each
 * step keeps MongoDB from reading the rest of a path in every element of a list.
 */
function storedAt(row: RowProxy, path: string): FieldValue {
  const [root, ...keys] = path.split(".");
  return keys
    .reduce(
      (value, key) => value.key(key).default(null).cast<JsonObject>(),
      row.key(root).default(null).cast<JsonObject>(),
    )
    .cast<EventScalar | null>();
}

/**
 * Whether a field is empty. MongoDB ranks a missing field below `null` instead
 * of equal to it. SQL orders nothing against `null`, so PostgreSQL drops the
 * `lt` from the plan and serves `eq` from the index of the field.
 */
function isEmptyAt(row: RowProxy, path: string): ValueProxy<boolean> {
  const value = ValueAt(row, path).cast<string | null>();
  const isStoredNull = storedAt(row, path).eq(null);
  return value
    .eq(null)
    .or(path.includes(".") ? isStoredNull : value.lt(null).and(isStoredNull));
}

function isFilledAt(row: RowProxy, path: string): ValueProxy<boolean> {
  return ValueAt(row, path).ne(null).and(storedAt(row, path).ne(null));
}

export function IsText(value: Ordered): value is string {
  return typeof value === "string";
}

/** The smallest value of the type of `operand`. MongoDB ranks an empty field below it. */
function smallestLike(operand: Ordered): Ordered {
  if (operand instanceof Date) return EARLIEST;
  return IsText(operand) ? "" : -Number.MAX_VALUE;
}

/** Whether a `json` value has the type of `operand`. MongoDB ranks a text above every number. */
function isLike(
  value: ValueProxy<Ordered>,
  operand: Ordered,
): ValueProxy<boolean> {
  return IsText(operand)
    ? value.cast<string>().match(EVERY_TEXT)
    : value.ge(-Number.MAX_VALUE).and(value.le(Number.MAX_VALUE));
}

/** Whether a number is stored at a path into a `json` field. */
export function IsNumberAt(row: RowProxy, path: string): ValueProxy<boolean> {
  return isLike(ValueAt(row, path).cast<Ordered>(), 0);
}

/** Whether a text, a number or a boolean is stored at a path, and no list or object. */
export function IsScalarAt(row: RowProxy, path: string): ValueProxy<boolean> {
  const value = ValueAt(row, path);
  return isLike(value.cast<Ordered>(), "")
    .or(IsNumberAt(row, path))
    .or(value.eq(true))
    .or(value.eq(false));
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

export function HoldsJson(
  { fields }: EventStreamSchema,
  path: string,
): boolean {
  const [root] = path.split(".");
  return Object.hasOwn(fields, root) && fields[root].type === "json";
}

export function Meets(
  row: RowProxy,
  schema: EventStreamSchema,
  condition: EventCondition,
): ValueProxy<boolean> {
  if ("any" in condition) {
    return anyOf(condition.any.map((each) => Meets(row, schema, each)));
  }
  if ("all" in condition) {
    return condition.all.reduce(
      (met, each) => met.and(Meets(row, schema, each)),
      ValueProxy.constant(true).cast<boolean>(),
    );
  }
  const { field } = condition;
  const value = ValueAt(row, field);
  const ordered = value.cast<Ordered>();
  const text = value.cast<string>();
  const above = (test: ValueProxy<boolean>, operand: Ordered) =>
    HoldsJson(schema, field) ? test.and(isLike(ordered, operand)) : test;
  switch (condition.op) {
    case "eq":
      return condition.value === null
        ? isEmptyAt(row, field)
        : value.eq(condition.value);
    case "ne":
      return condition.value === null
        ? isFilledAt(row, field)
        : value.ne(condition.value);
    case "in":
      return ValueProxy.constant<EventScalar[]>([...condition.value]).includes(
        value.cast<EventScalar>(),
      );
    case "lt":
      return ordered
        .lt(condition.value)
        .and(ordered.ge(smallestLike(condition.value)));
    case "lte":
      return ordered
        .le(condition.value)
        .and(ordered.ge(smallestLike(condition.value)));
    case "gt":
      return above(ordered.gt(condition.value), condition.value);
    case "gte":
      return above(ordered.ge(condition.value), condition.value);
    case "contains":
      return text.match(containing(condition.value));
    case "notContains":
      return text.match(containing(condition.value)).not();
  }
}
