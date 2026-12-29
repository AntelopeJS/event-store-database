import { ValueProxy } from "@antelopejs/interface-database";
import type {
  EventCondition,
  EventScalar,
  EventStreamSchema,
} from "@antelopejs/interface-event-store";

import type { EventRow } from "./event-table";
import type { FieldCondition } from "./event-values";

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

/** A key that a list can hold: no text of JSON has a longer index. */
const INDEX = /^(?:0|[1-9]\d{0,8})$/;
const EMPTY_LIST: JsonObject[] = [];

type Json = ValueProxy<JsonObject>;

/** What a path of a row leads to, for a condition to test. */
interface Place {
  value: FieldValue;
  /**
   * The value, `null` when nothing is stored there. The `null` at each step keeps
   * MongoDB from reading the rest of a path in every element of a list.
   */
  stored: FieldValue;
}

/**
 * The keys of a path below its field, cut after each index but the last. A query
 * reads one part at a time: written out as one, an index would multiply the query
 * of PostgreSQL by those above it.
 */
export function PartsOf(path: string): string[][] {
  const keys = path.split(".").slice(1);
  const ends = keys.flatMap((key, at) => (INDEX.test(key) ? [at + 1] : []));
  const starts = [0, ...ends.slice(0, -1)];
  return starts.map((start, part) => keys.slice(start, starts[part + 1]));
}

export function HasIndex(path: string): boolean {
  return path
    .split(".")
    .slice(1)
    .some((key) => INDEX.test(key));
}

function storedIn(value: Json, keys: readonly string[]): Json {
  return keys.reduce(
    (holder, key) => holder.key(key).default(null).cast<JsonObject>(),
    value.default(null).cast<JsonObject>(),
  );
}

/**
 * Whether MongoDB can read an element of a value, by the rank of its type: only
 * booleans rank above lists in JSON. PostgreSQL ranks types in another order, so
 * there it also holds for other values, which have no element to read.
 */
function mayHoldElements(value: Json): ValueProxy<boolean> {
  const flag = value.cast<boolean>();
  return value
    .cast<Ordered>()
    .ge(ValueProxy.constant(EMPTY_LIST).cast<Ordered>())
    .and(flag.ne(true))
    .and(flag.ne(false));
}

/**
 * The element of a list at an index, or the member of an object by that name.
 * MongoDB fails on an index into anything but a list, so only a list gets there.
 */
function elementOf(value: Json, index: string): Json {
  const element = ValueProxy.constant([value])
    .cast<JsonObject[]>()
    .filter(mayHoldElements)
    .index(0)
    .cast<JsonObject[]>()
    .index(Number(index));
  return value.key(index).default(element).cast<JsonObject>();
}

/** Reads one of the {@link PartsOf} a path, `null` where it leads to nothing. */
export function ReadPart(value: Json, part: readonly string[]): Json {
  const at = part.findIndex((key) => INDEX.test(key));
  if (at === -1) return storedIn(value, part);
  const element = elementOf(storedIn(value, part.slice(0, at)), part[at]);
  return storedIn(element, part.slice(at + 1));
}

/** Tests what parts lead to. The mapper of a list of one gets it as a variable. */
function testThrough(
  value: Json,
  [part, ...below]: readonly (readonly string[])[],
  test: (value: Json) => ValueProxy<boolean>,
): ValueProxy<boolean> {
  const read = ReadPart(value, part);
  if (below.length === 0) return test(read);
  return ValueProxy.constant([read])
    .cast<JsonObject[]>()
    .map((held) => testThrough(held, below, test))
    .cast<boolean[]>()
    .includes(true);
}

/** The value of a field of a row, or at a path without an index into a `json` field. */
export function ValueAt(row: RowProxy, path: string): FieldValue {
  const [root, ...keys] = path.split(".");
  return keys
    .reduce((value, key) => value.key(key), row.key(root).cast<JsonObject>())
    .cast<EventScalar | null>();
}

function testAt(
  row: RowProxy,
  path: string,
  test: (place: Place) => ValueProxy<boolean>,
): ValueProxy<boolean> {
  const [root, ...keys] = path.split(".");
  const column = row.key(root).cast<JsonObject>();
  if (!HasIndex(path)) {
    const stored = storedIn(column, keys).cast<EventScalar | null>();
    return test({ value: ValueAt(row, path), stored });
  }
  return testThrough(column, PartsOf(path), (value) => {
    const stored = value.cast<EventScalar | null>();
    return test({ value: stored, stored });
  });
}

/**
 * Whether a field is empty. MongoDB ranks a missing field below `null` instead
 * of equal to it. SQL orders nothing against `null`, so PostgreSQL drops the
 * `lt` from the plan and serves `eq` from the index of the field.
 */
function isEmpty({ value, stored }: Place, path: string): ValueProxy<boolean> {
  const isStoredNull = stored.eq(null);
  return value
    .eq(null)
    .or(
      path.includes(".")
        ? isStoredNull
        : value.cast<string | null>().lt(null).and(isStoredNull),
    );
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
  return testAt(row, path, ({ value }) => isLike(value.cast<Ordered>(), 0));
}

/** Whether a text, a number or a boolean is stored at a path, and no list or object. */
export function IsScalarAt(row: RowProxy, path: string): ValueProxy<boolean> {
  return testAt(row, path, ({ value }) =>
    isLike(value.cast<Ordered>(), "")
      .or(isLike(value.cast<Ordered>(), 0))
      .or(value.eq(true))
      .or(value.eq(false)),
  );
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
  return testAt(row, condition.field, (place) =>
    meetsAt(place, schema, condition),
  );
}

function meetsAt(
  place: Place,
  schema: EventStreamSchema,
  condition: FieldCondition,
): ValueProxy<boolean> {
  const { field } = condition;
  const { value, stored } = place;
  const ordered = value.cast<Ordered>();
  const text = value.cast<string>();
  const above = (test: ValueProxy<boolean>, operand: Ordered) =>
    HoldsJson(schema, field) ? test.and(isLike(ordered, operand)) : test;
  switch (condition.op) {
    case "eq":
      return condition.value === null
        ? isEmpty(place, field)
        : value.eq(condition.value);
    case "ne":
      return condition.value === null
        ? value.ne(null).and(stored.ne(null))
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
