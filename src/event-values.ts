import type {
  EventCondition,
  EventScalar,
  EventValue,
} from "@antelopejs/interface-event-store";

import type { EventRow } from "./event-table";
import { IsContainer } from "./stored-event";

/** A single value. A date is its milliseconds, which `json` stores alike on every database. */
export type PlainValue = string | number | boolean | null;

export type Reader<Row> = (row: Row) => PlainValue;
export type FieldCondition = Extract<EventCondition, { op: string }>;

export function IsText(value: EventScalar | null): value is string {
  return typeof value === "string";
}

export function IsNumber(value: unknown): value is number {
  return typeof value === "number";
}

export function IsPlainValue(value: unknown): value is PlainValue {
  return (
    value === null ||
    typeof value === "string" ||
    typeof value === "number" ||
    typeof value === "boolean"
  );
}

export function PlainOf(value: EventValue | undefined): PlainValue {
  if (value instanceof Date) return value.getTime();
  return value === undefined || IsContainer(value) ? null : value;
}

/** Reads the value at a path of an event, `null` where there is no single value. */
export function ReaderAt(path: string): Reader<EventRow> {
  const [root, ...keys] = path.split(".");
  return (event) =>
    PlainOf(
      keys.reduce<EventValue | undefined>(
        (value, key) =>
          IsContainer(value)
            ? Object.entries(value).find(([name]) => name === key)?.[1]
            : undefined,
        event[root],
      ),
    );
}

/**
 * The order of two values: empty first, then numbers and booleans, then texts. A
 * boolean comes right before the number it equals, so only equal values tie.
 */
export function Compare(left: PlainValue, right: PlainValue): number {
  if (left === right) return 0;
  if (left === null || right === null) return left === null ? -1 : 1;
  if (IsText(left) && IsText(right)) return left < right ? -1 : 1;
  if (IsText(left) || IsText(right)) return IsText(left) ? 1 : -1;
  return Number(left) - Number(right) || (right === Number(right) ? -1 : 1);
}

function containing(text: string): (value: PlainValue) => boolean {
  const searched = text.toLowerCase();
  return (value) => IsText(value) && value.toLowerCase().includes(searched);
}

function ordered(
  operand: PlainValue,
  isMet: (order: number) => boolean,
): (value: PlainValue) => boolean {
  const isComparable = IsText(operand) ? IsText : IsNumber;
  return (value) => isComparable(value) && isMet(Compare(value, operand));
}

function metBy(condition: FieldCondition): (value: PlainValue) => boolean {
  switch (condition.op) {
    case "eq": {
      const operand = PlainOf(condition.value);
      return (value) => value === operand;
    }
    case "ne": {
      const operand = PlainOf(condition.value);
      return (value) => value !== operand;
    }
    case "in": {
      const operands = new Set(condition.value.map(PlainOf));
      return (value) => operands.has(value);
    }
    case "lt":
      return ordered(PlainOf(condition.value), (order) => order < 0);
    case "lte":
      return ordered(PlainOf(condition.value), (order) => order <= 0);
    case "gt":
      return ordered(PlainOf(condition.value), (order) => order > 0);
    case "gte":
      return ordered(PlainOf(condition.value), (order) => order >= 0);
    case "contains":
      return containing(condition.value);
    case "notContains": {
      const contains = containing(condition.value);
      return (value) => !contains(value);
    }
  }
}

export function FieldConditionsIn(condition: EventCondition): FieldCondition[] {
  if ("any" in condition) return condition.any.flatMap(FieldConditionsIn);
  if ("all" in condition) return condition.all.flatMap(FieldConditionsIn);
  return [condition];
}

/** Whether a row meets a condition, with the answers `Meets` gives in a query. */
export function TestOf<Row>(
  condition: EventCondition,
  readerOf: (field: string) => Reader<Row>,
): (row: Row) => boolean {
  if ("any" in condition) {
    const tests = condition.any.map((each) => TestOf(each, readerOf));
    return (row) => tests.some((test) => test(row));
  }
  if ("all" in condition) {
    const tests = condition.all.map((each) => TestOf(each, readerOf));
    return (row) => tests.every((test) => test(row));
  }
  const read = readerOf(condition.field);
  const isMet = metBy(condition);
  return (row) => isMet(read(row));
}
