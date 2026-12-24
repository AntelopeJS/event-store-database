import type { EventSelection } from "@antelopejs/interface-event-store";

import { EARLIEST } from "./conditions";

/** Instants in milliseconds, `to` excluded. */
export interface TimeRange {
  from: number;
  /** `Infinity` for a range without an end. */
  to: number;
}

export const HOUR = 3_600_000;
export const DAY = 24 * HOUR;

/** The start of the hour or the day of an instant, in UTC. */
export function StartOf(time: number, length: number): number {
  return Math.floor(time / length) * length;
}

export function RangeOf({
  from = EARLIEST,
  to,
}: Pick<EventSelection, "from" | "to"> = {}): TimeRange {
  return {
    from: from.getTime(),
    to: to?.getTime() ?? Number.POSITIVE_INFINITY,
  };
}

/** The whole days that a selection reaches. */
export function DaysOf({
  from,
  to,
}: Pick<EventSelection, "from" | "to">): TimeRange {
  return {
    from: StartOf(RangeOf({ from }).from, DAY),
    to: to ? StartOf(to.getTime() + DAY - 1, DAY) : Number.POSITIVE_INFINITY,
  };
}

export function Overlap(left: TimeRange, right: TimeRange): TimeRange {
  return {
    from: Math.max(left.from, right.from),
    to: Math.min(left.to, right.to),
  };
}

/** The range as a query takes it. */
export function BoundsOf({ from, to }: TimeRange): { from: Date; to?: Date } {
  return Number.isFinite(to)
    ? { from: new Date(from), to: new Date(to) }
    : { from: new Date(from) };
}

/** Joins the days that follow each other. */
export function JoinedDays(days: readonly number[]): TimeRange[] {
  const ranges: TimeRange[] = [];
  for (const day of days) {
    const last = ranges.at(-1);
    if (last?.to === day) last.to = day + DAY;
    else ranges.push({ from: day, to: day + DAY });
  }
  return ranges;
}

/** The starts of the hours or the days of a range. */
export function StartsIn({ from, to }: TimeRange, length: number): number[] {
  const count = Math.max(0, Math.ceil((to - from) / length));
  return Array.from({ length: count }, (_, index) => from + index * length);
}

/** Cuts a range in `count` parts, alike in length up to now. The last one takes the time to come. */
export function PartsOf(range: TimeRange, count: number): TimeRange[] {
  const { from, to } = range;
  const past = { from, to: Math.min(to, Date.now()) };
  if (past.to <= from) return [range];
  const starts = StartsIn(past, Math.ceil((past.to - from) / count));
  return starts.map((start, index) => ({
    from: start,
    to: starts[index + 1] ?? to,
  }));
}
