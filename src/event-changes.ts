import { randomUUID } from "node:crypto";
import { ValueProxy } from "@antelopejs/interface-database";
import type { EventPartition } from "@antelopejs/interface-event-store";

import { EARLIEST } from "./conditions";
import {
  type EventChange,
  type Notes,
  NotesIn,
  type RowOrigin,
} from "./bookkeeping";
import { DeleteSpans } from "./deadlocks";
import { ChunksOf } from "./kept-rows";
import { Meanwhile } from "./meanwhile";
import { DAY, HOUR, RangeOf, StartOf, type TimeRange } from "./time-range";

const MINUTE = 60_000;

/**
 * How long after an hour ends its events are counted for good, and how long a
 * change that was written down may go on. The clocks of two instances differ by
 * less.
 */
export const SETTLED_AFTER_MS = 5 * MINUTE;

const WRITTEN_AGAIN_AFTER_MS = 2.5 * MINUTE;
const CHECKED_EVERY_MS = MINUTE;
const EPOCH = "epoch";
const SWEPT_FOR_DAYS = 7;
const BASES_PER_DELETE = 500;

type ChangedPart = Pick<EventChange, "_id" | "day" | "origin">;

/** Names a partition, or a part of what is stored about it. */
export function PartitionKey(
  { stream, tenantId }: EventPartition,
  ...part: (string | number)[]
): string {
  return JSON.stringify([stream, tenantId ?? null, ...part]);
}

function partsOf(
  partition: EventPartition,
  origin: RowOrigin,
  times: readonly number[],
): ChangedPart[] {
  const days = new Set(times.map((time) => StartOf(time, DAY)));
  const inLockOrder = [...days].sort((left, right) => left - right);
  return inLockOrder.map((day) => ({
    _id: PartitionKey(partition, origin, day),
    day: new Date(day),
    origin,
  }));
}

function daysAgo(days: number): Date {
  return new Date(Date.now() - days * DAY);
}

function partitionOf(stream: string, tenant: string): EventPartition {
  return tenant === "" ? { stream } : { stream, tenantId: tenant };
}

/** Whether what was read of the events or the kept rows of a day still holds. */
interface DayState {
  /** Another one since they have changed. */
  basis: string;
  /** Whether nothing is changing them. */
  isSettled: boolean;
}

export type StateOfDay = (day: number) => DayState;

/**
 * Tells the instances of the project which figures to count or read again.
 *
 * A change of what stored figures may hold is written down before it is made, and
 * figures name the changes they were read after. So a figure read before a change,
 * or during it, is never taken for a right one, wherever the instance that made
 * the change stopped.
 */
export class EventChanges {
  private readonly written = new Map<string, number>();

  constructor(private readonly open: () => Promise<Notes>) {}

  /** Runs an append. The events of the current hour cost no other write. */
  async whileAppending<Result>(
    partition: EventPartition,
    times: readonly number[],
    work: () => Promise<Result>,
  ): Promise<Result> {
    return this.during(() => {
      const now = Date.now();
      const mayBeCounted = (time: number) =>
        StartOf(time, HOUR) + HOUR + WRITTEN_AGAIN_AFTER_MS < now;
      return this.writeEvents(partition, times.filter(mayBeCounted));
    }, work);
  }

  /** Runs a change of the events of a day. Appends to it may go on meanwhile. */
  async whileChangingEvents<Result>(
    partition: EventPartition,
    day: number,
    work: () => Promise<Result>,
  ): Promise<Result> {
    return this.during(() => this.writeEvents(partition, [day]), work);
  }

  /** Runs a change of the kept rows of some days. Only one runs at a time in a partition. */
  async whileChangingKept<Result>(
    partition: EventPartition,
    times: readonly number[],
    work: () => Promise<Result>,
  ): Promise<Result> {
    const parts = partsOf(partition, "kept_rows", times);
    return this.duringTheOnly(partition, parts, work);
  }

  /** Runs a change that can reach any day. Only one runs at a time in a partition. */
  async whileChangingAny<Result>(
    partition: EventPartition,
    work: () => Promise<Result>,
  ): Promise<Result> {
    const whole = { _id: PartitionKey(partition) };
    const epoch = { _id: PartitionKey(partition, EPOCH) };
    return this.duringTheOnly(partition, [whole, epoch], work);
  }

  /**
   * A name for the ids of kept rows. A purge changes it, and so does a rewrite of
   * a field that a rollup reads. Nothing keeps the name before.
   */
  async epochOf(partition: EventPartition): Promise<string> {
    const _id = PartitionKey(partition, EPOCH);
    const changes = (await this.open()).table("event_changes");
    const known = await changes.get(_id).run();
    if (known) return known.revision;
    await this.write(partition, [{ _id }], new Date());
    return this.epochOf(partition);
  }

  /** The state of days, now. Read it before the events or the kept rows. */
  async statesOf(
    partition: EventPartition,
    origin: RowOrigin,
    days: readonly number[],
  ): Promise<StateOfDay> {
    const whole = PartitionKey(partition);
    const keyOf = (day: number) => PartitionKey(partition, origin, day);
    const now = new Date();
    const found = await (
      await this.open()
    )
      .table("event_changes")
      .getAll([whole, ...days.map(keyOf)])
      .run();
    const changes = new Map(found.map((change) => [change._id, change]));
    return (day) => {
      const made = [whole, keyOf(day)].map((key) => changes.get(key));
      return {
        basis: made.map((change) => change?.revision ?? "").join(" "),
        isSettled: made.every(
          (change) => !change || change.underWayUntil <= now,
        ),
      };
    };
  }

  /** Deletes the figures of a range that were read before a change. They may name what it erased. */
  async forgetStale(
    partition: EventPartition,
    origin: RowOrigin,
    range: TimeRange,
  ): Promise<void> {
    const spans = (await this.open()).table("counted_spans");
    const found = await NotesIn(spans, partition, range)
      .filter((span) => span.key("origin").eq(origin))
      .pluck("_id", "start", "basis")
      .run();
    const dayOf = (start: Date) => StartOf(start.getTime(), DAY);
    const days = new Set(found.map(({ start }) => dayOf(start)));
    const stateOf = await this.statesOf(partition, origin, [...days]);
    const stale = found.flatMap(({ _id, start, basis }) =>
      basis === stateOf(dayOf(start)).basis ? [] : { _id, basis },
    );
    const bases = new Set(stale.map(({ basis }) => basis));
    for (const some of ChunksOf([...bases], BASES_PER_DELETE)) {
      const outdated = new Set(some);
      const ids = stale.flatMap(({ _id, basis }) =>
        outdated.has(basis) ? _id : [],
      );
      await DeleteSpans(
        NotesIn(spans.getAll(ids), partition, range).filter((span) =>
          ValueProxy.constant(some).includes(span.key("basis")),
        ),
      );
    }
  }

  /** Deletes what older changes leave behind. Call it once a night. */
  async forgetOld(): Promise<void> {
    await this.deleteFiguresOfDeadReads();
    await this.deleteChangesOfPastDays();
  }

  private async deleteFiguresOfDeadReads(): Promise<void> {
    const recent = (await this.open())
      .table("event_changes")
      .filter((change) =>
        change.key("underWayUntil").ge(daysAgo(SWEPT_FOR_DAYS)),
      );
    for (const { _id, stream, tenant } of await recent.run()) {
      const partition = partitionOf(stream, tenant);
      if (_id !== PartitionKey(partition)) continue;
      await this.forgetStale(partition, "events", RangeOf());
      await this.forgetStale(partition, "kept_rows", RangeOf());
    }
  }

  private async deleteChangesOfPastDays(): Promise<void> {
    const notes = await this.open();
    const old = notes
      .table("event_changes")
      .filter((change) =>
        change
          .key("underWayUntil")
          .lt(daysAgo(1))
          .and(change.key("day").ge(EARLIEST)),
      );
    for (const { _id, stream, tenant, day, origin } of await old.run()) {
      if (!day || !origin) continue;
      const from = day.getTime();
      const readBefore = NotesIn(
        notes.table("counted_spans"),
        partitionOf(stream, tenant),
        { from, to: from + DAY },
      ).filter((span) => span.key("origin").eq(origin));
      await DeleteSpans(readBefore);
      await old
        .filter((change) => change.key("_id").eq(_id))
        .delete()
        .run();
    }
  }

  private async during<Result>(
    writeDown: () => Promise<void>,
    work: () => Promise<Result>,
  ): Promise<Result> {
    await writeDown();
    try {
      return await Meanwhile(CHECKED_EVERY_MS, writeDown, work);
    } finally {
      await writeDown();
    }
  }

  private async duringTheOnly<Result>(
    partition: EventPartition,
    parts: readonly ChangedPart[],
    work: () => Promise<Result>,
  ): Promise<Result> {
    const result = await this.during(() => this.write(partition, parts), work);
    await this.write(partition, parts, new Date());
    return result;
  }

  private async writeEvents(
    partition: EventPartition,
    times: readonly number[],
  ): Promise<void> {
    const now = Date.now();
    const isRecent = (at = 0) => at + WRITTEN_AGAIN_AFTER_MS > now;
    const parts = partsOf(partition, "events", times).filter(
      ({ _id }) => !isRecent(this.written.get(_id)),
    );
    if (parts.length === 0) return;
    await this.write(partition, parts);
    for (const [key, at] of this.written) {
      if (!isRecent(at)) this.written.delete(key);
    }
    for (const { _id } of parts) this.written.set(_id, now);
  }

  private async write(
    partition: EventPartition,
    parts: readonly ChangedPart[],
    underWayUntil = new Date(Date.now() + SETTLED_AFTER_MS),
  ): Promise<void> {
    const { stream, tenantId = "" } = partition;
    const changes = parts.map<EventChange>((part) => ({
      ...part,
      stream,
      tenant: tenantId,
      revision: randomUUID(),
      underWayUntil,
    }));
    await (
      await this.open()
    )
      .table("event_changes")
      .insert(changes, { conflict: "replace" })
      .run();
  }
}
