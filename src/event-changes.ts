import { randomUUID } from "node:crypto";
import type { EventPartition } from "@antelopejs/interface-event-store";

import { EARLIEST } from "./conditions";
import { type EventChange, type Notes, NotesIn } from "./bookkeeping";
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
const WHOLE_PARTITION = "whole";
const SWEPT_FOR_DAYS = 7;

/** Names a partition, or a part of what is stored about it. */
export function PartitionKey(
  { stream, tenantId }: EventPartition,
  ...part: (string | number)[]
): string {
  return JSON.stringify([stream, tenantId ?? null, ...part]);
}

function partitionOf(stream: string, tenant: string): EventPartition {
  return tenant === "" ? { stream } : { stream, tenantId: tenant };
}

/** What the figures of a day depend on besides its events. */
export interface DayState {
  /** Another one since the events or the kept rows of the day have changed. */
  basis: string;
  /** Whether nothing is changing them. */
  isSettled: boolean;
}

/**
 * Tells the instances of the project which figures to count again.
 *
 * A change is written down before the events change, and figures name the changes
 * they were counted after. So a figure counted before a change, or during it, is
 * never taken for a right one, wherever the instance that made the change stopped.
 */
export class EventChanges {
  private readonly written = new Map<string, number>();

  constructor(private readonly open: () => Promise<Notes>) {}

  /**
   * Runs an append. The figures of the current hour are never stored, so its
   * events cost no other write. The days of later ones are written down, once in
   * a while when they follow each other.
   */
  async whileAppending<Result>(
    partition: EventPartition,
    times: readonly number[],
    work: () => Promise<Result>,
  ): Promise<Result> {
    return this.during(() => {
      const ended = Date.now() - WRITTEN_AGAIN_AFTER_MS;
      const late = times.filter((time) => StartOf(time, HOUR) + HOUR < ended);
      return this.writeDays(partition, late);
    }, work);
  }

  /** Runs a change of the events or the kept rows of some days. */
  async whileChanging<Result>(
    partition: EventPartition,
    times: readonly number[],
    work: () => Promise<Result>,
  ): Promise<Result> {
    return this.during(() => this.writeDays(partition, times), work);
  }

  /** Runs a change that can reach any day. Only one runs at a time in a partition. */
  async whileChangingAny<Result>(
    partition: EventPartition,
    work: () => Promise<Result>,
  ): Promise<Result> {
    const result = await this.during(
      () => this.write(partition, [WHOLE_PARTITION]),
      work,
    );
    await this.write(partition, [WHOLE_PARTITION], new Date());
    return result;
  }

  /**
   * Names the time since the last purge or rewrite of a partition. Nothing keeps
   * the name of the time before.
   */
  async epochOf(partition: EventPartition): Promise<string> {
    const key = PartitionKey(partition);
    const changes = (await this.open()).table("event_changes");
    const known = await changes.get(key).run();
    if (known) return known.revision;
    await this.write(partition, [WHOLE_PARTITION], new Date());
    return this.epochOf(partition);
  }

  /** The state of days, now. Read it before the events. */
  async statesOf(
    partition: EventPartition,
    days: readonly number[],
  ): Promise<(day: number) => DayState> {
    const whole = PartitionKey(partition);
    const keys = days.map((day) => PartitionKey(partition, day));
    const now = new Date();
    const found = await (
      await this.open()
    )
      .table("event_changes")
      .getAll([whole, ...keys])
      .run();
    const changes = new Map(found.map((change) => [change._id, change]));
    return (day) => {
      const made = [whole, PartitionKey(partition, day)].map((key) =>
        changes.get(key),
      );
      return {
        basis: made.map((change) => change?.revision ?? "").join(" "),
        isSettled: made.every(
          (change) => !change || change.underWayUntil <= now,
        ),
      };
    };
  }

  /** Deletes the figures of a range that were counted before a change. They may name what it erased. */
  async forgetStale(
    partition: EventPartition,
    range: TimeRange,
  ): Promise<void> {
    const spans = (await this.open()).table("counted_spans");
    const found = await NotesIn(spans, partition, range)
      .pluck("_id", "start", "basis")
      .run();
    const dayOf = (start: Date) => StartOf(start.getTime(), DAY);
    const days = new Set(found.map(({ start }) => dayOf(start)));
    const stateOf = await this.statesOf(partition, [...days]);
    const stale = found.flatMap(({ _id, start, basis }) =>
      basis === stateOf(dayOf(start)).basis ? [] : _id,
    );
    if (stale.length > 0) await spans.getAll(stale).delete().run();
  }

  /**
   * Deletes what is left of older changes, once a night:
   *
   * - The figures that an instance stored after a purge or a rewrite had begun,
   *   when it died before it could delete them.
   * - The changes of days made over a day ago, or there would be one more for each
   *   day that expires. What was counted before a change goes first, so nothing is
   *   left that would pass for right without it.
   */
  async forgetOld(): Promise<void> {
    const notes = await this.open();
    const changes = notes.table("event_changes");
    const since = (days: number) => new Date(Date.now() - days * DAY);
    const recent = changes.filter((change) =>
      change.key("underWayUntil").ge(since(SWEPT_FOR_DAYS)),
    );
    for (const { stream, tenant, day } of await recent.run()) {
      if (day) continue;
      await this.forgetStale(partitionOf(stream, tenant), RangeOf());
    }
    const old = changes.filter((change) =>
      change
        .key("underWayUntil")
        .lt(since(1))
        .and(change.key("day").ge(EARLIEST)),
    );
    for (const { _id, stream, tenant, day } of await old.run()) {
      if (!day) continue;
      const from = day.getTime();
      await NotesIn(notes.table("counted_spans"), partitionOf(stream, tenant), {
        from,
        to: from + DAY,
      })
        .delete()
        .run();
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

  /** The days go in order, so two instances never wait for each other. */
  private async writeDays(
    partition: EventPartition,
    times: readonly number[],
  ): Promise<void> {
    const now = Date.now();
    const isRecent = (at = 0) => at + WRITTEN_AGAIN_AFTER_MS > now;
    const keyOf = (day: number) => PartitionKey(partition, day);
    const days = [...new Set(times.map((time) => StartOf(time, DAY)))]
      .filter((day) => !isRecent(this.written.get(keyOf(day))))
      .sort((left, right) => left - right);
    if (days.length === 0) return;
    await this.write(partition, days);
    for (const [key, at] of this.written) {
      if (!isRecent(at)) this.written.delete(key);
    }
    for (const day of days) this.written.set(keyOf(day), now);
  }

  private async write(
    partition: EventPartition,
    days: readonly (number | typeof WHOLE_PARTITION)[],
    underWayUntil = new Date(Date.now() + SETTLED_AFTER_MS),
  ): Promise<void> {
    const { stream, tenantId = "" } = partition;
    const changes = days.map<EventChange>((day) => ({
      ...(day === WHOLE_PARTITION
        ? { _id: PartitionKey(partition) }
        : { _id: PartitionKey(partition, day), day: new Date(day) }),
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
