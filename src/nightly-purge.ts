import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { Logging } from "@antelopejs/interface-core/logging";
import {
  type EventPartition,
  type EventStreamDefinition,
  internal,
} from "@antelopejs/interface-event-store";

import type { Notes, RunningInstance } from "./bookkeeping";
import {
  DaysKept,
  type DeclaredRetention,
  LongestRetentions,
  ReadRetentions,
  RetentionsOf,
} from "./declared-retentions";
import { EventChanges, PartitionKey } from "./event-changes";
import { DAY, HOUR, StartOf } from "./time-range";
import { ChangeTurn, FindTurn, NOT_HELD } from "./turns";

const NIGHTLY = "nightly";
const CHECK_EVERY_MS = 600_000;
const HELD_FOR_MS = 6 * HOUR;
/** Six checks missed. An instance that dies delays the night by as much. */
const RUNNING_FOR_MS = HOUR;

/** What this instance declares, as it read it for a night. */
interface Reading extends Pick<RunningInstance, "night" | "retentions"> {
  definitions: readonly EventStreamDefinition[];
  /** When to read again the retentions that failed. */
  triedAgainAt?: Date;
}

/**
 * Applies once a night the retentions that the running instances declare, the
 * longest one where they differ. Each instance shares those it declares, and none
 * purges before all did. Then one of those that declare a stream takes its turn.
 * An instance that fails or dies on a turn lets it expire, and the next check
 * after that takes it again.
 */
export class NightlyPurge {
  private readonly id = randomUUID();
  private timer?: NodeJS.Timeout;
  private isChecking = false;
  private reading: Reading = { night: "", retentions: [], definitions: [] };

  /** @param hour Hour of the day at which a night starts, in UTC */
  constructor(
    private readonly open: () => Promise<Notes>,
    private readonly hour: number,
  ) {}

  /** Resolves once the other instances wait for the retentions of this one. */
  async start(): Promise<void> {
    this.timer = setInterval(() => {
      void this.orLogged(this.runOnce(new Date()));
    }, CHECK_EVERY_MS);
    await this.orLogged(this.showRunning(new Date()));
  }

  stop(): void {
    clearInterval(this.timer);
  }

  /**
   * Applies the retentions of the night of `now`, except where this was done or is
   * being done, or while a running instance has not shared its own.
   *
   * @throws {AggregateError} Once every stream was tried, when some failed
   */
  async runOnce(now: Date): Promise<void> {
    await this.showRunning(now);
    if (this.isChecking) return;
    this.isChecking = true;
    try {
      const failures: unknown[] = [];
      await this.check(now, failures);
      if (failures.length > 0) {
        throw new AggregateError(failures, "Some retentions were not applied");
      }
    } finally {
      this.isChecking = false;
    }
  }

  private async check(now: Date, failures: unknown[]): Promise<void> {
    const night = new Date(now.getTime() - this.hour * HOUR)
      .toISOString()
      .slice(0, "YYYY-MM-DD".length);
    const definitions = await internal.listStreams();
    if (this.isOutdated(night, now, definitions)) {
      await this.read(night, now, definitions, failures);
      await this.showRunning(now);
    }
    await this.inTurn(NIGHTLY, night, now, failures, () => this.sweep(now));
    for (const definition of definitions) {
      const retentions = RetentionsOf(definition);
      if (retentions.every(({ policy }) => policy === "forever")) continue;
      const longest = await this.longestRetentions(night, now);
      if (!longest) return;
      const rollups = Object.keys(definition.rollups ?? {}).sort();
      const turn = PartitionKey(
        { stream: definition.name },
        NIGHTLY,
        ...rollups,
      );
      await this.inTurn(turn, night, now, failures, () =>
        this.purge(definition, longest, failures),
      );
    }
  }

  private isOutdated(
    night: string,
    now: Date,
    definitions: readonly EventStreamDefinition[],
  ): boolean {
    const { reading } = this;
    return (
      reading.night !== night ||
      (reading.triedAgainAt !== undefined && reading.triedAgainAt <= now) ||
      !isDeepStrictEqual(reading.definitions, definitions)
    );
  }

  private async read(
    night: string,
    now: Date,
    definitions: readonly EventStreamDefinition[],
    failures: unknown[],
  ): Promise<void> {
    const before = failures.length;
    const retentions = await ReadRetentions(definitions, failures);
    const triedAgainAt =
      failures.length > before
        ? new Date(now.getTime() + HELD_FOR_MS)
        : undefined;
    this.reading = { night, retentions, definitions, triedAgainAt };
  }

  private async orLogged(work: Promise<void>): Promise<void> {
    try {
      await work;
    } catch (error) {
      Logging.Error("The nightly purge of the event store failed:", error);
    }
  }

  private async showRunning(now: Date): Promise<void> {
    const { night, retentions } = this.reading;
    const runningUntil = new Date(now.getTime() + RUNNING_FOR_MS);
    await (
      await this.open()
    )
      .table("instances")
      .insert(
        { _id: this.id, runningUntil, night, retentions },
        { conflict: "replace" },
      )
      .run();
  }

  /** Nothing while a running instance has not read its retentions for the night. */
  private async longestRetentions(
    night: string,
    now: Date,
  ): Promise<LongestRetentions | undefined> {
    const running = await (
      await this.open()
    )
      .table("instances")
      .filter((instance) => instance.key("runningUntil").gt(now))
      .run();
    if (running.some((instance) => instance.night < night)) return undefined;
    return new LongestRetentions(
      running.flatMap(({ retentions }) => retentions),
    );
  }

  /** Runs `work` unless an instance did it, or is doing it, for the night. */
  private async inTurn(
    id: string,
    night: string,
    now: Date,
    failures: unknown[],
    work: () => Promise<void>,
  ): Promise<void> {
    const purges = (await this.open()).table("purges");
    const turn = await FindTurn(purges, id);
    if (turn.doneNight === night || turn.heldUntil > now) return;
    const heldUntil = new Date(now.getTime() + HELD_FOR_MS);
    const taken = await ChangeTurn(purges, turn, { heldUntil });
    if (!taken) return;
    const before = failures.length;
    try {
      await work();
    } catch (failure) {
      failures.push(failure);
    }
    if (failures.length > before) return;
    await ChangeTurn(purges, taken, { heldUntil: NOT_HELD, doneNight: night });
  }

  private async sweep(now: Date): Promise<void> {
    await new EventChanges(this.open).forgetOld();
    await (
      await this.open()
    )
      .table("instances")
      .filter((instance) =>
        instance.key("runningUntil").lt(new Date(now.getTime() - DAY)),
      )
      .delete()
      .run();
  }

  /** Purges the events of a stream, then the kept rows of the rollups this instance declares. */
  private async purge(
    definition: EventStreamDefinition,
    longest: LongestRetentions,
    failures: unknown[],
  ): Promise<void> {
    const { name: stream, scope } = definition;
    const partitions: EventPartition[] =
      scope === "project"
        ? [{ stream }]
        : (await internal.listTenants(stream)).map((tenantId) => ({
            stream,
            tenantId,
          }));
    for (const partition of partitions) {
      for (const retention of RetentionsOf(definition)) {
        try {
          await expire(partition, retention, longest);
        } catch (failure) {
          failures.push(failure);
        }
      }
    }
  }
}

/** Reads the retention of this instance again, so one just made longer takes effect. */
async function expire(
  partition: EventPartition,
  retention: DeclaredRetention,
  longest: LongestRetentions,
): Promise<void> {
  const shared = longest.of(retention.key, partition.tenantId);
  if (shared === "forever") return;
  const own = await DaysKept(retention, partition.tenantId);
  if (own === "forever") return;
  const to = Date.now() - Math.max(shared, own) * DAY;
  const { rollup } = retention;
  if (!rollup) return internal.expireEvents(partition, new Date(to));
  await internal.purgeKeptRows({
    ...partition,
    rollup: rollup.name,
    to: new Date(StartOf(to, rollup.everyMs)),
    filter: [],
  });
}
