import {
  type EventRetentionPolicy,
  type EventRetentionReader,
  type EventStreamDefinition,
  internal,
} from "@antelopejs/interface-event-store";

import { PartitionKey } from "./event-changes";
import { DAY } from "./time-range";

/** How long something is kept, in days. `unknown` when its retention could not be read. */
type Kept = number | "forever" | "unknown";

/** What an instance read of the retention of a stream or of a rollup. */
export interface ReadRetention {
  /** Names the stream or the rollup. */
  key: string;
  /** For every workspace, or for each one. */
  kept: Kept | [tenantId: string, kept: Kept][];
}

const isReader = (
  policy: DeclaredRetention["policy"],
): policy is EventRetentionReader<string[]> => typeof policy === "function";

const isDays = (kept: Kept): kept is number => typeof kept === "number";

/** The declared retention of the events of a stream, or of the kept rows of a rollup. */
export interface DeclaredRetention {
  key: string;
  policy: EventRetentionPolicy<string[]>;
  /** Left out for the events. */
  rollup?: { name: string; everyMs: number };
}

export function RetentionsOf({
  name: stream,
  retention,
  rollups = {},
}: EventStreamDefinition): DeclaredRetention[] {
  return [
    { key: PartitionKey({ stream }), policy: retention },
    ...Object.entries(rollups).map(([name, rollup]) => ({
      key: PartitionKey({ stream }, name),
      policy: rollup.retention,
      rollup: { name, everyMs: rollup.everyMs },
    })),
  ];
}

/** Reads a retention now, in days. */
export async function DaysKept(
  { key, policy }: DeclaredRetention,
  tenantId?: string,
): Promise<number | "forever"> {
  const retention = isReader(policy)
    ? await policy(...(tenantId === undefined ? [] : [tenantId]))
    : policy;
  if (retention === "forever") return retention;
  const { days } = retention;
  const expiry = new Date(Date.now() - days * DAY);
  if (!(days > 0) || Number.isNaN(expiry.getTime())) {
    throw new RangeError(
      `${key}: a retention is a positive number of days, or "forever"`,
    );
  }
  return days;
}

/**
 * Reads the retentions of some streams, for the other instances to know them:
 * only the process that declares a function can call it.
 *
 * @param failures Takes why a retention is `unknown`
 */
export async function ReadRetentions(
  definitions: readonly EventStreamDefinition[],
  failures: unknown[],
): Promise<ReadRetention[]> {
  const orUnknown = async <Value>(value: Promise<Value>) => {
    try {
      return await value;
    } catch (failure) {
      failures.push(failure);
      return "unknown";
    }
  };
  const read: ReadRetention[] = [];
  for (const definition of definitions) {
    for (const retention of RetentionsOf(definition)) {
      const { key, policy } = retention;
      if (definition.scope === "project" || !isReader(policy)) {
        read.push({ key, kept: await orUnknown(DaysKept(retention)) });
        continue;
      }
      const tenants = await orUnknown(internal.listTenants(definition.name));
      if (tenants === "unknown") {
        read.push({ key, kept: tenants });
        continue;
      }
      const kept: [string, Kept][] = [];
      for (const tenantId of tenants) {
        kept.push([tenantId, await orUnknown(DaysKept(retention, tenantId))]);
      }
      read.push({ key, kept });
    }
  }
  return read;
}

/** The longest of the retentions that several instances read. */
export class LongestRetentions {
  private readonly byKey = new Map<string, (Kept | Map<string, Kept>)[]>();

  constructor(read: readonly ReadRetention[]) {
    for (const { key, kept } of read) {
      const known = this.byKey.get(key) ?? [];
      known.push(Array.isArray(kept) ? new Map(kept) : kept);
      this.byKey.set(key, known);
    }
  }

  /**
   * The retention of a stream or of a rollup. What no instance declares is kept,
   * and so is a workspace that one of them did not list yet.
   *
   * @throws When an instance could not read it, unless another keeps it forever
   */
  of(key: string, tenantId = ""): number | "forever" {
    const all = (this.byKey.get(key) ?? ["forever"]).map((kept) =>
      kept instanceof Map ? (kept.get(tenantId) ?? "forever") : kept,
    );
    if (all.includes("forever")) return "forever";
    const days = all.filter(isDays);
    if (days.length === all.length) return Math.max(...days);
    throw new Error(`${key}: a running instance could not read its retention`);
  }
}
