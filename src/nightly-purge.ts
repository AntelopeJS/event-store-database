import { randomUUID } from "node:crypto";
import { Logging } from "@antelopejs/interface-core/logging";
import {
  IsDuplicateKeyError,
  type SchemaInstance,
  type Table,
} from "@antelopejs/interface-database";
import { ApplyEventRetention } from "@antelopejs/interface-event-store";

import type { PurgeTurn } from "./bookkeeping";
import { DefineEventSchemasAgain } from "./event-schemas";

type PurgeTurns = SchemaInstance<{ purges: PurgeTurn }>;

const NIGHTLY = "nightly";
const MS_PER_HOUR = 3_600_000;
const CHECK_EVERY_MS = 600_000;
const HELD_FOR_MS = 6 * MS_PER_HOUR;
const NOT_HELD = new Date(0);

/** The turn the instances share, written when no instance has run yet. */
async function currentTurn(purges: Table<PurgeTurn>): Promise<PurgeTurn> {
  const known = await purges.get(NIGHTLY).run();
  if (known) return known;
  const first = { _id: NIGHTLY, revision: randomUUID(), heldUntil: NOT_HELD };
  try {
    await purges.insert(first).run();
    return first;
  } catch (error) {
    if (!IsDuplicateKeyError(error)) throw error;
    return currentTurn(purges);
  }
}

/**
 * Applies the retentions once a night, whichever instance of the project gets
 * there first. An instance that fails or dies on its turn lets it expire, and
 * the next check after that takes it again.
 */
export class NightlyPurge {
  private timer?: NodeJS.Timeout;

  /** @param hour Hour of the day at which a night starts, in UTC */
  constructor(
    private readonly open: () => Promise<PurgeTurns>,
    private readonly hour: number,
  ) {}

  start(): void {
    this.timer = setInterval(() => {
      this.runOnce(new Date()).catch((error: unknown) => {
        Logging.Error("The nightly purge of the event store failed:", error);
      });
    }, CHECK_EVERY_MS);
  }

  stop(): void {
    clearInterval(this.timer);
  }

  /** Applies the retentions unless this was done, or is being done, for the night of `now`. */
  async runOnce(now: Date): Promise<void> {
    const night = new Date(now.getTime() - this.hour * MS_PER_HOUR)
      .toISOString()
      .slice(0, "YYYY-MM-DD".length);
    const purges = (await this.open()).table("purges");
    const turn = await currentTurn(purges);
    if (turn.doneNight === night || turn.heldUntil > now) return;
    const revision = randomUUID();
    const taken = await purges
      .atomicMutation(NIGHTLY, {
        type: "update",
        revisionField: "revision",
        expectedRevision: turn.revision,
        nextRevision: revision,
        patch: { heldUntil: new Date(now.getTime() + HELD_FOR_MS) },
      })
      .run();
    if (taken !== "applied") return;
    DefineEventSchemasAgain();
    await ApplyEventRetention();
    await purges
      .atomicMutation(NIGHTLY, {
        type: "update",
        revisionField: "revision",
        expectedRevision: revision,
        nextRevision: randomUUID(),
        patch: { heldUntil: NOT_HELD, doneNight: night },
      })
      .run();
  }
}
