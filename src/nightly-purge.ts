import { Logging } from "@antelopejs/interface-core/logging";
import { ApplyEventRetention } from "@antelopejs/interface-event-store";

import type { Notes } from "./bookkeeping";
import { ForgetOldChanges } from "./event-changes";
import { ChangeTurn, FindTurn, NOT_HELD } from "./turns";

const NIGHTLY = "nightly";
const MS_PER_HOUR = 3_600_000;
const CHECK_EVERY_MS = 600_000;
const HELD_FOR_MS = 6 * MS_PER_HOUR;

/**
 * Applies the retentions once a night, whichever instance of the project gets
 * there first. An instance that fails or dies on its turn lets it expire, and
 * the next check after that takes it again.
 */
export class NightlyPurge {
  private timer?: NodeJS.Timeout;

  /** @param hour Hour of the day at which a night starts, in UTC */
  constructor(
    private readonly open: () => Promise<Notes>,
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
    const notes = await this.open();
    const purges = notes.table("purges");
    const turn = await FindTurn(purges, NIGHTLY);
    if (turn.doneNight === night || turn.heldUntil > now) return;
    const heldUntil = new Date(now.getTime() + HELD_FOR_MS);
    const taken = await ChangeTurn(purges, turn, { heldUntil });
    if (!taken) return;
    await ApplyEventRetention();
    await ForgetOldChanges(notes);
    await ChangeTurn(purges, taken, { heldUntil: NOT_HELD, doneNight: night });
  }
}
