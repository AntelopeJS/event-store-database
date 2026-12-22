import { setImmediate, setTimeout as sleep } from "node:timers/promises";

interface Run<Result> {
  hasBegun: boolean;
  result: Promise<Result>;
}

const LONGEST_WAIT_MS = 10_000;

/**
 * Work that callers share. A caller joins only a run that has not begun, so it
 * never gets what was read before it asked. While a run goes on, those that ask
 * wait for its end, or ten seconds, then share the next one.
 */
export class SharedRuns<Result> {
  private readonly runs = new Map<string, Run<Result>>();

  /** Runs `work`, or joins the callers that wait for the work of the same `key`. */
  async run(key: string, work: () => Promise<Result>): Promise<Result> {
    const last = this.runs.get(key);
    if (last && !last.hasBegun) return last.result;
    const next: Run<Result> = {
      hasBegun: false,
      result: this.after(last, async () => {
        next.hasBegun = true;
        try {
          return await work();
        } finally {
          if (this.runs.get(key) === next) this.runs.delete(key);
        }
      }),
    };
    this.runs.set(key, next);
    return next.result;
  }

  private async after(
    last: Run<Result> | undefined,
    begin: () => Promise<Result>,
  ): Promise<Result> {
    if (last) {
      await Promise.race([
        last.result.catch(() => undefined),
        sleep(LONGEST_WAIT_MS, undefined, { ref: false }),
      ]);
    }
    await setImmediate();
    return begin();
  }
}
