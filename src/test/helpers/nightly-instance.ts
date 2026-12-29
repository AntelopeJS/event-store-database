import { mock } from "node:test";
import {
  type EventRetention,
  internal,
} from "@antelopejs/interface-event-store";

import { Bookkeeping } from "../../bookkeeping";
import { construct } from "../../index";
import { NightlyPurge } from "../../nightly-purge";
import { callsPerDay, callsStream } from "./declaring-instance";
import { testDatabase } from "./test-database";

const PURGE_HOUR = 3;

/** A retention as a process can be sent it. `read` makes it a function that answers it, or throws. */
export type SentRetention = EventRetention | { read: EventRetention | "fails" };

export interface SentStream {
  retention: SentRetention;
  /** The retention of each daily rollup, by the name of the rollup. */
  rollups?: Record<string, SentRetention>;
}

/** What an instance of the project declares, and the time it starts at. */
export interface NightlyInstance {
  now: number;
  streams: Record<string, SentStream>;
}

function policyOf(sent: SentRetention) {
  if (sent === "forever" || "days" in sent) return sent;
  return (): EventRetention => {
    if (sent.read === "fails") throw new Error("the settings are unreachable");
    return sent.read;
  };
}

/** Runs an instance of the project, which checks for the night each time its parent asks. */
async function run({ now, streams }: NightlyInstance): Promise<void> {
  const database = await testDatabase();
  await database.connect(process.env.EVENT_STORE_TEST_URL ?? "");
  mock.timers.enable({ apis: ["Date"], now });
  construct();
  for (const [name, { retention, rollups = {} }] of Object.entries(streams)) {
    const perDay = Object.entries(rollups).map(
      ([rollup, kept]) => [rollup, callsPerDay(policyOf(kept))] as const,
    );
    internal.streams.register(
      name,
      callsStream(name, Object.fromEntries(perDay), policyOf(retention)),
    );
  }
  const purge = new NightlyPurge(Bookkeeping(), PURGE_HOUR);
  await purge.start();
  process.on("message", () => {
    void purge
      .runOnce(new Date())
      .catch(() => undefined)
      .then(() => process.send?.("checked"));
  });
  process.send?.("ready");
}

process.once("message", (instance: NightlyInstance) => void run(instance));
