import assert from "node:assert/strict";
import {
  type EventRetention,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

import { Bookkeeping } from "../bookkeeping";
import { NightlyPurge } from "../nightly-purge";

const MS_PER_HOUR = 3_600_000;
const MS_PER_DAY = 24 * MS_PER_HOUR;
const AGES_IN_DAYS = [100, 40, 1];

let readRetention: () => EventRetention = () => "forever";
const byWorkspace = new Map<string, EventRetention>();

@RegisterEventStream("nightly_fixed", { retention: { days: 30 } })
class KeptThirtyDays extends ProjectEvent {
  @TimeField() declare at: Date;
}

@RegisterEventStream("nightly_forever", { retention: "forever" })
class KeptForever extends ProjectEvent {
  @TimeField() declare at: Date;
}

@RegisterEventStream("nightly_settings", { retention: () => readRetention() })
class KeptBySettings extends ProjectEvent {
  @TimeField() declare at: Date;
}

@RegisterEventStream("nightly_workspace", {
  retention: (workspace) => byWorkspace.get(workspace) ?? "forever",
})
class KeptByWorkspace extends WorkspaceEvent {
  @TimeField() declare at: Date;
}

const open = Bookkeeping();
const instance = () => new NightlyPurge(open, 3);

let daysAhead = 0;
const twoNightsLater = () =>
  new Date(Date.now() + (daysAhead += 2) * MS_PER_DAY);

const later = (date: Date, hours: number) =>
  new Date(date.getTime() + hours * MS_PER_HOUR);

describe("nightly purge", () => {
  const streams = {
    fixed: GetEventStream(KeptThirtyDays),
    forever: GetEventStream(KeptForever),
    settings: GetEventStream(KeptBySettings),
    short: GetEventStream(KeptByWorkspace, "nightly-short"),
    long: GetEventStream(KeptByWorkspace, "nightly-long"),
    unset: GetEventStream(KeptByWorkspace, "nightly-unset"),
  };

  async function counts() {
    const counted = Object.entries(streams).map(
      async ([name, stream]) => [name, await stream.count()] as const,
    );
    return Object.fromEntries(await Promise.all(counted));
  }

  const appendOld = () =>
    streams.settings.append([{ at: new Date(Date.now() - 40 * MS_PER_DAY) }]);

  afterEach(() => {
    readRetention = () => "forever";
  });

  it("applies fixed, runtime, per-workspace and forever retentions, read each night", async () => {
    for (const stream of Object.values(streams)) {
      await stream.append(
        AGES_IN_DAYS.map((age) => ({
          at: new Date(Date.now() - age * MS_PER_DAY),
        })),
      );
    }
    readRetention = () => ({ days: 50 });
    byWorkspace
      .set("nightly-short", { days: 0.5 })
      .set("nightly-long", { days: 50 });

    await instance().runOnce(twoNightsLater());

    assert.deepEqual(await counts(), {
      fixed: 1,
      forever: 3,
      settings: 2,
      short: 0,
      long: 2,
      unset: 3,
    });

    readRetention = () => ({ days: 10 });
    await instance().runOnce(twoNightsLater());

    assert.deepEqual(await counts(), {
      fixed: 1,
      forever: 3,
      settings: 1,
      short: 0,
      long: 2,
      unset: 3,
    });
  });

  it("purges once a night, however many instances the project has", async () => {
    readRetention = () => ({ days: 30 });
    const tonight = twoNightsLater();
    await Promise.all(
      Array.from({ length: 5 }, () => instance().runOnce(tonight)),
    );
    const before = await streams.settings.count();
    await appendOld();

    await instance().runOnce(tonight);
    assert.equal(await streams.settings.count(), before + 1);

    await instance().runOnce(twoNightsLater());
    assert.equal(await streams.settings.count(), before);
  });

  it("leaves a failed purge to a later check, not to the next one", async () => {
    const before = await streams.settings.count();
    await appendOld();
    readRetention = () => {
      throw new Error("the settings are unreachable");
    };
    const tonight = twoNightsLater();
    const failing = instance();

    await assert.rejects(failing.runOnce(tonight), AggregateError);
    readRetention = () => ({ days: 30 });
    await failing.runOnce(later(tonight, 1));
    assert.equal(await streams.settings.count(), before + 1);

    await failing.runOnce(later(tonight, 7));
    assert.equal(await streams.settings.count(), before);
  });
});
