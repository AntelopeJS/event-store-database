import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import {
  EventField,
  GetEventStream,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

@RegisterEventStream("licence_ends", { retention: "forever" })
class LicenceEnd extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare plan: string;
}

describe("a range without an end", () => {
  it("reaches an event of the last date", async () => {
    const ends = GetEventStream(LicenceEnd, randomUUID());
    await ends.append([
      { at: new Date("2026-01-01T00:00:00.000Z"), plan: "trial" },
      { at: new Date("9999-12-31T23:59:59.999Z"), plan: "lifetime" },
    ]);
    const from = new Date("2026-06-01T00:00:00.000Z");

    const { events } = await ends.read({ from, limit: 2 });
    assert.deepEqual(
      events.map(({ plan }) => plan),
      ["lifetime"],
    );
    const exported: string[] = [];
    for await (const page of ends.export({ pageSize: 1 })) {
      exported.push(...page.map(({ plan }) => plan));
    }
    assert.deepEqual(exported, ["trial", "lifetime"]);

    await ends.purge({ from });
    assert.equal(await ends.count(), 1);
  });
});
