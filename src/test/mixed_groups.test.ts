import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import {
  EventField,
  GetEventRollup,
  GetEventStream,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

const START = Date.UTC(2026, 0, 1);

@RegisterEventStream("mixed_answers", { retention: "forever" })
class Answer extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("json") declare form: { value: number | boolean };
}

const AnswerDays = RegisterEventRollup(Answer, "answer_days", {
  every: "day",
  groupBy: { value: "form.value" },
  figures: { answers: "count" },
  retention: "forever",
});

describe("groups that hold both numbers and booleans", () => {
  const inOrder = [false, 0, true, 1];

  for (const stored of [inOrder, [...inOrder].reverse()]) {
    it(`come in one order when stored as ${stored.join(", ")}`, async () => {
      const workspace = randomUUID();
      await GetEventStream(Answer, workspace).append(
        stored.map((value, index) => ({
          at: new Date(START + index),
          form: { value },
        })),
      );
      const read = async (direction: "asc" | "desc", limit?: number) => {
        const rows = await GetEventRollup(AnswerDays, workspace).read({
          groupBy: ["value"],
          sort: { field: "value", direction },
          limit,
        });
        return rows.map(({ value }) => value);
      };

      assert.deepEqual(await read("asc"), inOrder);
      assert.deepEqual(await read("desc"), [...inOrder].reverse());
      assert.deepEqual(await read("asc", 1), [false]);
    });
  }
});
