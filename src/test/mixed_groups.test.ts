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
  @EventField("json") declare form: { value?: unknown; page?: unknown };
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

describe("an aggregate by paths that hold lists and objects", () => {
  const forms: { value?: unknown; page?: unknown }[] = [
    { value: ["a"], page: "/a" },
    { value: ["b"], page: "/a" },
    { value: { a: 1 }, page: ["/a"] },
    { page: "/a" },
    { value: "a", page: "/a" },
    { value: "a", page: ["/b"] },
    { value: "a", page: ["/c"] },
    { value: 0, page: "/a" },
    { value: false, page: "/a" },
    { value: "", page: "/a" },
  ];
  const answers = GetEventStream(Answer, randomUUID());

  before(() =>
    answers.append(
      forms.map((form, at) => ({ at: new Date(START + at), form })),
    ),
  );

  it("counts their events in the group without a value", async () => {
    const rows = await answers.aggregate({
      groupBy: { value: "form.value" },
      measures: { answers: "count", last: { max: "at" } },
    });

    assert.deepEqual(
      new Map(
        rows.map(({ value, answers: count, last }) => [
          value,
          [count, Number(last) - START],
        ]),
      ),
      new Map<unknown, number[]>([
        [null, [4, 3]],
        ["a", [3, 6]],
        [0, [1, 7]],
        [false, [1, 8]],
        ["", [1, 9]],
      ]),
    );
  });

  it("gives each pair of values one row", async () => {
    const rows = await answers.aggregate({
      groupBy: { value: "form.value", page: "form.page" },
      measures: { answers: "count" },
    });

    assert.deepEqual(
      new Map(
        rows.map(({ value, page, answers: count }) => [
          JSON.stringify([value, page]),
          count,
        ]),
      ),
      new Map([
        ['[null,"/a"]', 3],
        ["[null,null]", 1],
        ['["a","/a"]', 1],
        ['["a",null]', 2],
        ['[0,"/a"]', 1],
        ['[false,"/a"]', 1],
        ['["","/a"]', 1],
      ]),
    );
    assert.equal(rows.length, 7);
  });
});
