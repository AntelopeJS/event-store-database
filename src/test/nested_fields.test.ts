import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mock } from "node:test";
import {
  EventField,
  Filterable,
  GetEventStream,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

import { givenDuring } from "./helpers/given-rows";

const AT = new Date("2026-03-19T10:00:00.000Z");
const STACK = "at the_whole_stack";

@RegisterEventStream("nested_failures", { retention: "forever" })
class Failure extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare page: string;
  @EventField("json") declare error: unknown;
  @EventField("date") declare seenAt?: Date;
}

const FIELDS = ["page", "seenAt", "error.message", "error.cause.code"] as const;

describe("a read of some fields nested in a json field", () => {
  let workspace: string;

  beforeEach(() => {
    workspace = randomUUID();
  });

  afterEach(() => {
    mock.restoreAll();
  });

  const failures = () => GetEventStream(Failure, workspace);

  const reads: [what: string, read: () => Promise<object[]>][] = [
    [
      "a page",
      async () => (await failures().read({ limit: 9, fields: FIELDS })).events,
    ],
    [
      "the newest events of a value",
      async () => {
        const [{ events }] = await failures().readNewestOfEach({
          field: "page",
          values: ["/a"],
          limit: 9,
          fields: FIELDS,
        });
        return events;
      },
    ],
  ];

  for (const [what, read] of reads) {
    it(`takes only them out of the database for ${what}`, async () => {
      await failures().append([
        {
          _id: workspace,
          at: AT,
          page: "/a",
          seenAt: AT,
          error: {
            message: "refused",
            stack: STACK,
            cause: { code: 7, stack: STACK },
          },
        },
      ]);

      let events: object[] = [];
      const given = await givenDuring(async () => {
        events = await read();
      });

      assert.deepEqual(events, [
        {
          _id: workspace,
          at: AT,
          page: "/a",
          seenAt: AT,
          error: { message: "refused", cause: { code: 7 } },
        },
      ]);
      assert.ok(given.includes("refused"));
      assert.ok(!given.includes(STACK));
    });
  }

  it("leaves out what holds nothing under their keys", async () => {
    const errors = [
      { message: null, cause: "a text" },
      [{ message: "in a list" }],
      "a text",
      7,
      { cause: { code: null } },
      { cause: [{ code: 1 }] },
      { message: { text: "kept whole" } },
      { message: ["kept", null] },
      { message: false, cause: { code: 0 } },
    ];
    await failures().append(
      errors.map((error, index) => ({
        _id: `${workspace} ${index}`,
        at: AT,
        page: "/a",
        error,
      })),
    );

    const { events } = await failures().read({
      limit: errors.length,
      sort: { direction: "asc" },
      fields: ["error.message", "error.cause.code"],
    });

    assert.deepEqual(
      events.map(({ error }) => error),
      [
        ...Array.from({ length: 6 }, () => undefined),
        { message: { text: "kept whole" } },
        { message: ["kept", null] },
        { message: false, cause: { code: 0 } },
      ],
    );
  });

  it("reads an element of a list by its index", async () => {
    await failures().append([
      {
        _id: workspace,
        at: AT,
        page: "/a",
        error: { frames: [{ line: 4 }, 5] },
      },
    ]);

    const { events } = await failures().read({
      limit: 1,
      fields: ["error.frames.0.line"],
    });

    assert.deepEqual(events, [
      { _id: workspace, at: AT, error: { frames: { 0: { line: 4 } } } },
    ]);
  });
});
