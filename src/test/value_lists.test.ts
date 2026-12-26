import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import {
  type EventCondition,
  EventField,
  type EventPath,
  type EventScalar,
  Filterable,
  GetEventStream,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

const AT = new Date("2026-03-19T10:00:00.000Z");
const LATER = new Date("2026-03-19T11:30:00.500Z");
const MORE_THAN_A_QUERY_TAKES_PARAMETERS = 70_000;

@RegisterEventStream("listed_calls", { retention: "forever" })
class ListedCall extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare uri?: string;
  @Filterable() @EventField("number") declare status?: number;
  @Filterable() @EventField("boolean") declare cached?: boolean;
  @Filterable() @EventField("date") declare expiresAt?: Date;
  @Filterable() @EventField("json") declare caller?: unknown;
}

type CallPath = EventPath<ListedCall>;

describe("a condition on a list of values", () => {
  let workspace: string;

  beforeEach(() => {
    workspace = randomUUID();
  });

  const calls = () => GetEventStream(ListedCall, workspace);

  const matching = async (filter: EventCondition<CallPath>[]) => {
    const { events } = await calls().read({
      limit: 10,
      sort: { direction: "asc" },
      filter,
    });
    return events.map(({ _id }) => _id.slice(workspace.length));
  };

  const append = (...events: Partial<ListedCall>[]) =>
    calls().append(
      events.map((event, index) => ({
        at: AT,
        ...event,
        _id: `${workspace}${index}`,
      })),
    );

  it("takes more values than a query takes parameters, beside other conditions", async () => {
    await append(
      { uri: "/first", status: 200 },
      { uri: "/last", status: 200 },
      { uri: "/last", status: 500 },
      { uri: "/other", status: 200 },
      { status: 200 },
    );
    const value = Array.from(
      { length: MORE_THAN_A_QUERY_TAKES_PARAMETERS },
      (_, index) => `/unused/${index}`,
    );
    const listed: EventCondition<CallPath> = {
      field: "uri",
      op: "in",
      value: ["/first", ...value, "/last"],
    };

    const found = await matching([
      {
        any: [
          { all: [{ field: "status", op: "eq", value: 200 }, listed] },
          { field: "status", op: "eq", value: 404 },
        ],
      },
    ]);

    assert.deepEqual(found, ["0", "1"]);
  });

  const lists: [field: CallPath, value: EventScalar[], found: string[]][] = [
    ["uri", ["$a.b", "A", "1"], ["0"]],
    ["status", [200, 20.5], ["0", "1"]],
    ["cached", [false], ["1"]],
    ["expiresAt", [LATER], ["1"]],
    ["caller.id", ["1", true], ["0"]],
    ["caller.id", [1, "true"], ["1"]],
  ];

  for (const [field, value, expected] of lists) {
    it(`finds ${JSON.stringify(value)} in ${field}, by type and case`, async () => {
      await append(
        {
          uri: "$a.b",
          status: 200,
          cached: true,
          expiresAt: AT,
          caller: { id: "1" },
        },
        {
          uri: "a",
          status: 20.5,
          cached: false,
          expiresAt: LATER,
          caller: { id: 1 },
        },
        { caller: { id: null } },
        { caller: { id: ["1", 1] } },
        {},
      );

      assert.deepEqual(await matching([{ field, op: "in", value }]), expected);
    });
  }
});
