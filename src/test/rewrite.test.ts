import assert from "node:assert/strict";
import {
  EventField,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
} from "@antelopejs/interface-event-store";

@RegisterEventStream("rewritten_logins", { retention: "forever" })
class Login extends ProjectEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare name: string;
}

describe("an event sent again after a rewrite", () => {
  it("does not bring back what the rewrite erased", async () => {
    const logins = GetEventStream(Login);
    const batch = [{ _id: "l1", at: new Date(), name: "Ada" }];
    await logins.append(batch);
    await logins.rewrite({
      filter: [{ field: "_id", op: "eq", value: "l1" }],
      set: { name: "" },
    });

    await logins.append([
      ...batch,
      { _id: "l2", at: new Date(), name: "Grace" },
    ]);

    const { events } = await logins.read({
      limit: 10,
      sort: { field: "_id", direction: "asc" },
    });
    assert.deepEqual(
      events.map(({ _id, name }) => [_id, name]),
      [
        ["l1", ""],
        ["l2", "Grace"],
      ],
    );
  });
});
