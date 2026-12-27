import assert from "node:assert/strict";
import { Schema } from "@antelopejs/interface-database";
import {
  EventField,
  Filterable,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
} from "@antelopejs/interface-event-store";

const STREAM = "alike_index_names";

@RegisterEventStream(STREAM, {
  retention: "forever",
  storedIn: { schema: STREAM },
  indexes: [
    ["at", "id"],
    ["team", "user_id"],
    ["team_user", "id"],
    ["id", "at"],
  ],
})
class Visit extends ProjectEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare id: string;
  @Filterable() @EventField("string") declare team: string;
  @Filterable() @EventField("string") declare user_id: string;
  @Filterable() @EventField("string") declare team_user: string;
}

describe("groups of fields whose names join alike", () => {
  it("each have an index, which no other one replaces or repeats", async () => {
    await GetEventStream(Visit).count();

    const table = Schema.list().get(STREAM)?.definition[STREAM];
    const indexed = Object.entries(table?.indexes ?? {}).map(
      ([name, { fields = [name] }]) => fields.join(" "),
    );
    assert.deepEqual(indexed.sort(), [
      "at",
      "at _id",
      "at id",
      "id at",
      "team at",
      "team user_id",
      "team_user at",
      "team_user id",
      "user_id at",
    ]);
  });
});
