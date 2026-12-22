import {
  EventField,
  Filterable,
  GetEventRollup,
  GetEventStream,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

@RegisterEventStream("sign_ins", {
  retention: { days: 20 },
  storedIn: { schema: "sign-ins" },
})
class SignIn extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare member: string;
  @EventField("number") declare ms?: number;
}

const MemberDays = RegisterEventRollup(SignIn, "member_days", {
  every: "day",
  groupBy: { member: "member" },
  figures: { signIns: "count", averageMs: { avg: "ms" } },
  retention: { days: 395 },
});

export const signInsOf = (workspace: string) =>
  GetEventStream(SignIn, workspace);

/** The figures of each day and member, as `<start> <member>: <sign-ins>, <average>`. */
export async function memberDaysOf(workspace: string): Promise<string[]> {
  const rows = await GetEventRollup(MemberDays, workspace).read();
  return rows.map(
    ({ start, member, signIns, averageMs }) =>
      `${start.toISOString().slice(0, 10)} ${member}: ${signIns}, ${averageMs}`,
  );
}
