import {
  EventField,
  Filterable,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

/** Declares, as a stream, a table that DMS wrote as its audit trail. */
export function auditStream(name: string, schema: string) {
  class AuditEvent extends WorkspaceEvent {
    @Filterable() @EventField("string") declare table: string;
    @Filterable() @EventField("string") declare recordId: string;
    @Filterable() @EventField("string") declare action: string;
    @EventField("string") declare actionId?: string;
    @EventField("string") declare outcome?: string;
    @EventField("json") declare changedFields: string[];
    @EventField("json") declare before?: unknown;
    @EventField("json") declare after?: unknown;
    @EventField("json") declare valueKinds?: unknown;
    @EventField("json") declare recordLabel?: unknown;
    @Filterable() @EventField("string") declare actorId: string;
    @Filterable() @EventField("json") declare actor: unknown;
    @EventField("json") declare origin: unknown;
    @EventField("json") declare page?: unknown;
    @TimeField() declare at: Date;
  }
  RegisterEventStream(name, {
    retention: "forever",
    storedIn: { schema },
    indexes: [["table", "recordId"]],
  })(AuditEvent);
  return AuditEvent;
}
