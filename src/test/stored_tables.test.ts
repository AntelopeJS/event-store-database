import assert from "node:assert/strict";
import {
  EventField,
  Filterable,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
} from "@antelopejs/interface-event-store";

import { auditStream } from "./helpers/audit-stream";
import { AUDIT_ROWS, REQUEST_ROWS, WORKSPACES } from "./helpers/previous-rows";

@RegisterEventStream("request_log", {
  retention: "forever",
  storedIn: { schema: "dms-api" },
})
class RequestLog extends ProjectEvent {
  @TimeField() declare timestamp: Date;
  @Filterable() @EventField("string") declare method: string;
  @Filterable() @EventField("string") declare uri: string;
  @EventField("string") declare rawPath: string;
  @Filterable() @EventField("string") declare routeId?: string;
  @EventField("string") declare routeMethod?: string;
  @EventField("string") declare source?: string;
  @Filterable() @EventField("string") declare requestId?: string;
  @EventField("json") declare pathParams: unknown;
  @EventField("json") declare query: unknown;
  @EventField("json") declare requestHeaders: unknown;
  @EventField("string") declare requestBody?: string;
  @Filterable()
  @EventField("boolean")
  declare requestBodyTruncated: boolean;
  @EventField("string") declare requestBodyOmitted?: string;
  @EventField("number") declare requestBodySize?: number;
  @Filterable() @EventField("number") declare statusCode: number;
  @Filterable() @EventField("number") declare responseTimeMs?: number;
  @EventField("json") declare responseHeaders: unknown;
  @EventField("string") declare responseBody?: string;
  @EventField("boolean") declare responseBodyTruncated: boolean;
  @EventField("string") declare responseBodyOmitted?: string;
  @EventField("number") declare responseBodySize?: number;
  @EventField("json") declare redactions: unknown;
  @EventField("json") declare error?: unknown;
  @EventField("string") declare ip?: string;
  @EventField("string") declare userAgent?: string;
}

const OLDEST_FIRST = { limit: 10, sort: { direction: "asc" } } as const;

describe("tables written before the event store", () => {
  it("reads the audit trail of each workspace unchanged", async () => {
    const AuditEvent = auditStream("audit_events", "dms-tenant");
    for (const workspace of WORKSPACES) {
      const { events } = await GetEventStream(AuditEvent, workspace).read(
        OLDEST_FIRST,
      );
      assert.deepEqual(
        events,
        AUDIT_ROWS.map((row) => ({ ...row, _id: `${workspace}-${row._id}` })),
      );
    }
  });

  it("reads the project-wide request log unchanged, its booleans included", async () => {
    const requests = GetEventStream(RequestLog);

    const { events } = await requests.read(OLDEST_FIRST);

    assert.deepEqual(events, REQUEST_ROWS);
    assert.equal(
      await requests.count({
        filter: [{ field: "requestBodyTruncated", op: "eq", value: true }],
      }),
      1,
    );
  });
});
