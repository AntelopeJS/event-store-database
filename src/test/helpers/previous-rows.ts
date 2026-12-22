export const WORKSPACES = ["acme", "globex"] as const;

/** The two orders in which a shared schema can be defined after an upgrade. */
export const SHARED = {
  ownerFirst: { schema: "shared-owner-first", stream: "audit_owner_first" },
  storeFirst: { schema: "shared-store-first", stream: "audit_store_first" },
  refused: { schema: "shared-refused", stream: "audit_refused" },
} as const;

/** A table that another module keeps in the schemas of `SHARED`. */
export const NEIGHBOUR_TABLE = "mcp_action_proposals";

export const NEIGHBOUR_ROWS = [
  {
    _id: "p1",
    revision: "1",
    userId: "u1",
    requests: [{ path: "/contacts" }],
    createdAt: new Date("2026-03-10T10:00:00.000Z"),
  },
];

export const AUDIT_ROWS = [
  {
    _id: "0001",
    table: "contacts",
    recordId: "c1",
    action: "update",
    actionId: "contacts.rename",
    outcome: "approved",
    changedFields: ["name", "tags"],
    before: { name: "Ada", tags: ["a", null], address: { city: "Liège" } },
    after: { name: "Ada L.", tags: [], address: { city: null } },
    recordLabel: "Ada L.",
    actorId: "u1",
    actor: { kind: "user", id: "u1", name: "Ada" },
    origin: { surface: "dashboard" },
    at: new Date("2026-03-10T10:00:00.123Z"),
  },
  {
    _id: "0002",
    table: "marketing_settings",
    recordId: "settings",
    action: "create",
    changedFields: [],
    actorId: "u2",
    actor: { kind: "user", id: "u2", name: "Grace" },
    origin: { surface: "dashboard" },
    at: new Date("2026-03-11T10:00:00.000Z"),
  },
];

export const REQUEST_ROWS = [
  {
    _id: "0001",
    timestamp: new Date("2026-03-10T10:00:00.000Z"),
    method: "POST",
    uri: "/contacts/:id",
    rawPath: "/contacts/c1",
    routeId: "contacts.update",
    requestId: "r1",
    pathParams: { id: "c1" },
    query: { expand: ["owner", "tags"], page: "2" },
    requestHeaders: { accept: "application/json" },
    requestBody: '{"name":"Ada"}',
    requestBodyTruncated: true,
    requestBodySize: 90_000,
    statusCode: 500,
    responseTimeMs: 12.5,
    responseHeaders: {},
    responseBodyTruncated: false,
    responseBodyOmitted: "empty",
    redactions: { query: 0, requestBody: 1, responseBody: 0, headers: [] },
    error: { message: "boom", stack: "at contacts.ts:1" },
  },
  {
    _id: "0002",
    timestamp: new Date("2026-03-10T10:00:01.000Z"),
    method: "GET",
    uri: "/missing",
    rawPath: "/missing",
    pathParams: {},
    query: {},
    requestHeaders: {},
    requestBodyTruncated: false,
    statusCode: 404,
    responseHeaders: {},
    responseBodyTruncated: false,
    redactions: { query: 0, requestBody: 0, responseBody: 0, headers: [] },
  },
];
