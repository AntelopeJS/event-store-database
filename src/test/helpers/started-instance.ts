import { setTimeout as sleep } from "node:timers/promises";
import { Schema } from "@antelopejs/interface-database";
import { GetEventStream } from "@antelopejs/interface-event-store";
import { Events } from "@antelopejs/interface-core/modules";

import { construct, start, stop } from "../../index";
import { auditStream } from "./audit-stream";
import { listingOf, neighbourTables } from "./database";
import { AUDIT_ROWS, SHARED, WORKSPACES } from "./previous-rows";
import { testDatabase } from "./test-database";

/** What a project sees that upgrades with events of the previous release. */
export interface StartedInstance {
  /** The columns and the usable indexes of the schema when `start` resolves. */
  onceStarted: string[];
  /** The same ones after the first append to the declared stream. */
  onceAppended: string[];
  /** Whether the table is defined without a call on the stream, after a module defined the schema without it. */
  isDefinedAgain: boolean;
  /** The events counted in a stream declared after the start. */
  declaredLater: number;
}

const { schema, stream } = SHARED.started;
const LATER_STREAM = "audit_later";
const [WORKSPACE] = WORKSPACES;
const [EVENT] = AUDIT_ROWS;

async function definesStream(): Promise<boolean> {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if (Object.hasOwn(Schema.list().get(schema)?.definition ?? {}, stream)) {
      return true;
    }
    await sleep(20);
  }
  return false;
}

async function startInstance(url: string): Promise<StartedInstance> {
  const database = await testDatabase();
  await database.connect(url);
  const events = GetEventStream(auditStream(stream, schema), WORKSPACE);
  construct();
  await start();
  const onceStarted = await database.listingNow(url, schema);
  await events.append([{ ...EVENT, _id: "0003" }]);
  const onceAppended = await listingOf(schema);

  new Schema(schema, await neighbourTables());
  Events.ModulesStarted.emit();
  const isDefinedAgain = await definesStream();

  const later = GetEventStream(auditStream(LATER_STREAM, schema), WORKSPACE);
  await later.append([EVENT]);
  const declaredLater = await later.count();

  stop();
  await database.disconnect();
  return { onceStarted, onceAppended, isDefinedAgain, declaredLater };
}

const { EVENT_STORE_TEST_URL: url = "" } = process.env;
void startInstance(url).then((started) => process.send?.(started));
