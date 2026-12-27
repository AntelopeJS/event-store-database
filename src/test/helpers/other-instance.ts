import { once } from "node:events";
import { WriteObservers } from "@antelopejs/interface-database";
import { ApplyEventRetention } from "@antelopejs/interface-event-store";

import { construct } from "../../index";
import { DIED_ON_WRITE, signInsOf } from "./sign-ins";
import { testDatabase } from "./test-database";

async function runInstance({
  EVENT_STORE_TEST_URL: url = "",
  WORKSPACE: workspace = "",
  MEMBER: member,
  SIGNED_IN_AT: signedInAt = "",
  LAST_WRITE: lastWrite,
}: NodeJS.ProcessEnv): Promise<void> {
  const database = await testDatabase();
  await database.connect(url);
  construct();
  await signInsOf(workspace).count();
  WriteObservers.register(({ table, operation }) => {
    if (`${table} ${operation}` === lastWrite) {
      process.exit(DIED_ON_WRITE);
    }
  });
  process.send?.("ready");
  await once(process, "message");
  if (member) {
    await signInsOf(workspace).append([{ at: new Date(signedInAt), member }]);
  }
  await ApplyEventRetention();
  await database.disconnect();
}

void runInstance(process.env);
