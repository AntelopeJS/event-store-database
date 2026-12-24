import { mock } from "node:test";
import { Logging } from "@antelopejs/interface-core/logging";
import logs from "@antelopejs/interface-core/logging/listener";
import { Schema } from "@antelopejs/interface-database";
import { GetEventStream } from "@antelopejs/interface-event-store";

import { construct, start, stop } from "../../index";
import { auditStream } from "./audit-stream";
import { AUDIT_ROWS, WORKSPACES } from "./previous-rows";
import { testDatabase } from "./test-database";

/** What a project sees that starts while its database cannot tell that the indexes are built. */
export interface UnreadyStart {
  /** The warnings and the errors logged before `start` resolves. */
  logged: string[];
  /** The events counted after the first append. */
  counted: number;
}

const SCHEMA = "unready-start";
const START_LIMIT_MS = 120_000;
const [WORKSPACE] = WORKSPACES;

const ANSWERS = {
  failed: () => Promise.reject(new Error("the build failed")),
  unknown: () => Promise.reject(new Error("Unknown stage 'waitForIndexes'")),
  late: () => new Promise<never>(() => undefined),
};

/** How the database answers the wait for the indexes. */
export type IndexAnswer = keyof typeof ANSWERS;

async function startWith(answer: IndexAnswer): Promise<UnreadyStart> {
  const events = GetEventStream(auditStream(answer, SCHEMA), WORKSPACE);
  GetEventStream(auditStream(`${answer}_too`, SCHEMA), WORKSPACE);
  mock.method(Schema.prototype, "waitForIndexes", () => ({
    run: ANSWERS[answer],
  }));
  const logged: string[] = [];
  logs.register(({ levelId, args }) => {
    if (levelId >= Logging.Level.WARN) logged.push(args.join(" "));
  });
  construct();
  mock.timers.enable({ apis: ["setTimeout"] });
  const started = start();
  mock.timers.tick(START_LIMIT_MS - 1);
  mock.timers.reset();
  await started;
  await events.append(AUDIT_ROWS);
  const counted = await events.count();
  stop();
  return { logged, counted };
}

function isAnswer(name: string): name is IndexAnswer {
  return Object.hasOwn(ANSWERS, name);
}

async function run(answer: string): Promise<void> {
  if (!isAnswer(answer)) throw new Error(`No database answers ${answer}`);
  const { EVENT_STORE_TEST_URL: url = "" } = process.env;
  const database = await testDatabase();
  await database.connect(url);
  const outcome = await startWith(answer);
  await database.disconnect();
  process.send?.(outcome);
}

void run(process.argv[2]);
