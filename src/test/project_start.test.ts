import assert from "node:assert/strict";
import { fork } from "node:child_process";
import path from "node:path";

import { AUDIT_ROWS } from "./helpers/previous-rows";
import type { StartedInstance } from "./helpers/started-instance";
import { TEST_DATABASE } from "./helpers/test-database";
import type { IndexAnswer, UnreadyStart } from "./helpers/unready-start";

const NEW_INDEXES = ["table_at", "recordId_at", "action_at"];
const LONGEST_RUN_MS = 20_000;

function answerOf<Answer>(helper: string, ...args: string[]): Promise<Answer> {
  return new Promise((resolve, reject) => {
    const file = path.resolve(`dist/test/helpers/${helper}.js`);
    const child = fork(file, args, { timeout: LONGEST_RUN_MS });
    child.once("message", (answer: Answer) => {
      resolve(answer);
    });
    child.once("error", reject);
    child.once("exit", (code) => {
      reject(new Error(`The instance ended with ${code} and no answer`));
    });
  });
}

describe("the start of a project that holds events of the previous release", () => {
  let started: StartedInstance;

  before(async () => {
    started = await answerOf<StartedInstance>("started-instance");
  });

  it("builds the indexes of a declared stream, which its first append leaves alone", () => {
    const missing = NEW_INDEXES.filter(
      (name) => !started.onceStarted.some((line) => line.includes(name)),
    );
    assert.deepEqual(missing, []);
    assert.deepEqual(started.onceAppended, started.onceStarted);
  });

  it("defines the table again when a module that starts later defines the schema without it", () => {
    assert.equal(started.isDefinedAgain, true);
  });

  it("takes a stream declared after it", () => {
    assert.equal(started.declaredLater, 1);
  });
});

describe("the start of a project whose database cannot tell that the indexes are built", () => {
  const reasons: [title: string, answer: IndexAnswer, reason: RegExp][] = [
    ["a build fails", "failed", /the build failed$/],
    [
      "its module does not know the call",
      "unknown",
      /Unknown stage 'waitForIndexes'$/,
    ],
    [
      "a build outlasts the time a module has to start",
      "late",
      /no answer \d+ s into the start$/,
    ],
  ];

  for (const [title, answer, reason] of reasons) {
    it(`ends, with the reason in one line of the log, when ${title}`, async () => {
      const { logged, counted } = await answerOf<UnreadyStart>(
        "unready-start",
        answer,
      );
      assert.equal(logged.length, 1, logged.join("\n"));
      assert.match(logged[0], /schema unready-start /);
      assert.match(logged[0], reason);
      assert.equal(counted, AUDIT_ROWS.length);
    });
  }
});

describe("the start of a project that has just lost its database", () => {
  it("leaves streams that work once the database is back", async function () {
    if (TEST_DATABASE !== "postgres") this.skip();

    assert.equal(await answerOf<number>("lost-connection"), AUDIT_ROWS.length);
  });
});
