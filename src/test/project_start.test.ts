import assert from "node:assert/strict";
import { fork } from "node:child_process";
import path from "node:path";

import type { StartedInstance } from "./helpers/started-instance";

const STARTED_INSTANCE = path.resolve("dist/test/helpers/started-instance.js");
const NEW_INDEXES = ["table_at", "recordId_at", "action_at"];

describe("the start of a project that holds events of the previous release", () => {
  let started: StartedInstance;

  before(async () => {
    started = await new Promise((resolve, reject) => {
      const child = fork(STARTED_INSTANCE);
      child.once("message", (answer: StartedInstance) => {
        resolve(answer);
      });
      child.once("error", reject);
      child.once("exit", (code) => {
        reject(new Error(`The instance ended with ${code} and no answer`));
      });
    });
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
