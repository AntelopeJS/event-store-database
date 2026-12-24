import { mock } from "node:test";
import { Query } from "@antelopejs/interface-database";

/** Adds each row that a cursor gives to `given`, as JSON. */
function observeCursors(given: string[]): void {
  const { mock: observed } = mock.method(
    Query.prototype,
    "cursor",
    async function* observing(this: Query<object[]>) {
      observed.restore();
      const rows = this.cursor();
      observeCursors(given);
      for await (const row of rows) {
        given.push(JSON.stringify(row));
        yield row;
      }
    },
  );
}

/** What the queries give while `work` runs, as JSON. */
export async function givenDuring(work: () => Promise<void>): Promise<string> {
  const given: string[] = [];
  observeCursors(given);
  const runs = mock.method(Query.prototype, "run").mock;
  await work();
  for (const { result } of runs.calls) {
    given.push(JSON.stringify(await result));
  }
  return given.join("\n");
}
