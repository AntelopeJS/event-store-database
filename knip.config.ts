import { antelopeKnipConfig } from "@antelopejs/tooling-configs/knip";

/** `ajs module test` runs the compiled suites, which nothing imports. */
export default antelopeKnipConfig({
  entry: ["src/test/**/*.test.ts", "src/test/helpers/previous-release.ts"],
  ignoreDependencies: ["@types/mocha"],
});
