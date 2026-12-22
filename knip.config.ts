import { antelopeKnipConfig } from "@antelopejs/tooling-configs/knip";

export default antelopeKnipConfig({
  entry: ["src/test/**/*.test.ts", "src/test/helpers/previous-release.ts"],
  ignoreDependencies: ["@types/mocha"],
});
