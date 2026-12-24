import { hangLimits } from "../../tooling/repository/scripts/test-limits.mjs";
import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    ...hangLimits,
    environment: "node",
    include: ["test/**/*.test.{ts,mjs}"],
    exclude: ["**/node_modules/**"],
  },
});
