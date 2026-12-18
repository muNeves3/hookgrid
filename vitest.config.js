import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: [
      "modules/*/test/**/*.test.ts",
      "apps/*/test/**/*.test.ts",
      "tests/unit/**/*.test.ts",
    ],
    environment: "node",
    clearMocks: true,
    restoreMocks: true,
  },
});