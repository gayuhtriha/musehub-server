import path from "node:path";
import { defineWorkersConfig } from "@cloudflare/vitest-pool-workers/config";

export default defineWorkersConfig({
  resolve: {
    alias: {
      "@musehub/protocol": path.resolve(__dirname, "packages/protocol/src/index.ts"),
    },
  },
  test: {
    fileParallelism: false,
    setupFiles: ["./test/setup.ts"],
    // Suite penuh berisi puluhan request DO per test; beri ruang untuk Test 30 yang
    // pada mesin lambat dapat melewati batas default 5 detik.
    testTimeout: 30000,
    poolOptions: {
      workers: {
        singleWorker: true,
        wrangler: { configPath: "./wrangler.test.toml" },
        miniflare: {
          bindings: {
            ARTIFACT_STORAGE_MODE: "phase0_do",
            MEMORY_SEARCH_MODE: "fts5",
            VECTORIZE_INDEX_READY: "false",
            MUSEHUB_BOOTSTRAP_TOKEN: "test-bootstrap-token-32chars-minimum",
            MUSEHUB_ARTIFACT_SIGNING_SECRET: "test-artifact-signing-secret-32chars-min",
            MUSEHUB_ARTIFACT_SIGNING_SECRET_PREV: "prev-artifact-signing-secret-32chars-min",
          },
        },
      },
    },
  },
});
