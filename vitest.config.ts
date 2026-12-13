import { defineConfig, mergeConfig } from "vitest/config"
import viteConfig from "./vite.config.js"

const nonInteractive = Boolean(process.env.CI || process.env.HERDR_ENV)

export default mergeConfig(
  viteConfig,
  defineConfig({
    test: {
      environment: "node",
      include: ["tests/**/*.test.ts"],
      exclude: ["node_modules", "dist", "coverage", "docs"],
      clearMocks: true,
      restoreMocks: true,
      passWithNoTests: false,
      ...(nonInteractive ? { reporters: [["default", { isTTY: false }]] } : {}),
      env: {
        TZ: "UTC",
        LOG_LEVEL: "fatal",
      },
      coverage: {
        provider: "v8",
        include: ["src/**/*.ts"],
        exclude: ["**/*.config.*", "**/*.d.ts", "**/*.gen.ts", "**/tests/**", "**/*.{test,spec}.*"],
        reporter: ["text", "json-summary", "lcov"],
        reportsDirectory: "coverage",
        thresholds: {
          lines: 85,
          statements: 85,
          functions: 85,
          branches: 80,
        },
      },
    },
  })
)
