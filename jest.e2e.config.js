/** @type {import('jest').Config} */
const config = {
  moduleFileExtensions: ["js", "json", "ts"],
  rootDir: ".",
  testRegex: "__tests__/e2e/.*\\.e2e-spec\\.ts$",
  transform: { "^.+\\.(t|j)s$": "ts-jest" },
  testEnvironment: "node",
  globalSetup: "./__tests__/e2e/setup.ts",
  globalTeardown: "./__tests__/e2e/teardown.ts",
  testTimeout: 60000,
  moduleNameMapper: {
    "^@tianjos/nestjs-sqs$": "<rootDir>/src/index.ts",
    "^@tianjos/nestjs-sqs/testing$": "<rootDir>/src/testing/index.ts",
  },
};

module.exports = config;
