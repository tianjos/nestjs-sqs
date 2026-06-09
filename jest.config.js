/** @type {import('jest').Config} */
const config = {
  moduleFileExtensions: ["js", "json", "ts"],
  rootDir: ".",
  testRegex: "__tests__/(unit|integration)/.*\\.spec\\.ts$",
  transform: {
    "^.+\\.(t|j)s$": ["ts-jest", { tsconfig: "tsconfig.test.json" }],
  },
  setupFiles: ["./__tests__/setup.ts"],
  collectCoverageFrom: ["src/**/*.ts", "!src/testing/**"],
  coverageDirectory: "coverage",
  testEnvironment: "node",
  moduleNameMapper: {
    "^p-limit$": "<rootDir>/__tests__/__mocks__/p-limit.cjs",
    "^@tianjos/nestjs-sqs$": "<rootDir>/src/index.ts",
    "^@tianjos/nestjs-sqs/testing$": "<rootDir>/src/testing/index.ts",
  },
};

module.exports = config;
