import { defineConfig } from "tsup";

export default defineConfig([
  {
    entry: ["src/index.ts"],
    outDir: "dist",
    format: ["cjs", "esm"],
    dts: true,
    clean: true,
    sourcemap: true,
    treeshake: true,
    external: [
      "@nestjs/common",
      "@nestjs/core",
      "@nestjs/terminus",
      "nestjs-cls",
      "reflect-metadata",
      "rxjs",
    ],
  },
  {
    entry: ["src/testing/index.ts"],
    outDir: "dist/testing",
    format: ["cjs", "esm"],
    dts: true,
    sourcemap: true,
    treeshake: true,
    external: [
      "@nestjs/common",
      "@nestjs/core",
      "@nestjs/testing",
      "nestjs-cls",
      "reflect-metadata",
      "rxjs",
    ],
  },
]);
