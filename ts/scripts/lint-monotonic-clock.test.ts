import assert from "node:assert/strict";
import { dirname, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  checkMonotonicClockSource,
  findMonotonicClockViolations,
  formatMonotonicClockViolations,
} from "./lint-monotonic-clock.ts";

const TS_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");

test("production packages use a monotonic clock for durations and deadlines", async () => {
  const violations = await findMonotonicClockViolations(TS_ROOT);
  assert.deepEqual(violations, [], formatMonotonicClockViolations(violations));
});

test("catches direct and variable-bound Date.now() duration and deadline arithmetic", () => {
  const sample = [
    "export function settlementWait(timeoutMs: number) {",
    "  const started = Date.now();",
    "  const deadline: number = Date.now() + timeoutMs;",
    "  if (Date.now() - started > 50) return deadline - Date.now();",
    "  return 0;",
    "}",
  ].join("\n");

  const violations = checkMonotonicClockSource("sample.ts", sample);
  assert.ok(violations.length >= 3, `expected at least 3 violations, got ${violations.length}`);
  assert.ok(violations.some((v) => v.line === 3));
  assert.ok(violations.some((v) => v.line === 4));
  const formatted = formatMonotonicClockViolations(violations);
  assert.match(formatted, /performance\.now\(\)/);
});

test("catches wall-clock deadline loops like pre-34665a7 postgres-store and pre-7bb1503 admission", () => {
  const sample = [
    "export function waitUntil(timeoutMs: number) {",
    "  const deadline = Date.now() + timeoutMs;",
    "  const now = Date.now();",
    "  return Math.max(0, deadline - now);",
    "}",
  ].join("\n");

  const violations = checkMonotonicClockSource("wait.ts", sample);
  assert.ok(violations.some((v) => v.line === 2));
  assert.ok(violations.some((v) => v.line === 4 && v.detail.includes("`now`")));
});

test("allows Unix epoch timestamps, persisted-ISO age, default params, and block shadowing", () => {
  const sample = [
    "export function wallClockUses(fetchedAt: string, windowMs: number, exp: number, nowMs = Date.now()) {",
    "  const startedWall = Date.now();",
    "  const age = Date.now() - Date.parse(fetchedAt);",
    "  const bucket = Math.floor(Date.now() / windowMs);",
    "  const expired = exp * 1000 <= Date.now();",
    "  const span = { startMs: startedWall, endMs: Date.now(), nowMs, age, bucket, expired };",
    "  // Date.now() - started in a comment is ignored",
    "  const note = 'Date.now() + 1000';",
    "  return { span, note };",
    "}",
    "export function monotonicUses(started: number) {",
    "  const startedWall = performance.now();",
    "  return startedWall - started;",
    "}",
  ].join("\n");

  const violations = checkMonotonicClockSource("wall.ts", sample);
  assert.deepEqual(violations, []);
});
