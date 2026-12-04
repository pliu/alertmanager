import assert from "node:assert/strict";
import test from "node:test";
import { calculateEnd, formatDuration, parseDuration } from "../../ui/views/duration.js";

test("parses and formats configuration durations exactly", () => {
  const cases = [
    ["0", 0, "0s"],
    ["0s", 0, "0s"],
    ["0005ms", 5, "5ms"],
    ["1s2ms", 1_002, "1s2ms"],
    ["1m2ms", 60_002, "1m2ms"],
    ["1h30m", 5_400_000, "1h30m"],
    ["60m", 3_600_000, "1h"],
    ["1y1w1d1h1m1s1ms", 32_230_861_001, "1y1w1d1h1m1s1ms"],
  ];
  for (const [input, milliseconds, canonical] of cases) {
    assert.equal(parseDuration(input), milliseconds);
    const formatted = formatDuration(milliseconds);
    assert.equal(formatted, canonical);
    assert.equal(parseDuration(formatted), milliseconds);
  }
});

test("rejects malformed, unordered and repeated duration components", () => {
  for (const input of [
    "", "5", "00", "1m1h", "1h1h", "1ms1s", "1.5h", "-1m", "+1m", "1m 1s",
    " 1s", "1s\n", "1mss", "1H", "1µs", "０s",
  ]) {
    assert.equal(parseDuration(input), null, JSON.stringify(input));
  }
});

test("calculates the end from elapsed time, retaining milliseconds across a date boundary", () => {
  const start = Date.parse("2026-12-31T23:30:00.987Z");
  const end = calculateEnd(start, parseDuration("1h30m13ms"));
  assert.equal(new Date(end).toISOString(), "2027-01-01T01:00:01.000Z");
  assert.equal(formatDuration(end - start), "1h30m13ms");
  assert.equal(calculateEnd(start, 0), null);
  assert.equal(calculateEnd(start, null), null);
  assert.equal(calculateEnd(null, 1), null);
  assert.equal(calculateEnd(Date.parse("9999-12-31T23:59:59.999Z"), 1), null);
  assert.equal(calculateEnd(start, parseDuration("10000y")), null);
  assert.equal(calculateEnd(start, parseDuration("999999999999999999999ms")), null);
});
