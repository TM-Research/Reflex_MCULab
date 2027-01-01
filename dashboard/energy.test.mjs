import assert from "node:assert/strict";
import { integrate, traceCSV } from "./energy.mjs";
const old = [
  [2, 3, 6, 50],
  [4, 3, 12, 52],
];
assert.deepEqual(integrate(old, 2), {
  mA: 3,
  mW: 9,
  mJ: 9,
  seconds: 1,
  state: "Unknown",
});
const varying = [
  [2, 3, 6, 50, 0.25, "IN5"],
  [4, 3, 12, 52, 0.75, "IN8"],
];
assert.deepEqual(integrate(varying, 2), {
  mA: 3.5,
  mW: 10.5,
  mJ: 10.5,
  seconds: 1,
  state: "Relay changes",
});
const unknown = [...old, [1, null, null, 53]];
assert.equal(integrate(unknown, 2).mJ, null);
assert.equal(integrate(unknown, 2).mW, null);
assert.equal(integrate([], 2), null);
assert.equal(integrate([[3, 3, 9, 1, 0]], 2), null);
assert.equal(
  traceCSV(varying, 2, "Simulation").split("\n").at(-1),
  "0.25,4,3,12,52,0.75,IN8,10.5,Simulation,3.5,10.5,10.5",
);
assert.equal(
  traceCSV(unknown, 2, "Hardware").split("\n").at(-1).split(",").at(-1),
  "",
);
