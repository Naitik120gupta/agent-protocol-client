import { test } from "node:test";
import assert from "node:assert/strict";
import { ReorderBuffer } from "../src/reorder.ts";
import { backoffMs, shouldAnswerPing } from "../src/policy.ts";

const m = (seq: number) => ({ seq });
const seqs = (xs: { seq: number }[]) => xs.map((x) => x.seq);

test("empty buffer: nothing processed, nothing missing", () => {
  const b = new ReorderBuffer();
  assert.equal(b.processed, 0);
  assert.deepEqual(b.missing(), []);
  assert.equal(b.held, 0);
});

test("single element in order is released at once", () => {
  const b = new ReorderBuffer();
  assert.deepEqual(seqs(b.push(m(1))), [1]);
  assert.equal(b.processed, 1);
});

test("single early element is held and the gap is reported", () => {
  const b = new ReorderBuffer();
  assert.deepEqual(b.push(m(3)), []);
  assert.deepEqual(b.missing(), [1, 2]);
});

test("duplicates are dropped whether held or already processed", () => {
  const b = new ReorderBuffer();
  b.push(m(1));
  assert.deepEqual(b.push(m(1)), []);
  b.push(m(3));
  assert.deepEqual(b.push(m(3)), []);
  assert.deepEqual(seqs(b.push(m(2))), [2, 3]);
});

test("fully reversed sequence is released in order on the last arrival", () => {
  const b = new ReorderBuffer();
  for (let s = 10; s >= 2; s--) assert.deepEqual(b.push(m(s)), []);
  assert.deepEqual(seqs(b.push(m(1))), [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
  assert.equal(b.held, 0);
});

test("a RESUME replay that overlaps processed events only adds the new ones", () => {
  const b = new ReorderBuffer();
  for (let s = 1; s <= 5; s++) b.push(m(s));
  const out = [3, 4, 5, 6, 7].flatMap((s) => b.push(m(s)));
  assert.deepEqual(seqs(out), [6, 7]);
});

test("reset starts a new seq space (the server restarts seq per USER_MESSAGE)", () => {
  const b = new ReorderBuffer();
  for (let s = 1; s <= 40; s++) b.push(m(s));
  b.reset();
  assert.deepEqual(seqs(b.push(m(1))), [1]); // without reset this would be dropped as a duplicate
});

test("random shuffles with duplicates always come out as 1..n exactly once", () => {
  for (let trial = 0; trial < 200; trial++) {
    const n = 1 + Math.floor(Math.random() * 60);
    const input = Array.from({ length: n }, (_, i) => i + 1).flatMap((s) => (Math.random() < 0.2 ? [s, s] : [s]));
    for (let i = input.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      [input[i], input[j]] = [input[j]!, input[i]!];
    }
    const b = new ReorderBuffer();
    const out = input.flatMap((s) => b.push(m(s)));
    assert.deepEqual(seqs(out), Array.from({ length: n }, (_, i) => i + 1));
  }
});

test("backoff is 500ms, 1s, 2s, 4s, 8s then capped at 10s", () => {
  assert.deepEqual([0, 1, 2, 3, 4, 5, 9].map(backoffMs), [500, 1000, 2000, 4000, 8000, 10000, 10000]);
});

test("PINGs inside the replay window are not answered", () => {
  assert.equal(shouldAnswerPing(10), false);
  assert.equal(shouldAnswerPing(2_000), true);
});
