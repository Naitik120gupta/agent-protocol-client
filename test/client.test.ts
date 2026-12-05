import { test } from "node:test";
import assert from "node:assert/strict";
import { AgentClient, type SocketLike } from "../src/client.ts";
import type { ServerMessage } from "../src/protocol.ts";

// A fake socket and a fake clock, so connection drops and timers are deterministic.
class FakeSocket implements SocketLike {
  onopen: (() => void) | null = null;
  onmessage: ((data: string) => void) | null = null;
  onclose: (() => void) | null = null;
  outbox: string[] = [];
  send(data: string): void { this.outbox.push(data); }
  close(): void { this.onclose?.(); }
  deliver(message: ServerMessage | string): void {
    this.onmessage?.(typeof message === "string" ? message : JSON.stringify(message));
  }
}

function harness() {
  let clock = 10_000;
  const timers: { at: number; fn: () => void; id: number }[] = [];
  let nextId = 1;
  const sockets: FakeSocket[] = [];
  const events: ServerMessage[] = [];
  const truncated: { streamId: string; calls: string[] }[] = [];
  const client = new AgentClient({
    openSocket: () => { const s = new FakeSocket(); sockets.push(s); return s; },
    hooks: { onEvent: (e) => events.push(e), onTruncated: (streamId, calls) => truncated.push({ streamId, calls }) },
    now: () => clock,
    setTimer: (fn, ms) => { const id = nextId++; timers.push({ at: clock + ms, fn, id }); return id; },
    clearTimer: (h) => { const i = timers.findIndex((t) => t.id === h); if (i >= 0) timers.splice(i, 1); },
  });
  const advance = (ms: number) => {
    const until = clock + ms;
    for (;;) {
      timers.sort((a, b) => a.at - b.at);
      const t = timers[0];
      if (!t || t.at > until) break;
      timers.shift();
      clock = t.at;
      t.fn();
    }
    clock = until;
  };
  const socket = () => sockets[sockets.length - 1]!;
  const openLatest = () => { advance(0); socket().onopen?.(); };
  return { client, sockets, socket, openLatest, advance, events, truncated };
}

const tok = (seq: number, text: string, stream_id = "s1"): ServerMessage => ({ type: "TOKEN", seq, text, stream_id });
const text = (events: ServerMessage[]) => events.map((e) => (e.type === "TOKEN" ? e.text : "")).join("");

test("shuffled and duplicated frames render the exact text once", () => {
  const h = harness();
  h.client.connect(); h.openLatest(); h.advance(2_000);
  h.client.ask("hi");
  const words = ["Based ", "on ", "the ", "Q3 ", "report"];
  for (const seq of [3, 1, 1, 5, 2, 4, 4]) h.socket().deliver(tok(seq, words[seq - 1]!));
  assert.equal(text(h.events), "Based on the Q3 report");
});

test("PING is answered on arrival even when it sits behind a gap, and an empty challenge is echoed", () => {
  const h = harness();
  h.client.connect(); h.openLatest(); h.advance(2_000);
  h.client.ask("hi");
  h.socket().deliver(tok(2, "b")); // seq 1 is being held by the chaos layer
  h.socket().deliver({ type: "PING", seq: 3, challenge: "" });
  const pongs = h.client.sent.filter((m) => m.type === "PONG");
  assert.deepEqual(pongs, [{ type: "PONG", echo: "" }]);
  assert.equal(h.events.length, 0); // nothing rendered yet: still waiting for seq 1
});

test("malformed frames are ignored without crashing", () => {
  const h = harness();
  h.client.connect(); h.openLatest();
  h.client.ask("hi");
  for (const junk of ["not json", "null", '{"type":"TOKEN"}', '{"type":"NOPE","seq":1}']) h.socket().deliver(junk);
  h.socket().deliver(tok(1, "ok"));
  assert.equal(text(h.events), "ok");
});

test("after a drop: backoff, RESUME first with the processed seq, replay overlap deduped", () => {
  const h = harness();
  h.client.connect(); h.openLatest(); h.advance(2_000);
  h.client.ask("hi");
  h.socket().deliver(tok(1, "a"));
  h.socket().deliver(tok(2, "b"));
  h.socket().deliver(tok(4, "d")); // received but not processed: seq 3 is missing
  h.socket().close();
  assert.equal(h.client.connectionState, "reconnecting");
  assert.equal(h.sockets.length, 1);
  h.advance(499);
  assert.equal(h.sockets.length, 1); // first retry waits 500 ms
  h.advance(1);
  h.socket().onopen?.();
  assert.deepEqual(JSON.parse(h.socket().outbox[0]!), { type: "RESUME", last_seq: 2 });
  for (const seq of [3, 4]) h.socket().deliver(tok(seq, seq === 3 ? "c" : "d")); // server replays from 3
  h.socket().deliver({ type: "STREAM_END", seq: 5, stream_id: "s1" });
  assert.equal(text(h.events), "abcd");
});

test("replayed PINGs right after RESUME are not answered", () => {
  const h = harness();
  h.client.connect(); h.openLatest(); h.advance(2_000);
  h.client.ask("hi");
  h.socket().deliver(tok(1, "a"));
  h.socket().close(); h.advance(500); h.socket().onopen?.();
  h.socket().deliver({ type: "PING", seq: 2, challenge: "stale" });
  assert.equal(h.client.sent.filter((m) => m.type === "PONG").length, 0);
});

test("TOOL_ACK once per call, never re-sent on replay; a drop mid-call ends as truncated + interrupted", () => {
  const h = harness();
  h.client.connect(); h.openLatest(); h.advance(2_000);
  h.client.ask("hi");
  h.socket().deliver(tok(1, "revenue grew "));
  const call: ServerMessage = { type: "TOOL_CALL", seq: 2, call_id: "tc_1", tool_name: "lookup", args: {}, stream_id: "s1" };
  h.socket().deliver(call);
  h.socket().close(); h.advance(500); h.socket().onopen?.();
  h.socket().deliver(call); // replay of an already-processed call
  assert.equal(h.client.sent.filter((m) => m.type === "TOOL_ACK").length, 1);
  // The server never resumes the script, so no TOOL_RESULT or STREAM_END ever comes.
  h.advance(12_000);
  assert.deepEqual(h.truncated, [{ streamId: "s1", calls: ["tc_1"] }]);
  assert.equal(h.client.toolCalls.get("tc_1"), "interrupted");
});

test("a new turn restarts seq at 1 and drops late frames from the previous stream", () => {
  const h = harness();
  h.client.connect(); h.openLatest(); h.advance(2_000);
  h.client.ask("first");
  for (let s = 1; s <= 3; s++) h.socket().deliver(tok(s, "x"));
  h.socket().deliver({ type: "STREAM_END", seq: 4, stream_id: "s1" });
  h.client.ask("second");
  h.socket().deliver(tok(5, "late", "s1")); // in flight from the old turn
  h.socket().deliver(tok(1, "new ", "s2"));
  h.socket().deliver(tok(2, "answer", "s2"));
  assert.equal(text(h.events.filter((e) => "stream_id" in e && e.stream_id === "s2")), "new answer");
  assert.equal(h.events.some((e) => e.type === "TOKEN" && e.text === "late"), false);
});

test("a stranded STREAM_END is recovered: a lasting gap forces a reconnect, and the replay fills it", () => {
  const h = harness();
  h.client.connect(); h.openLatest(); h.advance(2_000);
  h.client.ask("hi");
  h.socket().deliver(tok(1, "done"));
  // STREAM_END (seq 2) is parked by the chaos layer; the next heartbeat (seq 3) shows the gap.
  h.socket().deliver({ type: "PING", seq: 3, challenge: "abc" });
  h.advance(9_999);
  assert.equal(h.sockets.length, 1); // a gap shorter than the worst latency spike is waited out
  h.advance(1);
  h.advance(500); // reconnect backoff
  h.socket().onopen?.();
  assert.deepEqual(JSON.parse(h.socket().outbox[0]!), { type: "RESUME", last_seq: 1 });
  h.socket().deliver({ type: "STREAM_END", seq: 2, stream_id: "s1" });
  h.socket().deliver({ type: "PING", seq: 3, challenge: "abc" });
  assert.equal(h.events.at(-1)?.type, "STREAM_END");
  assert.deepEqual(h.truncated, []);
});

test("a gap that fills itself before the deadline causes no reconnect", () => {
  const h = harness();
  h.client.connect(); h.openLatest(); h.advance(2_000);
  h.client.ask("hi");
  h.socket().deliver(tok(2, "b"));
  h.advance(8_000); // a latency spike
  h.socket().deliver(tok(1, "a"));
  h.advance(20_000);
  assert.equal(h.sockets.length, 1);
  assert.equal(text(h.events), "ab");
});
