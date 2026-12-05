// Run N turns against a live agent-server and report what the server's own /log says about this client.
//   npm run demo -- --port 4747 --turns 10
import WebSocket from "ws";
import { AgentClient, type SocketLike } from "./client.ts";

const arg = (name: string, fallback: string) => {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? (process.argv[i + 1] ?? fallback) : fallback;
};
const port = Number(arg("port", "4747"));
const turns = Number(arg("turns", "5"));
const prompt = arg("prompt", "Summarise the Q3 report");

function openSocket(): SocketLike {
  const ws = new WebSocket(`ws://localhost:${port}/ws`);
  const socket: SocketLike = {
    send: (data) => { if (ws.readyState === WebSocket.OPEN) ws.send(data); },
    close: () => ws.terminate(),
    onopen: null, onmessage: null, onclose: null,
  };
  ws.on("open", () => socket.onopen?.());
  ws.on("message", (data) => socket.onmessage?.(data.toString()));
  ws.on("close", () => socket.onclose?.());
  ws.on("error", () => undefined); // a close event follows; reconnect handles it
  return socket;
}

interface LogEntry { type: string; verdict: string; data: Record<string, unknown> }

let ended: (() => void) | null = null;
let reconnects = 0;
const summary = { completed: 0, truncated: 0, interruptedCalls: 0 };
const client = new AgentClient({
  openSocket,
  hooks: {
    onEvent: (e) => { if (e.type === "STREAM_END") { summary.completed++; ended?.(); } },
    onTruncated: (_id, calls) => { summary.truncated++; summary.interruptedCalls += calls.length; ended?.(); },
    onState: (s) => { if (s === "reconnecting") reconnects++; },
  },
});

await fetch(`http://localhost:${port}/reset`);
client.connect();
await new Promise((r) => setTimeout(r, 500));
for (let i = 0; i < turns; i++) {
  const done = new Promise<void>((r) => { ended = r; });
  client.ask(prompt);
  await Promise.race([done, new Promise((r) => setTimeout(r, 120_000))]);
  process.stderr.write(".");
}
client.close();

const log = (await (await fetch(`http://localhost:${port}/log`)).json()) as LogEntry[];
const counts: Record<string, number> = {};
for (const e of log) counts[`${e.type}:${e.verdict}`] = (counts[`${e.type}:${e.verdict}`] ?? 0) + 1;
console.log(JSON.stringify({ port, turns, ...summary, reconnects, server_log_verdicts: counts }, null, 2));
