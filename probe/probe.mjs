// Protocol probe for the Alchemyst agent-server.
// A "perfect" client: TOOL_ACK on receipt, PONG on receipt, RESUME with the true last processed seq.
// Each probe checks one protocol property and reports what the server actually did.
import WebSocket from "ws";

const PORT = Number(process.env.PORT ?? 4791);
const WS_URL = `ws://localhost:${PORT}/ws`;
const HTTP = `http://localhost:${PORT}`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const getLog = async () => (await fetch(`${HTTP}/log`)).json();
const reset = () => fetch(`${HTTP}/reset`);

function connect(onMsg) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(WS_URL);
    ws.on("open", () => resolve(ws));
    ws.on("error", reject);
    ws.on("message", (d) => onMsg(ws, JSON.parse(d.toString())));
  });
}

// Well-behaved reactions shared by every probe.
function polite(ws, m) {
  if (m.type === "PING") ws.send(JSON.stringify({ type: "PONG", echo: m.challenge }));
  if (m.type === "TOOL_CALL") ws.send(JSON.stringify({ type: "TOOL_ACK", call_id: m.call_id }));
}

// Probe 1: does seq restart at 1 for each USER_MESSAGE?
async function seqAcrossTurns() {
  await reset();
  const seqsByTurn = [[], []];
  let turn = 0;
  let ended = null;
  const ws = await connect((w, m) => {
    polite(w, m);
    seqsByTurn[turn].push(m.seq);
    if (m.type === "STREAM_END") ended?.();
  });
  for (turn = 0; turn < 2; turn++) {
    const done = new Promise((r) => (ended = r));
    ws.send(JSON.stringify({ type: "USER_MESSAGE", content: "Summarise the Q3 report" }));
    await Promise.race([done, sleep(60_000)]);
  }
  ws.close();
  const [a, b] = seqsByTurn;
  const maxA = Math.max(...a);
  const swallowed = b.filter((s) => s <= maxA).length;
  return { turn1_seq: `${Math.min(...a)}..${maxA}`, turn2_seq: `${Math.min(...b)}..${Math.max(...b)}`,
    turn2_events_a_last_seq_client_would_drop: `${swallowed}/${b.length}` };
}

// Probe 2: client drops mid-stream, reconnects, sends RESUME. Does the response ever finish?
async function resumeCompletes() {
  await reset();
  let lastSeq = 0;
  let sawEnd = false;
  let tokensBefore = 0;
  const ws1 = await connect((w, m) => { polite(w, m); lastSeq = Math.max(lastSeq, m.seq); if (m.type === "TOKEN") tokensBefore++; });
  ws1.send(JSON.stringify({ type: "USER_MESSAGE", content: "Summarise the Q3 report" }));
  while (tokensBefore < 8) await sleep(50);
  ws1.terminate(); // simulate a dropped connection, no close frame
  const resumedFrom = lastSeq;
  const replayed = [];
  const ws2 = await connect((w, m) => { polite(w, m); replayed.push(m); if (m.type === "STREAM_END") sawEnd = true; });
  ws2.send(JSON.stringify({ type: "RESUME", last_seq: resumedFrom }));
  await sleep(15_000);
  ws2.close();
  return { resumed_from_seq: resumedFrom, events_after_resume: replayed.length,
    types_after_resume: [...new Set(replayed.map((m) => m.type))].join(","), stream_end_received: sawEnd };
}

// Probe 3: drop between TOOL_CALL and TOOL_RESULT. Does the TOOL_RESULT ever arrive?
async function toolResultAfterDrop() {
  await reset();
  let lastSeq = 0;
  let call = null;
  // No ACK on the first socket, so the drop lands inside the tool call.
  const ws1 = await connect((w, m) => {
    if (m.type === "PING") w.send(JSON.stringify({ type: "PONG", echo: m.challenge }));
    lastSeq = Math.max(lastSeq, m.seq);
    if (m.type === "TOOL_CALL" && !call) call = m.call_id;
  });
  ws1.send(JSON.stringify({ type: "USER_MESSAGE", content: "Summarise the Q3 report" }));
  const t0 = Date.now();
  while (!call && Date.now() - t0 < 30_000) await sleep(20);
  if (!call) return { skipped: "script had no tool call" };
  ws1.terminate();
  let gotResult = false;
  const ws2 = await connect((w, m) => { polite(w, m); if (m.type === "TOOL_RESULT" && m.call_id === call) gotResult = true; });
  ws2.send(JSON.stringify({ type: "RESUME", last_seq: lastSeq }));
  ws2.send(JSON.stringify({ type: "TOOL_ACK", call_id: call })); // ack the card that is still on screen
  await sleep(10_000);
  ws2.close();
  const log = await getLog();
  const ack = log.filter((e) => e.type === "TOOL_ACK" && e.data.call_id === call).map((e) => e.verdict);
  return { call_id: call, tool_result_ever_arrived: gotResult, server_verdict_on_ack_after_reconnect: ack.join(",") };
}

// Probe 4 (chaos): a client that ACKs every TOOL_CALL the instant it arrives. Is it still blamed for timeouts?
async function ackTimeoutsUnderChaos(turns) {
  let calls = 0, timeouts = 0, heldCalls = 0;
  for (let i = 0; i < turns; i++) {
    await reset();
    const received = new Set();
    let ended = null;
    const ws = await connect((w, m) => {
      polite(w, m);
      if (m.type === "TOOL_CALL") received.add(m.call_id);
      if (m.type === "STREAM_END") ended?.();
    });
    const done = new Promise((r) => (ended = r));
    ws.on("close", () => ended?.());
    ws.send(JSON.stringify({ type: "USER_MESSAGE", content: "Summarise the Q3 report" }));
    await Promise.race([done, sleep(90_000)]);
    ws.terminate();
    const log = await getLog();
    const t = log.filter((e) => e.type === "TOOL_ACK_TIMEOUT");
    calls += received.size;
    timeouts += t.length;
    // A timeout for a call_id the client acked 0 ms after receipt means the server sent the call late.
    heldCalls += t.filter((e) => received.has(e.data.call_id)).length;
    process.stderr.write(".");
  }
  return { turns, tool_calls_received: calls, TOOL_ACK_TIMEOUT_violations: timeouts,
    violations_for_calls_acked_instantly: heldCalls };
}

const which = process.argv[2];
const probes = { seq: seqAcrossTurns, resume: resumeCompletes, toolDrop: toolResultAfterDrop,
  chaosAck: () => ackTimeoutsUnderChaos(Number(process.argv[3] ?? 20)) };
console.log(JSON.stringify({ probe: which, ...(await probes[which]()) }));
process.exit(0);
