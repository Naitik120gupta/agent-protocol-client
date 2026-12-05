# agent-protocol-client

A small strict-TypeScript client for the [Alchemyst agent-server](https://github.com/Alchemyst-ai/full-stack-engineer-assignment) WebSocket protocol, and seven places where the protocol itself breaks a correct client.

It is the protocol layer only (no UI): seq reordering and dedupe, heartbeats, tool ACKs, reconnect with backoff and RESUME. About 420 lines with 19 tests.

## Seven protocol issues in agent-server

Found by reading `agent-server/src`, then checked with [`probe/probe.mjs`](probe/probe.mjs), a client that acks, pongs and resumes perfectly, against a live server (normal mode, 2026-12-05):

| Probe | Result |
|---|---|
| `seq`: two turns on one socket | Both turns numbered 1..37. A client keeping `last_seq` would drop **37/37** events of the second answer (issue 4). |
| `resume`: drop after 8 tokens, RESUME from seq 11 | Server replayed 0 events; the only frame in the next 15 s was a heartbeat PING. **No STREAM_END** (issue 2). |
| `toolDrop`: drop between TOOL_CALL and TOOL_RESULT | **TOOL_RESULT never arrived**; the ACK sent after reconnecting was logged **`unexpected`** (issue 3). |
| `chaosAck`: chaos mode, client acks every TOOL_CALL on receipt | 20 turns: **9 of 20** tool calls logged `TOOL_ACK_TIMEOUT` against a client that acked each one on receipt (issue 1). |

Issues 5 and 6 come from reading the code and are not probed. Issue 7 was found by running this client (below).

1. **A TOOL_CALL can deadlock behind the chaos reorder buffer, and the client gets blamed.** `sendMessage` may park the TOOL_CALL in the 4-slot reorder buffer. The script then blocks in `waitForAck`, so nothing else is sent and the buffer never flushes. After 5 s the server logs `TOOL_ACK_TIMEOUT` as a *client* violation, for a call the client never received. Fix: never buffer TOOL_CALL (or flush before waiting), and start the ACK timer when the frame is actually written.
2. **RESUME never resumes the answer.** `handleConnection` calls `abortStream()` for every new socket, and `handleResume` only replays history. After any drop the response is cut off for good, with no STREAM_END. Fix: keep the script running across a reconnect, or restart it from the last sent event.
3. **A drop between TOOL_CALL and TOOL_RESULT loses the result.** `abortStream()` resolves the pending ACK and stops the script, so TOOL_RESULT is never sent, and an ACK sent after reconnecting is logged `unexpected`.
4. **seq restarts at 1 on every USER_MESSAGE.** A client that keeps `last_seq` across turns drops the entire second answer as duplicates; one that resets can mix in late frames from the old turn. Fix: never reset seq, or add a turn id to every frame.
5. **PINGs share the seq space but skip the chaos layer.** A client that strictly reorders before handling anything parks the PING behind a held TOKEN (up to an 8 s latency spike), misses the 3 s PONG window, and after three misses is disconnected. Fix: give heartbeats their own channel, outside seq.
6. **RESUME replays old PINGs.** Answering them sends stale challenges, logged `wrong_challenge`/`unexpected`. Fix: keep PINGs out of the replay history.
7. **STREAM_END can be stranded in the chaos buffer.** `runScript` flushes the reorder buffer *before* sending STREAM_END, then sends STREAM_END through the same buffer. With a 15–35% chance it is parked there with nothing behind it to push it out, so the answer never ends. In a 10-turn chaos run of an earlier version of this client, 3 turns hung this way. Fix: flush after STREAM_END, not before.

## How the client handles them

| Issue | Client behaviour |
|---|---|
| 1 | Acks each TOOL_CALL as soon as it is processed; nothing more a client can do. |
| 2, 3 | After a reconnect, if no event arrives for 12 s (longer than the worst 8 s spike) the stream is marked **truncated** and waiting tool cards **interrupted**, instead of "streaming…" forever. |
| 4 | `ask()` resets the reorder buffer and drops late frames whose `stream_id` belongs to an earlier turn. |
| 5 | PINGs are answered on arrival, before reordering; they still go through the buffer so their seq is not a gap. |
| 6 | PINGs arriving within 1 s of a new connection are treated as replay and not answered (the server starts heartbeats 2 s after connect). |
| 7 | A seq gap that lasts 10 s (longer than the worst 8 s latency spike) means a stranded message: the client reconnects and RESUMEs, and the server replays it from history. |

## Against a live chaos server

`npm run demo -- --port 4792 --turns 20` on 2026-12-05: every turn ended (no hangs). **16 completed, 4 marked truncated**, 9 reconnects, 31 PONGs all `ok`, 0 RESUMEs rejected. Matching the server's console to turns:

- 4 reconnects were server drops. One came after the last token, so the replay delivered STREAM_END; the other 3 are issue 2 (the server never resumes).
- 5 were forced by the gap rule. In 4 the replay delivered the stranded STREAM_END (issue 7) and the answer completed.
- 1 forced reconnect was a false alarm: the server had nothing newer to replay, and reconnecting made it abort that answer. The likely cause is a heartbeat from the previous turn landing in the new turn's buffer: PINGs carry no `stream_id`, so they cannot be filtered by turn (issue 4). Until the protocol adds a turn id, the gap rule trades about 1 in 20 answers for never hanging.

The 6 `TOOL_ACK_TIMEOUT` violations in that run are issue 1, and each comes with a matching `TOOL_ACK:unexpected`: the client's ACK arrived after the server had given up on a call it sent late.

Other rules: RESUME is the first frame on every new connection and carries the highest seq *processed* (released in order), not the highest received. Each TOOL_ACK is sent once and never re-sent from a replay. Malformed frames are ignored. Backoff is 0.5 s, 1 s, 2 s, 4 s, 8 s, then 10 s.

## Layout

- `src/reorder.ts`: `ReorderBuffer`, a Map of early arrivals plus the highest processed seq; O(1) per message.
- `src/policy.ts`: backoff and the replay-PING rule, as pure functions.
- `src/client.ts`: the connection state machine, written against a `SocketLike` interface so tests drive it with a fake socket and clock.
- `src/cli.ts`: runs N turns against a live server and prints the server's own `/log` verdicts.

## Run

```sh
npm install
npm test            # 17 tests: buffer edge cases (empty, single, duplicates, fully reversed, replay overlap,
                    # random shuffles) and fake-socket chaos (drops, RESUME, replayed PINGs, truncation, new turns)
npm run typecheck   # strict, noUncheckedIndexedAccess, exactOptionalPropertyTypes

# against the real server (from the assignment repo)
cd agent-server && npx tsx src/index.ts --mode chaos --port 4747
npm run demo -- --port 4747 --turns 10
```
