// Small pure rules, kept out of the socket code so they can be unit tested.

/** Reconnect delays: 500 ms, 1 s, 2 s, 4 s, ... capped at 10 s (as the assignment specifies). */
export function backoffMs(attempt: number): number {
  return Math.min(500 * 2 ** Math.max(0, attempt), 10_000);
}

/**
 * Should this PING be answered?
 *
 * PINGs are answered as soon as they arrive, *before* reordering: a PING can sit behind a TOKEN
 * that the chaos layer is holding, and waiting for that gap can take longer than the 3 s PONG window.
 *
 * But the server keeps PINGs in its history and replays them after RESUME. Answering a replayed
 * PING sends a stale challenge (logged as wrong_challenge or unexpected). The server only starts
 * heartbeats 2 s after a connection opens, and writes the whole replay synchronously right after
 * RESUME, so a PING that arrives within `replayWindowMs` of the connection opening is a replay.
 */
export function shouldAnswerPing(msSinceConnectionOpened: number, replayWindowMs = 1_000): boolean {
  return msSinceConnectionOpened >= replayWindowMs;
}
