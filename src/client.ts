// Connection state machine for one agent conversation.
//
//   idle ──connect()──▶ connecting ──open──▶ open ──drop──▶ reconnecting ──open──▶ open (RESUME sent first)
//                            ▲                                    │
//                            └──────── backoff 0.5s,1s,2s…10s ────┘
//
// Ordering rule: every frame goes through ReorderBuffer and is handled only once it is released
// in seq order. The one exception is PING, which is answered on arrival (see policy.ts).
// "Processed" means released by the buffer and passed to the renderer, so RESUME carries
// buffer.processed: what the screen has shown, not what the socket has received.

import { parseServerMessage, type ClientMessage, type ServerMessage } from "./protocol.ts";
import { backoffMs, shouldAnswerPing } from "./policy.ts";
import { ReorderBuffer } from "./reorder.ts";

export type ConnectionState = "idle" | "connecting" | "open" | "reconnecting";
export type ToolCallStatus = "waiting" | "done" | "interrupted";

/** The subset of the WebSocket API this client needs; lets tests drive it with a fake socket. */
export interface SocketLike {
  send(data: string): void;
  close(): void;
  onopen: (() => void) | null;
  onmessage: ((data: string) => void) | null;
  onclose: (() => void) | null;
}

export interface ClientHooks {
  /** Called for each server message, in seq order, exactly once. PINGs are not passed on. */
  onEvent?: (message: ServerMessage) => void;
  onState?: (state: ConnectionState) => void;
  /** The stream stopped without STREAM_END after a reconnect (the server does not resume scripts). */
  onTruncated?: (streamId: string, interruptedCalls: string[]) => void;
}

export interface ClientOptions {
  openSocket: () => SocketLike;
  hooks?: ClientHooks;
  /** No new event for this long after a reconnect, mid-stream, counts as a truncated stream. */
  stallMs?: number;
  /** A seq gap that lasts this long is treated as a stranded message: reconnect and RESUME to get it replayed. */
  gapMs?: number;
  now?: () => number;
  setTimer?: (fn: () => void, ms: number) => unknown;
  clearTimer?: (handle: unknown) => void;
}

export class AgentClient {
  readonly buffer = new ReorderBuffer<ServerMessage>();
  readonly toolCalls = new Map<string, ToolCallStatus>();
  /** Every outgoing frame, for tests and for comparing against the server's /log. */
  readonly sent: ClientMessage[] = [];

  private state: ConnectionState = "idle";
  private socket: SocketLike | null = null;
  private openedAt = 0;
  private attempt = 0;
  private everOpened = false;
  private closedByUser = false;
  private streamId: string | null = null;
  private streamEnded = true;
  private oldStreams = new Set<string>();
  private stallTimer: unknown = null;
  private retryTimer: unknown = null;
  private gapTimer: unknown = null;

  private readonly stallMs: number;
  private readonly gapMs: number;
  private readonly now: () => number;
  private readonly setTimer: (fn: () => void, ms: number) => unknown;
  private readonly clearTimer: (handle: unknown) => void;

  constructor(private readonly options: ClientOptions) {
    this.stallMs = options.stallMs ?? 12_000; // longer than the server's worst latency spike (8 s)
    this.gapMs = options.gapMs ?? 10_000;
    this.now = options.now ?? Date.now;
    this.setTimer = options.setTimer ?? ((fn, ms) => setTimeout(fn, ms));
    this.clearTimer = options.clearTimer ?? ((handle) => clearTimeout(handle as ReturnType<typeof setTimeout>));
  }

  get connectionState(): ConnectionState {
    return this.state;
  }

  connect(): void {
    this.closedByUser = false;
    this.open();
  }

  close(): void {
    this.closedByUser = true;
    this.clearTimer(this.retryTimer);
    this.clearTimer(this.stallTimer);
    this.clearTimer(this.gapTimer);
    this.socket?.close();
    this.setState("idle");
  }

  /** Start a new turn. The server restarts seq at 1, so the buffer starts over too. */
  ask(content: string): void {
    if (this.streamId) this.oldStreams.add(this.streamId);
    this.buffer.reset();
    this.streamId = null;
    this.streamEnded = false;
    this.send({ type: "USER_MESSAGE", content });
  }

  private open(): void {
    this.setState(this.everOpened ? "reconnecting" : "connecting");
    const socket = this.options.openSocket();
    this.socket = socket;
    socket.onopen = () => this.handleOpen(socket);
    socket.onmessage = (data) => this.handleFrame(socket, data);
    socket.onclose = () => this.handleClose(socket);
  }

  private handleOpen(socket: SocketLike): void {
    if (socket !== this.socket) return;
    const isReconnect = this.everOpened;
    this.everOpened = true;
    this.attempt = 0;
    this.openedAt = this.now();
    this.setState("open");
    // RESUME must be the first frame on a new connection, before anything else is sent.
    if (isReconnect) {
      this.send({ type: "RESUME", last_seq: this.buffer.processed });
      if (!this.streamEnded) this.armStallTimer();
    }
  }

  private handleClose(socket: SocketLike): void {
    if (socket !== this.socket || this.closedByUser) return;
    this.socket = null;
    this.clearTimer(this.stallTimer);
    this.clearTimer(this.gapTimer);
    this.gapTimer = null;
    this.setState("reconnecting");
    const delay = backoffMs(this.attempt++);
    this.retryTimer = this.setTimer(() => this.open(), delay);
  }

  private handleFrame(socket: SocketLike, data: string): void {
    if (socket !== this.socket) return; // a frame from a socket we already replaced
    const message = parseServerMessage(data);
    if (message === null) return; // malformed frame: ignore, never crash

    if (message.type === "PING") {
      // Answer before reordering; an empty challenge is echoed as-is (the server expects "").
      if (shouldAnswerPing(this.now() - this.openedAt)) this.send({ type: "PONG", echo: message.challenge });
    }
    if ("stream_id" in message && this.oldStreams.has(message.stream_id)) return; // late frame from a previous turn

    for (const ready of this.buffer.push(message)) this.process(ready);
    if (!this.streamEnded && this.stallTimer !== null) this.armStallTimer();
    this.watchGap(socket);
  }

  /**
   * The chaos layer can strand a message for good: it flushes its reorder buffer *before* sending
   * STREAM_END, then may park STREAM_END itself with nothing behind it to push it out. The server
   * still has the original in its history, so a gap that outlives the worst latency spike is
   * recovered by reconnecting: RESUME(processed) makes the server replay it.
   */
  private watchGap(socket: SocketLike): void {
    if (this.buffer.held === 0) {
      this.clearTimer(this.gapTimer);
      this.gapTimer = null;
      return;
    }
    if (this.gapTimer !== null) return; // already watching this gap
    this.gapTimer = this.setTimer(() => {
      this.gapTimer = null;
      if (socket === this.socket && this.buffer.held > 0) socket.close(); // handleClose reconnects
    }, this.gapMs);
  }

  private process(message: ServerMessage): void {
    switch (message.type) {
      case "PING":
        return; // already answered on arrival; it only occupies a seq
      case "TOKEN":
        this.streamId ??= message.stream_id;
        break;
      case "TOOL_CALL":
        this.streamId ??= message.stream_id;
        // Ack once, when the call is processed (rendered). Never re-ack after a reconnect:
        // the server already gave up on it and would log the ack as "unexpected".
        if (!this.toolCalls.has(message.call_id)) {
          this.toolCalls.set(message.call_id, "waiting");
          this.send({ type: "TOOL_ACK", call_id: message.call_id });
        }
        break;
      case "TOOL_RESULT":
        this.toolCalls.set(message.call_id, "done");
        break;
      case "STREAM_END":
        this.streamEnded = true;
        this.clearTimer(this.stallTimer);
        this.stallTimer = null;
        break;
      case "CONTEXT_SNAPSHOT":
      case "ERROR":
        break;
    }
    this.options.hooks?.onEvent?.(message);
  }

  private armStallTimer(): void {
    this.clearTimer(this.stallTimer);
    this.stallTimer = this.setTimer(() => {
      if (this.streamEnded) return;
      // The server aborts the script on every new connection and only replays history, so after a
      // drop the answer never finishes. Say so instead of showing "streaming…" forever.
      this.streamEnded = true;
      this.stallTimer = null;
      const interrupted: string[] = [];
      for (const [callId, status] of this.toolCalls) {
        if (status === "waiting") {
          this.toolCalls.set(callId, "interrupted");
          interrupted.push(callId);
        }
      }
      this.options.hooks?.onTruncated?.(this.streamId ?? "unknown", interrupted);
    }, this.stallMs);
  }

  private send(message: ClientMessage): void {
    this.sent.push(message);
    this.socket?.send(JSON.stringify(message));
  }

  private setState(state: ConnectionState): void {
    if (state === this.state) return;
    this.state = state;
    this.options.hooks?.onState?.(state);
  }
}
