// Wire types for the agent-server protocol (mirrors agent-server/src/types.ts).

export type ServerMessage =
  | { type: "TOKEN"; seq: number; text: string; stream_id: string }
  | { type: "TOOL_CALL"; seq: number; call_id: string; tool_name: string; args: Record<string, unknown>; stream_id: string }
  | { type: "TOOL_RESULT"; seq: number; call_id: string; result: Record<string, unknown>; stream_id: string }
  | { type: "CONTEXT_SNAPSHOT"; seq: number; context_id: string; data: Record<string, unknown> }
  | { type: "PING"; seq: number; challenge: string }
  | { type: "STREAM_END"; seq: number; stream_id: string }
  | { type: "ERROR"; seq: number; code: string; message: string };

export type ClientMessage =
  | { type: "USER_MESSAGE"; content: string }
  | { type: "PONG"; echo: string }
  | { type: "RESUME"; last_seq: number }
  | { type: "TOOL_ACK"; call_id: string };

const TYPES = new Set(["TOKEN", "TOOL_CALL", "TOOL_RESULT", "CONTEXT_SNAPSHOT", "PING", "STREAM_END", "ERROR"]);

/** Parse one frame. Returns null for anything that is not a well-formed server message, instead of throwing. */
export function parseServerMessage(raw: string): ServerMessage | null {
  let value: unknown;
  try {
    value = JSON.parse(raw);
  } catch {
    return null;
  }
  if (typeof value !== "object" || value === null) return null;
  const record = value as { type?: unknown; seq?: unknown };
  if (typeof record.type !== "string" || !TYPES.has(record.type)) return null;
  if (typeof record.seq !== "number" || !Number.isInteger(record.seq) || record.seq < 1) return null;
  // Field-level shape is trusted from here on; the server is the only producer.
  return value as ServerMessage;
}
