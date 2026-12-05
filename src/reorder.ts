// Seq reordering and dedupe.
//
// The server numbers every message 1, 2, 3, ... with no gaps. Under chaos the frames can arrive
// shuffled or twice. This buffer releases messages strictly in seq order, exactly once.
//
// Data structure: a Map from seq to message for the ones that arrived early, plus `processed`,
// the highest seq already handed on. Release is "while the next seq is in the map, take it".
// Each message is inserted and removed once, so the cost is O(1) per message, and the map never
// holds more than the size of the current gap.

export interface Sequenced {
  seq: number;
}

export class ReorderBuffer<T extends Sequenced> {
  private pending = new Map<number, T>();
  private processedSeq = 0;

  /** Highest seq released so far. This is the value RESUME must carry. */
  get processed(): number {
    return this.processedSeq;
  }

  /** Seqs the buffer is waiting for before it can release what it holds (for diagnostics). */
  missing(): number[] {
    if (this.pending.size === 0) return [];
    const highest = Math.max(...this.pending.keys());
    const gaps: number[] = [];
    for (let seq = this.processedSeq + 1; seq < highest; seq++) {
      if (!this.pending.has(seq)) gaps.push(seq);
    }
    return gaps;
  }

  get held(): number {
    return this.pending.size;
  }

  /**
   * Add one message. Returns the messages that are now ready, in seq order (often empty).
   * Duplicates, and anything at or below `processed` (for example a RESUME replay that
   * overlaps what was already shown), are dropped.
   */
  push(message: T): T[] {
    if (message.seq <= this.processedSeq || this.pending.has(message.seq)) return [];
    this.pending.set(message.seq, message);
    const ready: T[] = [];
    let next = this.pending.get(this.processedSeq + 1);
    while (next !== undefined) {
      this.pending.delete(next.seq);
      this.processedSeq = next.seq;
      ready.push(next);
      next = this.pending.get(this.processedSeq + 1);
    }
    return ready;
  }

  /**
   * Start a new seq space. The server restarts seq at 1 for every USER_MESSAGE, so the buffer
   * must forget the previous turn, or it would drop the whole new answer as "already processed".
   */
  reset(): void {
    this.pending.clear();
    this.processedSeq = 0;
  }
}
