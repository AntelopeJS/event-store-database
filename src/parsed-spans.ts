import type { CountedSpan } from "./bookkeeping";
import { type RollupRow, RowsFrom } from "./rollup-rows";

const MOST_CHARS_KEPT = 16_000_000;

interface Parsed {
  text: string;
  rows: readonly RollupRow[] | undefined;
}

/**
 * The rows of the spans used last, so that a span read again is parsed once. They
 * are taken back only for the very text they were parsed from, and the texts it
 * keeps stay under a length.
 */
export class ParsedSpans {
  private readonly spans = new Map<string, Parsed>();
  private length = 0;

  rowsOf({ _id, rows: text }: CountedSpan): readonly RollupRow[] | undefined {
    const known = this.spans.get(_id);
    const isKnown = known?.text === text;
    const parsed = isKnown ? known : { text, rows: RowsFrom(text) };
    this.forget(_id);
    this.spans.set(_id, parsed);
    this.length += text.length;
    for (const oldest of this.spans.keys()) {
      if (this.length <= MOST_CHARS_KEPT) break;
      this.forget(oldest);
    }
    return parsed.rows;
  }

  private forget(id: string): void {
    this.length -= this.spans.get(id)?.text.length ?? 0;
    this.spans.delete(id);
  }
}
