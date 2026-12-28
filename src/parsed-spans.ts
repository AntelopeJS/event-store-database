import type { CountedSpan } from "./bookkeeping";
import { type RollupRow, RowsFrom } from "./rollup-rows";

const MOST_CHARS_KEPT = 16_000_000;

type NamedSpan = Pick<CountedSpan, "_id" | "signature" | "basis" | "part">;

interface Parsed {
  version: string | undefined;
  text: string;
  rows: readonly RollupRow[] | undefined;
}

/** Names the rows of a span, unless an earlier release stored it. */
function versionOf({ signature, basis, part }: NamedSpan): string | undefined {
  return part ? JSON.stringify([signature, basis, part]) : undefined;
}

/**
 * The rows of the spans used last, so that a span read again is downloaded and
 * parsed once. They are taken back only for the version they were stored under, or
 * for the very text they were parsed from. The texts it keeps stay under a length.
 */
export class ParsedSpans {
  private readonly spans = new Map<string, Parsed>();
  private length = 0;

  /** Whether it can hold the rows of one of these spans without their text. */
  holdsVersionOfAny(ids: readonly string[]): boolean {
    return ids.some((id) => this.spans.get(id)?.version !== undefined);
  }

  /** The rows of a span whose text is not at hand, when it holds that version. */
  heldRowsOf(span: NamedSpan): readonly RollupRow[] | undefined {
    const known = this.spans.get(span._id);
    if (!known?.version || known.version !== versionOf(span)) return undefined;
    this.keep(span._id, known);
    return known.rows;
  }

  rowsOf(span: CountedSpan): readonly RollupRow[] | undefined {
    const { _id, rows: text } = span;
    const known = this.spans.get(_id);
    const rows = known?.text === text ? known.rows : RowsFrom(text);
    this.keep(_id, { version: versionOf(span), text, rows });
    return rows;
  }

  private keep(id: string, parsed: Parsed): void {
    this.forget(id);
    this.spans.set(id, parsed);
    this.length += parsed.text.length;
    for (const oldest of this.spans.keys()) {
      if (this.length <= MOST_CHARS_KEPT) break;
      this.forget(oldest);
    }
  }

  private forget(id: string): void {
    this.length -= this.spans.get(id)?.text.length ?? 0;
    this.spans.delete(id);
  }
}
