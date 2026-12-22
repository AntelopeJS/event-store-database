import { isDeepStrictEqual } from "node:util";
import {
  CheckStreamEvolution,
  type EventStreamDefinition,
  type EventStreamSchema,
  IsIncompatibleStreamError,
} from "@antelopejs/interface-event-store";

import type { Notes } from "./bookkeeping";

/** A declared stream that its stored events allow. */
export interface AdmittedStream {
  definition: EventStreamDefinition;
  /** What is stored of the declarations, the rollups no longer declared included. */
  stored: EventStreamSchema;
}

interface DeclaredStream {
  definition: EventStreamDefinition;
  admission?: Promise<AdmittedStream>;
}

/** The streams the running modules declare, checked against those stored before. */
export class EventStreams {
  private readonly declared = new Map<string, DeclaredStream>();

  constructor(private readonly open: () => Promise<Notes>) {}

  register(name: string, definition: EventStreamDefinition): void {
    this.declared.set(name, { definition });
  }

  unregister(name: string): void {
    this.declared.delete(name);
  }

  definitions(): EventStreamDefinition[] {
    return [...this.declared.values()].map(({ definition }) => definition);
  }

  /** A declared stream, once its stored events allow it. */
  async admitted(name: string): Promise<AdmittedStream> {
    const stream = this.declared.get(name);
    if (!stream) throw new Error(`Event stream ${name} is not declared`);
    stream.admission ??= this.admit(stream.definition).catch(
      (error: unknown) => {
        if (!IsIncompatibleStreamError(error)) stream.admission = undefined;
        throw error;
      },
    );
    return stream.admission;
  }

  /** Every declared stream that its stored events allow. */
  async allAdmitted(): Promise<AdmittedStream[]> {
    const outcomes = await Promise.allSettled(
      [...this.declared.keys()].map((name) => this.admitted(name)),
    );
    return outcomes.flatMap((outcome) =>
      outcome.status === "fulfilled" ? [outcome.value] : [],
    );
  }

  private async admit(
    definition: EventStreamDefinition,
  ): Promise<AdmittedStream> {
    const streams = (await this.open()).table("streams");
    const known = await streams.get(definition.name).run();
    const stored = CheckStreamEvolution(known?.schema, definition);
    if (!isDeepStrictEqual(known?.schema, stored)) {
      await streams
        .insert(
          { _id: definition.name, schema: stored },
          { conflict: "replace" },
        )
        .run();
    }
    return { definition, stored };
  }
}
