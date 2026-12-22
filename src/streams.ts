import { isDeepStrictEqual } from "node:util";
import type { SchemaInstance } from "@antelopejs/interface-database";
import {
  CheckStreamEvolution,
  type EventStreamDefinition,
  type EventStreamSchema,
  IsIncompatibleStreamError,
} from "@antelopejs/interface-event-store";

import type { StoredStream } from "./bookkeeping";

type StoredStreams = SchemaInstance<{ streams: StoredStream }>;

interface DeclaredStream {
  definition: EventStreamDefinition;
  admission?: Promise<EventStreamDefinition>;
}

function schemaOf({
  name,
  scope,
  timeField,
  fields,
}: EventStreamDefinition): EventStreamSchema {
  return { name, scope, timeField, fields };
}

/** The streams the running modules declare, checked against those stored before. */
export class EventStreams {
  private readonly declared = new Map<string, DeclaredStream>();

  constructor(private readonly open: () => Promise<StoredStreams>) {}

  register(name: string, definition: EventStreamDefinition): void {
    this.declared.set(name, { definition });
  }

  unregister(name: string): void {
    this.declared.delete(name);
  }

  definitions(): EventStreamDefinition[] {
    return [...this.declared.values()].map(({ definition }) => definition);
  }

  /** The definition of a declared stream, once its stored events allow it. */
  async admitted(name: string): Promise<EventStreamDefinition> {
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
  async allAdmitted(): Promise<EventStreamDefinition[]> {
    const outcomes = await Promise.allSettled(
      [...this.declared.keys()].map((name) => this.admitted(name)),
    );
    return outcomes.flatMap((outcome) =>
      outcome.status === "fulfilled" ? [outcome.value] : [],
    );
  }

  private async admit(
    definition: EventStreamDefinition,
  ): Promise<EventStreamDefinition> {
    const streams = (await this.open()).table("streams");
    const schema = schemaOf(definition);
    const stored = await streams.get(definition.name).run();
    if (stored) CheckStreamEvolution(stored.schema, schema);
    if (!isDeepStrictEqual(stored?.schema, schema)) {
      await streams
        .insert({ _id: definition.name, schema }, { conflict: "replace" })
        .run();
    }
    return definition;
  }
}
