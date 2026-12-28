import { isDeepStrictEqual } from "node:util";
import {
  CheckStreamEvolution,
  type EventCondition,
  type EventRollupSchema,
  type EventScalar,
  type EventStreamDefinition,
  type EventStreamSchema,
  IsIncompatibleStreamError,
} from "@antelopejs/interface-event-store";

import type { Notes } from "./bookkeeping";
import { PartitionKey } from "./event-changes";
import { InTurn } from "./turns";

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

/** What is to be stored of a declaration, beside what is stored already. */
interface Evolution {
  stored: EventStreamSchema;
  written: EventStreamSchema;
  isWritten: boolean;
}

/** Writes the operand of a condition on a `date` field. */
type DateOperand = (value: EventScalar) => Date | string;

/** A stored operand is a date, or the text a database made of one. */
const dateOf: DateOperand = (value) =>
  value instanceof Date ? value : new Date(String(value));

const isoTextOf: DateOperand = (value) => new Date(dateOf(value)).toISOString();

function withDateOperands(
  condition: EventCondition,
  fields: EventStreamSchema["fields"],
  write: DateOperand,
): EventCondition {
  const each = (part: EventCondition) => withDateOperands(part, fields, write);
  if ("any" in condition) return { any: condition.any.map(each) };
  if ("all" in condition) return { all: condition.all.map(each) };
  if (!Object.hasOwn(fields, condition.field)) return condition;
  if (fields[condition.field].type !== "date") return condition;
  switch (condition.op) {
    case "in":
      return { ...condition, value: condition.value.map(write) };
    case "contains":
    case "notContains":
      return condition;
    case "eq":
    case "ne":
      return condition.value === null
        ? condition
        : { ...condition, value: write(condition.value) };
    default:
      return { ...condition, value: write(condition.value) };
  }
}

/**
 * A schema whose figures compare `date` fields with what `write` gives. It is
 * stored with ISO texts: PostgreSQL answers a date stored in `any` as text of its
 * own, `+00:00`, which differs from the one of the declaration.
 */
function withDates(
  schema: EventStreamSchema,
  write: DateOperand,
): EventStreamSchema {
  if (!schema.rollups) return schema;
  const rollups = Object.entries(schema.rollups).map(
    ([name, rollup]): [string, EventRollupSchema] => {
      const figures = Object.entries(rollup.figures).map(
        ([figure, computed]) =>
          [
            figure,
            computed.op === "count" && computed.where
              ? {
                  ...computed,
                  where: computed.where.map((condition) =>
                    withDateOperands(condition, schema.fields, write),
                  ),
                }
              : computed,
          ] as const,
      );
      return [name, { ...rollup, figures: Object.fromEntries(figures) }];
    },
  );
  return { ...schema, rollups: Object.fromEntries(rollups) };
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

  /**
   * Instances can declare different rollups of a stream at the same time. So each
   * one adds its own to what is stored on a turn, and none replaces the schema
   * that another one has just written.
   */
  private async admit(
    definition: EventStreamDefinition,
  ): Promise<AdmittedStream> {
    const notes = await this.open();
    const { stored, isWritten } = await this.evolve(notes, definition);
    if (isWritten) return { definition, stored };
    const turn = PartitionKey({ stream: definition.name }, "schema");
    return InTurn(notes.table("purges"), turn, async (checkTurn) => {
      const now = await this.evolve(notes, definition);
      if (!now.isWritten) {
        checkTurn();
        await notes
          .table("streams")
          .insert(
            { _id: definition.name, schema: now.written },
            { conflict: "replace" },
          )
          .run();
      }
      return { definition, stored: now.stored };
    });
  }

  private async evolve(
    notes: Notes,
    definition: EventStreamDefinition,
  ): Promise<Evolution> {
    const known = await notes.table("streams").get(definition.name).run();
    const stored = CheckStreamEvolution(
      known && withDates(known.schema, dateOf),
      definition,
    );
    const written = withDates(stored, isoTextOf);
    const isWritten = isDeepStrictEqual(known?.schema, written);
    return { stored, written, isWritten };
  }
}
