import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import {
  IsDuplicateKeyError,
  type Table,
} from "@antelopejs/interface-database";

import { Meanwhile } from "./meanwhile";

/** What only one instance of the project does at a time: the nightly purge, a change of the kept rows of a partition, or a change of the stored schema of a stream. */
export interface Turn {
  _id: string;
  /** Changes with every write, so two instances cannot take the same turn. */
  revision: string;
  /** Until when the instance that took the turn has it to itself. */
  heldUntil: Date;
  /** The last night whose purge succeeded, as `YYYY-MM-DD`. */
  doneNight?: string;
}

export const NOT_HELD = new Date(0);

const HELD_FOR_MS = 60_000;
const RENEWED_EVERY_MS = 15_000;
const ASKED_EVERY_MS = 100;

export async function FindTurn(turns: Table<Turn>, id: string): Promise<Turn> {
  const known = await turns.get(id).run();
  if (known) return known;
  const first = { _id: id, revision: randomUUID(), heldUntil: NOT_HELD };
  try {
    await turns.insert(first).run();
    return first;
  } catch (error) {
    if (!IsDuplicateKeyError(error)) throw error;
    return FindTurn(turns, id);
  }
}

/** Changes a turn, unless it changed since it was read. Answers it as it is now, or nothing. */
export async function ChangeTurn(
  turns: Table<Turn>,
  turn: Turn,
  patch: Partial<Pick<Turn, "heldUntil" | "doneNight">>,
): Promise<Turn | undefined> {
  const revision = randomUUID();
  const outcome = await turns
    .atomicMutation(turn._id, {
      type: "update",
      revisionField: "revision",
      expectedRevision: turn.revision,
      nextRevision: revision,
      patch,
    })
    .run();
  return outcome === "applied" ? { ...turn, ...patch, revision } : undefined;
}

const fromNow = () => new Date(Date.now() + HELD_FOR_MS);

async function waitForTurn(turns: Table<Turn>, id: string): Promise<Turn> {
  for (;;) {
    const turn = await FindTurn(turns, id);
    if (turn.heldUntil <= new Date()) {
      const taken = await ChangeTurn(turns, turn, { heldUntil: fromNow() });
      if (taken) return taken;
    }
    await sleep(ASKED_EVERY_MS);
  }
}

/**
 * Runs `work` once no other instance does the same. An instance that dies on its
 * turn lets it expire a minute later.
 *
 * @param work Calls its argument before each write: it throws once the turn is
 * lost, as after a pause of the process
 */
export async function InTurn<Result>(
  turns: Table<Turn>,
  id: string,
  work: (checkTurn: () => void) => Promise<Result>,
): Promise<Result> {
  let turn = await waitForTurn(turns, id);
  const hold = async (heldUntil: Date) => {
    turn = (await ChangeTurn(turns, turn, { heldUntil })) ?? turn;
  };
  const checkTurn = () => {
    if (turn.heldUntil <= new Date()) {
      throw new Error(`Another instance may have taken over ${id}: try again`);
    }
  };
  try {
    return await Meanwhile(
      RENEWED_EVERY_MS,
      () => hold(fromNow()),
      () => work(checkTurn),
    );
  } finally {
    await hold(NOT_HELD).catch(() => undefined);
  }
}
