/**
 * Runs `work`, and `task` again and again until it ends. A task that fails is
 * tried again the next time.
 */
export async function Meanwhile<Result>(
  everyMs: number,
  task: () => Promise<void>,
  work: () => Promise<Result>,
): Promise<Result> {
  let last = Promise.resolve();
  const timer = setInterval(() => {
    last = last.then(task).catch(() => undefined);
  }, everyMs);
  try {
    return await work();
  } finally {
    clearInterval(timer);
    await last;
  }
}
