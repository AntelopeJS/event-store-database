/** The configuration of the module. Every key is optional. */
export interface Options {
  /**
   * Hour of the day, in UTC, from which the nightly purge applies the
   * retentions. 3 when left out.
   */
  purgeHour?: number;
}

const DEFAULT_PURGE_HOUR = 3;
const HOURS_PER_DAY = 24;

export function PurgeHourOf({
  purgeHour = DEFAULT_PURGE_HOUR,
}: Options = {}): number {
  if (
    !Number.isInteger(purgeHour) ||
    purgeHour < 0 ||
    purgeHour >= HOURS_PER_DAY
  ) {
    throw new RangeError(
      `purgeHour must be a whole hour from 0 to 23, received ${purgeHour}`,
    );
  }
  return purgeHour;
}
