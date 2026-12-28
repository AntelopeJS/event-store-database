import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";

const OWN_URL = pathToFileURL(__filename).href;

/**
 * Makes the table declarations of the DMS register through this module's copies of the database
 * interfaces, which can be on a newer line than the ones an older DMS brings. Call it in a process
 * of its own, before it imports a file of the DMS.
 */
export function useOwnDatabaseInterfaces(): void {
  registerHooks({
    resolve: (specifier, context, nextResolve) =>
      specifier.startsWith("@antelopejs/interface-database") &&
      context.parentURL !== OWN_URL
        ? {
            url: pathToFileURL(require.resolve(specifier)).href,
            shortCircuit: true,
          }
        : nextResolve(specifier, context),
  });
}
