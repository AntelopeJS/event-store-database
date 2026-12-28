# event-store-database

The default provider of `@antelopejs/interface-event-store`, built on `@antelopejs/interface-database`.

- `src/provider.ts` implements the contract. `src/event-schemas.ts` defines the tables, and is the only file that may define a schema other modules use: a definition replaces the one before, so it always adds to the current one.
- `pnpm test` runs `src/test` and the conformance suite of the interface against a real PostgreSQL and a real MongoDB at the same time. A run that fails on one stops the other. `MSYS_NO_PATHCONV` keeps Git Bash on Windows from reading the pattern of the scripts as a path. `EVENT_STORE_TEST_DATABASE` picks the database of one run, `postgres` or `mongodb`. README "Contributing" says how to give it servers.
- `src/test/helpers/previous-release.ts` writes, in a process of its own, the tables a project had before the event store, with the declarations of the DMS modules. Never write those rows through this provider.

<!-- antelopejs-guardrails:start -->
<!-- Managed by @antelopejs/tooling-configs. `antelopejs-sync` rewrites everything between these markers; write repository-specific guidance outside them. -->

## Guardrails

CI runs `pnpm run checks` in full on every pull request and reports what failed. The commit hook formats and lints the staged files. Locally, check only what you touched, one test file and not the suite, as the [`verify-changes`](.agents/skills/verify-changes/SKILL.md) skill says.

### Comments

Say it in code: a constraint in a type, a lint rule or a test, a public item's contract in TSDoc. Other comments are lint directives naming their rules, `@ts-expect-error <reason>`, `SAFETY: <reason>` above a type assertion, and license or tool directives. A reason states what the code does now.

### Tests

Each test names the wrong implementation it fails on, or is deleted. Drive behaviour through the public interface. An invariant over many files is a lint rule.

### Review

No tool checks these:

- A type guard checks the nested elements and values it claims.
- A no-upward import rule rejects same-tier peers; probe it with an import.
- A finding only an evasion or a patched internal can trigger goes under Attention and never blocks.

### Suppressions

`guardrails.suppressions.json` caps lint directives, `@ts-expect-error`, `SAFETY:` comments and rules a lint config turns off. Over a cap, fix the code or remove another suppression of that kind; only the operator raises a number. After removing suppressions, run `pnpm run suppressions:update` and commit the file.

### Budgets

`guardrails.budgets.json` holds performance budgets, every number a ceiling the tests read. Bring a measurement back under its budget; a pull request that raises one fails `checks` unless a commit message or the pull request body has a `Budget-Raise: <reason>` line.

<!-- antelopejs-guardrails:end -->
