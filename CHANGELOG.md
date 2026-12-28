# Changelog

## v0.2.0

[compare changes](https://github.com/AntelopeJS/event-store-database/compare/v0.1.3...v0.2.0)

### ⚠️ Upgrade notes

- Versions 0.1.0 to 0.1.3 could lose a rollup when two running instances declared different rollups of the same stream at the same time. A later `rewrite` or `purge` then did not reach its figures. If your instances declare different rollups of one stream, follow these steps in order:
  1. Before you restart anything, run the find-lost script of [#41](https://github.com/AntelopeJS/event-store-database/pull/41) for your database. A restart stores the declaration again, so the script finds nothing afterwards.
  2. Upgrade and restart every instance. An instance still on 0.1.x can lose a rollup again.
  3. Run again every `rewrite` and `purge` made on the stream since the rollup was declared. The restart alone erases nothing.

  The pull request also says what to do for a rollup that no module declares any more, and for figures that retention deleted. An empty list does not prove that nothing was lost: when in doubt, run the erasures again.
- When an instance dies while it stores a new or changed declaration of a stream, the next start that declares that stream waits about 60 s. AntelopeJS stops a project whose start takes 120 s.
- `aggregate` by a path of a `json` field now counts the events whose value there is a list or an object in the group of `null`. Code that read a list or an object as a group value now gets `null`.
- On MongoDB, a rollup read about `null` in the running hour now also counts the values of another type than their field, as it does once the hour is over.

### 🔥 Performance

- **rollups:** Count the missing hours of today together ([#35](https://github.com/AntelopeJS/event-store-database/pull/35))
- **rollups:** Download only the stored rows a read does not hold ([#36](https://github.com/AntelopeJS/event-store-database/pull/36))
- **rollups:** Keep the days another read has just stored ([#37](https://github.com/AntelopeJS/event-store-database/pull/37))
- **rollups:** Read a page of kept rows without the rows after it ([#38](https://github.com/AntelopeJS/event-store-database/pull/38))
- **rollups:** Store the days whose rows take up to 15 MB ([#39](https://github.com/AntelopeJS/event-store-database/pull/39))

### 🩹 Fixes

- Retry refused tables and find workspaces in fewer queries ([#33](https://github.com/AntelopeJS/event-store-database/pull/33))
- Find reopened workspaces, the last date and every index ([#34](https://github.com/AntelopeJS/event-store-database/pull/34))
- **rollups:** Keep every rollup that instances declare at the same time ([#41](https://github.com/AntelopeJS/event-store-database/pull/41))
- **rollups:** Refuse no read and no purge for a deadlock over the stored days ([#42](https://github.com/AntelopeJS/event-store-database/pull/42))
- Recover from a database lost before the start, and within the hour ([#43](https://github.com/AntelopeJS/event-store-database/pull/43))
- Count events without a single value in one group ([#44](https://github.com/AntelopeJS/event-store-database/pull/44))
- **deps:** Move to interface-database 0.5 ([#47](https://github.com/AntelopeJS/event-store-database/pull/47))

### ✅ Tests

- Read the calls of a member in any order of the files ([#45](https://github.com/AntelopeJS/event-store-database/pull/45))
- Run both databases at once and cut the repeated cases ([#46](https://github.com/AntelopeJS/event-store-database/pull/46))

### ❤️ Contributors

- Antony Rizzitelli

## v0.1.3

[compare changes](https://github.com/AntelopeJS/event-store-database/compare/v0.1.2...v0.1.3)

### 🔥 Performance

- **rollups:** Load only the rows of the value a read asks for ([#21](https://github.com/AntelopeJS/event-store-database/pull/21))
- Fetch only the nested fields a read names ([#22](https://github.com/AntelopeJS/event-store-database/pull/22))
- Expire a stream without rollups a day at a time ([#28](https://github.com/AntelopeJS/event-store-database/pull/28))
- Test a list of values once instead of once per value ([#25](https://github.com/AntelopeJS/event-store-database/pull/25))

### 🩹 Fixes

- **deps:** Fix the registry drift ([#32](https://github.com/AntelopeJS/event-store-database/pull/32))

### ✅ Tests

- **rollups:** Name the days from one instant ([#20](https://github.com/AntelopeJS/event-store-database/pull/20))
- **mongodb:** Refuse a server that may open too few files ([#23](https://github.com/AntelopeJS/event-store-database/pull/23))
- Leave no busy workspace to the copy tests ([#24](https://github.com/AntelopeJS/event-store-database/pull/24))
- Wait for the index builds through the database interface ([#30](https://github.com/AntelopeJS/event-store-database/pull/30))

### 🤖 CI

- Run CI on Node 24 only ([#26](https://github.com/AntelopeJS/event-store-database/pull/26))

### ❤️ Contributors

- Antony Rizzitelli

## v0.1.2

[compare changes](https://github.com/AntelopeJS/event-store-database/compare/v0.1.1...v0.1.2)

### 🩹 Fixes

- Wait for the indexes of the declared streams while the project starts ([#29](https://github.com/AntelopeJS/event-store-database/pull/29))

### ❤️ Contributors

- Antony Rizzitelli

## v0.1.1

[compare changes](https://github.com/AntelopeJS/event-store-database/compare/v0.1.0...v0.1.1)

### 🩹 Fixes

- Build the tables of the declared streams while the project starts ([#19](https://github.com/AntelopeJS/event-store-database/pull/19))

### ❤️ Contributors

- Antony Rizzitelli

## v0.1.0

### 🚀 Enhancements

- Event store: logs and events in an opt-in database ([#12](https://github.com/AntelopeJS/event-store-database/pull/12))

### 🏡 Chore

- Start the repository ([ac70fb2](https://github.com/AntelopeJS/event-store-database/commit/ac70fb2bdcb9322afa3a8233d2ecf8c9ee410c8a))

### ❤️ Contributors

- Antony Rizzitelli

