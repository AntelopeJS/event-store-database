# Changelog

## v0.2.0

[compare changes](https://github.com/AntelopeJS/event-store-database/compare/v0.1.3...v0.2.0)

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

