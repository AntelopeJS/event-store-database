# Changelog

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

