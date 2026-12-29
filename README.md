<a href="https://github.com/AntelopeJS/antelopejs"><img data-illustration src="./.github/readme/strip.svg" width="100%" alt="PROVIDER · EVENT STORE DATABASE: part of AntelopeJS, hexagonal architecture beyond your own code. A glowing button reads Star AntelopeJS."></a>

<div align="center">

# `@antelopejs/event-store-database`

<a href="https://www.npmjs.com/package/@antelopejs/event-store-database"><img data-illustration alt="npm" src="https://img.shields.io/npm/v/@antelopejs/event-store-database?style=for-the-badge&labelColor=000000&color=000000"></a> <a href="./LICENSE"><img data-illustration alt="License" src="https://img.shields.io/npm/l/@antelopejs/event-store-database?style=for-the-badge&labelColor=000000&color=000000"></a> <a href="https://discord.gg/g4pFt6eXqu"><img data-illustration alt="Discord" src="https://img.shields.io/badge/Discord-18181B?logo=discord&style=for-the-badge&color=000000"></a> <a href="https://interfaces.antelopejs.com/docs/event-store"><img data-illustration alt="Documentation" src="https://img.shields.io/badge/Docs-18181B?style=for-the-badge&color=000000"></a> <a href="https://github.com/AntelopeJS/antelopejs"><img data-illustration alt="Star AntelopeJS" src="https://img.shields.io/github/stars/AntelopeJS/antelopejs?label=Star%20AntelopeJS&style=for-the-badge&labelColor=000000&color=000000&logo=github"></a>

**The default event store of AntelopeJS. It keeps logs and event data in the project's main database, one table per event stream.**

[Documentation](https://interfaces.antelopejs.com/docs/event-store) · [Interfaces](#interfaces) · [All interfaces and providers](https://github.com/AntelopeJS/antelopejs#ecosystem)

</div>

Modules write audit trails, request logs and tracking events through the [event store interface](https://github.com/AntelopeJS/interface-event-store). This module stores them through `@antelopejs/interface-database`.

## Interfaces

| Interface                                                                                  | Documentation                                                     |
| ------------------------------------------------------------------------------------------ | ----------------------------------------------------------------- |
| [`@antelopejs/interface-event-store`](https://github.com/AntelopeJS/interface-event-store) | [Event store](https://interfaces.antelopejs.com/docs/event-store) |

## Requirements

<!-- antelopejs-docs-node:start -->

This package requires Node.js `>=24`.
<!-- antelopejs-docs-node:end -->

The project also needs a module that provides `@antelopejs/interface-database`. The conformance suite runs against two of them:

- [`@antelopejs/postgres`](https://github.com/AntelopeJS/postgres). A release that refuses `filter` on the rows of a group gives the same figures, but the [first read of a rollup](#what-the-database-counts) takes longer. Up to 0.4.14, a condition `in` uses no index.
- [`@antelopejs/mongodb`](https://github.com/AntelopeJS/mongodb), from the first release with the chained `orderBy` fix. An older release returns events of the same date in no fixed order.

The other database modules are untested.

## Install

```bash
ajs project modules add @antelopejs/event-store-database
```

The module works without configuration.

## Configuration

| Key         | Default | Description                                                                  |
| ----------- | ------- | ---------------------------------------------------------------------------- |
| `purgeHour` | `3`     | Hour of the day, in UTC and from 0 to 23, from which the nightly purge runs. |

## Load a second event store

A project that also loads another event store, such as `clickhouse`, chooses the default one in its own configuration. The highest `exportPriority` wins, and a provider without one has priority 0:

```ts [antelope.config.ts]
import { defineConfig } from "@antelopejs/interface-core/config";

export default defineConfig({
  name: "my-project",
  modules: {
    "event-store-database": {
      source: {
        type: "package",
        package: "@antelopejs/event-store-database",
        version: "~0.2.0",
      },
      exportPriority: { "@antelopejs/interface-event-store": -1 },
    },
  },
});
```

With `-1`, every other event store the project loads takes over, whatever its name. **A module cannot set its own priority.** Without the line, two providers tie at 0 and the first name in alphabetical order wins.

Changing the default provider moves no event. [Copy them](https://interfaces.antelopejs.com/docs/event-store) with `CopyEventStreams` first.

## Where events are stored

Each stream has a table of its name, with one column per declared field.

| Stream       | Schema                                     | Instance                                     |
| ------------ | ------------------------------------------ | -------------------------------------------- |
| Workspace    | `event-store`, or the one `storedIn` names | One per workspace, named by its id           |
| Project-wide | `event-store`, or the one `storedIn` names | The default one, or the one `storedIn` names |

The module keeps its own notes in the schema `event-store-database`: the declared fields and rollups of each stream, the turns of the nightly purge, the running instances with the [retentions](#retention) they declare, and the [figures of rollups](#rollups).

### Ids on MongoDB

**On MongoDB, an `_id` is unique across all the workspaces of a stream**, because they share one collection. On PostgreSQL, each workspace has its own table, so two of them can hold the same `_id`. The ids that the event store generates never collide.

An `append` that gives an `_id` which another workspace holds stores every other event, then rejects with an error that names the refused `_id`. Give that event another `_id`.

`CopyEventStreams` keeps the `_id` of each event, so a copy to MongoDB can meet the same refusal:

- The other events of the page are stored, then the copy of that stream stops.
- The other streams are copied, then the call rejects with an `AggregateError` that holds the refusal.
- A second run stops at the same event. Purge it from the source, and append it again under another `_id`.

### Indexes

A table has these indexes, for a time field named `at`:

- `at` serves time ranges and the nightly purge.
- `at_id` serves pages ordered by date.
- `<field>_at` serves each `@Filterable()` field, unless it is `json` or marked `@Filterable({ index: false })`.
- Each group of fields in the `indexes` option of the stream gives one index, named by its fields: `["table", "recordId"]` gives `table_recordId`.

`@antelopejs/mongodb` ends each of these indexes with `_id`, so it builds one index for both `at` and `at_id`.

When reads filter on a group and want the newest events first, end the group with the time field, as in `["table", "recordId", "at"]`. PostgreSQL then reads the page from the index in order.

**The module defines the tables of the declared streams while the project starts, and waits for their indexes.** Three missing indexes on 400,000 audit events add about 2 s to a start. The table of a stream declared later is defined at the first call on it.

AntelopeJS stops a project when a module takes more than 120 s to start. A longer build depends on the database:

- `@antelopejs/postgres` builds the indexes in the background. After 90 s, the start goes on and the build continues.
- `@antelopejs/mongodb` builds them as it defines the tables, so the start fails. MongoDB finishes the build anyway, and the next start finds the indexes.

The start also goes on when a background build fails, or when the database module cannot tell, as `@antelopejs/postgres` before 0.4.14. **One line of the log gives the reason.**

When the database refuses the table of a stream, the start logs the error and goes on.

### Long texts

**PostgreSQL refuses an insert when an indexed text still takes more than about 2,700 bytes once compressed.** The `append` call rejects, and the events of that insert are not stored. MongoDB has no such limit.

Mark a field that holds free text, such as an error message, with `@Filterable({ index: false })`. Reads still filter and sort on it, without an index.

A stream that gains the mark keeps its events:

- `@antelopejs/postgres` drops the old index in the background, once the module has defined the table. A long text is refused until then.
- `@antelopejs/mongodb` keeps the old index, because no other index replaces it. It only takes space. To remove it, run this in `mongosh`, here for the field `errorMessage` of the stream `failures`:

```js
db.getCollection("event-store__failures").dropIndex("errorMessage_at__i__id");
```

The collection is named `<schema>__<stream>`, and the index `<field>_<time field>__i__id`. Version 1.9.2 and earlier of `@antelopejs/mongodb` named it `<field>_<time field>__i`. A database that one of them started can hold the index under that name, or under both. `getIndexes()` on the collection lists the names.

### Sorted pages

A page sorted by date reads only its own rows. A page sorted by another indexed field is read from the index of that field.

On MongoDB, a page sorted by a field without an index reads every event that matches: on 200,000 events, 380 ms in descending order and 660 ms in ascending order, and about 10 ms over a range of one day. Give such a read a date range to keep it fast.

### The newest events of several values

`readNewestOfEach` takes one query for up to 500 values, and reads each value from the `<field>_at` index. Here is a list that shows the newest 12 events of each of 30 values, on 1,000,000 events, with the database and the module on the same 4 cores:

| Lists read at once                | PostgreSQL | MongoDB |
| --------------------------------- | ---------- | ------- |
| One list                          | 15 ms      | 13 ms   |
| One list, with one `read` a value | 8 ms       | 10 ms   |
| Ten lists                         | 38 ms      | 42 ms   |
| Ten lists, one `read` a value     | 61 ms      | 118 ms  |

## Rollups

A stream can declare [rollups](https://interfaces.antelopejs.com/docs/event-store): figures for each hour or day, which stay when the events go.

### What a read costs

The first read makes the database count the events. It stores the rows of each day that ended, and of each hour of today that ended at least five minutes ago. **The next reads count only the events since then.** Here is a read of 30 days, on 200,000 events with 200 routes and 26 figures:

| Read                              | PostgreSQL | MongoDB  |
| --------------------------------- | ---------- | -------- |
| `aggregate`, per route            | 265 ms     | 1,515 ms |
| `aggregate`, per day              | 2,782 ms   | 4,531 ms |
| Rollup, per route, the first read | 541 ms     | 2,324 ms |
| Rollup, per route, the next reads | 46 ms      | 41 ms    |
| Rollup, per day, the next reads   | 36 ms      | 36 ms    |

The `aggregate` rows add up 22 calls: one for the 5 plain figures, and one for each of the 21 conditional counts. On PostgreSQL, the 5 plain figures alone take 37 ms per route, as long as a rollup takes. There, declare a rollup for conditional counts, for figures per day, or to keep figures longer than events.

On 2 million events in 30 days, with 25 figures, the first read takes 1.7 s on PostgreSQL.

Every read counts the events of the current hour again. With 112,000 events in that hour and 26 figures, a read takes about 170 ms on PostgreSQL and 0.7 s on MongoDB.

**Declare first the group that reads filter on with `eq`.** Such a read loads only the rows of its value.

**On MongoDB, use `@antelopejs/mongodb` 1.9.4 or later for a rollup with many conditional counts.** With an older version, the same read takes 1.3 to 1.6 s. A rollup that only adds up fields is about as fast with both.

**Reads of the same days of a rollup share one count when one instance gets them together.** A read that arrives while a count runs waits for its end, ten seconds at most, then shares the next count with the others that wait. So a read never misses an event stored before it. With 158,000 new events, 11 reads together take 2.5 s on PostgreSQL and 2.0 s on MongoDB, about as long as one.

Three changes make a read count stored days again:

- An event arrives more than two and a half minutes after its hour ended. Every read counts the day of that event again, until about five minutes after the last such event.
- A `purge` runs, or a `rewrite` of a field that a rollup of the stream groups on, filters on or computes from. The next read counts every day of that workspace again.
- You add a figure to the rollup. The next read counts every day again.

A `restore`, and a `rewrite` of any other field, leave the counts of the stored days as they are.

A read loads one row for each group and each hour or day of its range, so group on values that repeat. Once stored, 18,250 rows (365 days of 50 routes) take 69 ms on PostgreSQL and 88 ms on MongoDB. A day whose rows take more than 15 MB as JSON, about 75,000 groups with 26 figures, is not stored, and every read counts it, because a MongoDB document holds 16 MB.

### What the database counts

The database groups the events and computes the figures, four parts of the range at a time. In these cases, the module reads the events and counts them one by one:

- The events to count cover less than four days, such as those of the current hour, and there are fewer than 2,000 of them, or fewer than 8,000 on MongoDB.
- A count uses `contains` or `notContains`, or compares a text with `lt`, `lte`, `gt` or `gte`.
- A count compares a `json` field with `null`.
- A group, a figure or a count reads an element of a list, as in `items.0`.
- One of the events holds a date outside the years 1 to 9999 in a field that the rollup reads. On MongoDB, a value of another type than its field does the same. The module finds such a value only once the database has grouped the events, so the read pays for both.
- The database module refuses the query. The log says why at the `DEBUG` level.

The nightly purge also counts one by one. **Both ways give the same figures**, except the last digits of a `sum` or an `avg` of decimal numbers, which depend on the order of the additions.

### While a deploy adds a rollup

In a rolling deploy, instances of the previous version go on running after a new one has declared a rollup, or a figure of one. A `purge` and a `rewrite` reach the new rollup whichever instance runs them.

The nightly purge of a previous instance leaves the events of that stream alone, because it would delete them without keeping the new figures. **Events can then stay past their retention**, until a night when an instance of the new version runs the purge.

One case leaves a stored count too low. An instance of the previous version, which knew no rollup of the stream, appends an event more than five minutes after its hour ended, and the new rollup has already counted that hour or that day. To repair the count, call `purge({ to: new Date(0) })` on the stream from an instance of the new version. It deletes no event, and the next read counts again.

### What an append costs

An append of events of the current hour runs the same queries as without a rollup. An append of older events adds one small write for each of their days, at most every two and a half minutes per instance.

### What retention costs

Here is a nightly purge of 130,000 events in 19 days, about 6,800 a day:

| Stream           | PostgreSQL | MongoDB |
| ---------------- | ---------- | ------- |
| Without a rollup | 1.1 s      | 5.7 s   |
| With a rollup    | 2.7 s      | 9.7 s   |

The purge also reads the kept rows of a stream to find its workspaces, which takes 1 s for 366,000 rows on MongoDB.

### What a project must know

- **Keep the clocks of the instances within a minute of each other**, for example with NTP. Otherwise, a read could store the figures of an hour before its last events arrive.
- **A rollup that nobody declares any more still gains rows in `kept_rows`**, and no retention deletes them.
- **Back up `kept_rows` with your data.** It holds the figures whose events are gone, and nothing can compute them again. You can empty `counted_spans` at any time, and the next read counts again.
- Retention, `purge`, `rewrite` and `restore` take turns on the rollups of a workspace. Instances also take turns to store a new or changed declaration of a stream. When an instance dies on its turn, the next one waits up to a minute, so a start can take that much longer.
- `rewrite` erases the old name from the stored figures before it resolves. If an instance dies while it reads the rollup during that rewrite, `counted_spans` can hold the old name until the next night. No read returns it.

## Take over an existing table

Name the stream after the table, and give the schema that holds it in `storedIn`. Declare each field under the name and the type of its column. The schema can hold tables of other modules: their tables, columns, indexes and rows stay as they are, whichever module starts first.

Taking a table over moves no row. It changes the indexes, because `@antelopejs/postgres` drops the ones it built that no definition names any more:

- A single-field index, such as `method`, becomes `method_at`, which still serves a lookup on `method`.
- **A field that is not `@Filterable()` loses its index.**
- A compound index stays as it is when `indexes` lists its fields in the same order. Otherwise it is dropped.

`@antelopejs/mongodb` drops an old index only when an index of the stream replaces it. The old index then has the same name, or it is unique and has the same fields. The indexes that version 1.9.2 or earlier built for `actorId_at` or `table_recordId` are replaced this way. Every other old index stays, such as `method` beside `method_at`.

While another module still declares the table, that declaration wins. This module then reads and writes the table and changes none of its columns or indexes.

If a field has another type than its column, PostgreSQL refuses the table. Every call on that stream rejects, and the other tables of the schema keep working. After a minute, the next call on a stream of that schema tries the table again, and each later try waits twice as long, up to an hour. So the stream recovers without a restart once the cause is gone. During a try, calls on the other tables of the schema can reject too. MongoDB has no column types, so reads return the values as they are stored.

## Retention

Once a night, the module reads the retention of each stream and deletes the events that are too old. A retention can be a number of days, `"forever"`, or a function that answers for each workspace. If no instance runs at `purgeHour`, the first one to run later catches up.

**A night applies the retentions that all the running instances declare**, so a stream or a rollup that only one of them declares is purged too. When two of them declare different retentions, the longer one applies. The purge deletes nothing:

- Of a stream or a rollup that no running instance declares.
- Of a stream or a rollup whose retention a running instance fails to read, unless the failure is about some workspaces only: the others are purged. An instance tries again six hours later.
- Before every running instance has read its retentions for the night. Each one looks every ten minutes whether a night began, and the last `purgeHour` counts when they differ.

One instance purges each stream, and the others that declare the same rollups of it skip it. If that purge fails, an instance tries again six hours after it began. An instance counts as running for an hour after its last check, so one that stops around `purgeHour` can delay the purge by an hour.

**Version 0.2.0 and earlier ones apply their own retentions and share none.** Until every instance runs a later version, one of them can delete events that another instance keeps longer.

The module takes one day at a time. It stores the day's figures in every rollup ever declared, then deletes the events it counted. If an instance dies in between, the next purge goes on, and no figure is lost or counted twice.

The purge finds the workspaces of a stream among the instances of its schema. An instance that no module created with `createInstance` can be read, but the purge does not see it.

## Compatibility

<!-- antelopejs-docs-compat:start -->

| Package                             | Supported | Tested with |
| ----------------------------------- | --------- | ----------- |
| `@antelopejs/interface-core`        | `~0.5.1`  | `0.5.7`     |
| `@antelopejs/interface-database`    | `~0.5.0`  | `0.5.0`     |
| `@antelopejs/interface-event-store` | `~0.1.0`  | `0.1.1`     |

<!-- antelopejs-docs-compat:end -->

## Contributing

`pnpm test` runs the tests of this repository and the conformance suite of the interface, on PostgreSQL and MongoDB at once. It starts PostgreSQL with Testcontainers, so it needs Docker. It downloads MongoDB and starts it as a replica set.

To use servers you already run, set `PG_TEST_URL` and `MONGO_TEST_URL`. The tests drop and create the database `event_store_database_test` on each:

```bash
PG_TEST_URL=postgres://postgres:postgres@localhost:5432/postgres \
MONGO_TEST_URL="mongodb://localhost:27017/?replicaSet=rs0" \
pnpm test
```

The tests refuse a MongoDB that may open fewer than 64,000 files. With Docker, start it with `--ulimit nofile=64000:64000`.

After a build, `pnpm run test:postgres` or `pnpm run test:mongodb` runs one alone.

The tests write rows with the table declarations of `@antelopejs/dms` and `@antelopejs/dms-api`. Keep both at a version that still declares its log table.

Read [CONTRIBUTING.md](./CONTRIBUTING.md) before you open a pull request.

## Part of AntelopeJS

[AntelopeJS](https://github.com/AntelopeJS/antelopejs) is the TypeScript framework where modules depend on contracts and the application chooses the provider, and [AntelopeJS DMS](https://github.com/AntelopeJS/dms) is built on it.

<!-- antelopejs-framework-modules:start -->

| Area         | Contracts                                                                                                                                                                                                                                                                                                                                                                                                                  | Providers                                                                                                                                                                                                                                           |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| API          | [`interface-api`](https://github.com/AntelopeJS/interface-api) · [`interface-api-util`](https://github.com/AntelopeJS/interface-api-util) · [`interface-data-api`](https://github.com/AntelopeJS/interface-data-api)                                                                                                                                                                                                       | [`api`](https://github.com/AntelopeJS/api)                                                                                                                                                                                                          |
| Auth         | [`interface-auth`](https://github.com/AntelopeJS/interface-auth)                                                                                                                                                                                                                                                                                                                                                           | [`auth-jwt`](https://github.com/AntelopeJS/auth-jwt)                                                                                                                                                                                                |
| Database     | [`interface-database`](https://github.com/AntelopeJS/interface-database) · [`interface-database-decorators`](https://github.com/AntelopeJS/interface-database-decorators) · [`interface-database-catalog`](https://github.com/AntelopeJS/interface-database-catalog) · [`interface-mongodb`](https://github.com/AntelopeJS/interface-mongodb) · [`interface-rethinkdb`](https://github.com/AntelopeJS/interface-rethinkdb) | [`postgres`](https://github.com/AntelopeJS/postgres) · [`mysql`](https://github.com/AntelopeJS/mysql) · [`mongodb`](https://github.com/AntelopeJS/mongodb) · [`rethinkdb`](https://github.com/AntelopeJS/rethinkdb)                                 |
| Redis        | [`interface-redis`](https://github.com/AntelopeJS/interface-redis) · [`interface-redis-scheduler`](https://github.com/AntelopeJS/interface-redis-scheduler)                                                                                                                                                                                                                                                                | [`redis`](https://github.com/AntelopeJS/redis)                                                                                                                                                                                                      |
| Email        | [`interface-email`](https://github.com/AntelopeJS/interface-email)                                                                                                                                                                                                                                                                                                                                                         | [`nodemailer`](https://github.com/AntelopeJS/nodemailer) · [`brevo`](https://github.com/AntelopeJS/brevo)                                                                                                                                           |
| File storage | [`interface-file-storage`](https://github.com/AntelopeJS/interface-file-storage)                                                                                                                                                                                                                                                                                                                                           | [`file-storage-local`](https://github.com/AntelopeJS/file-storage-local) · [`file-storage-s3`](https://github.com/AntelopeJS/file-storage-s3)                                                                                                       |
| Payments     | [`interface-payment`](https://github.com/AntelopeJS/interface-payment) · [`interface-subscriptions`](https://github.com/AntelopeJS/interface-subscriptions) · [`interface-stripe`](https://github.com/AntelopeJS/interface-stripe)                                                                                                                                                                                         | [`stripe`](https://github.com/AntelopeJS/stripe) · [`mollie`](https://github.com/AntelopeJS/mollie) · [`checkout-com`](https://github.com/AntelopeJS/checkout-com) · [`payment-subscriptions`](https://github.com/AntelopeJS/payment-subscriptions) |

<!-- antelopejs-framework-modules:end -->

## License

[Apache-2.0](./LICENSE)
