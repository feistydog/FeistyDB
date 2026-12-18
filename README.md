# FeistyDB

[![](https://img.shields.io/endpoint?url=https%3A%2F%2Fswiftpackageindex.com%2Fapi%2Fpackages%2Ffeistydog%2FFeistyDB%2Fbadge%3Ftype%3Dswift-versions)](https://swiftpackageindex.com/feistydog/FeistyDB)
[![](https://img.shields.io/endpoint?url=https%3A%2F%2Fswiftpackageindex.com%2Fapi%2Fpackages%2Ffeistydog%2FFeistyDB%2Fbadge%3Ftype%3Dplatforms)](https://swiftpackageindex.com/feistydog/FeistyDB)

A powerful and performant Swift interface to [SQLite](https://sqlite.org) featuring:

- Type-safe and type-agnostic database values.
- [Conversion](#fetch-objects) of result rows and columns to your own types, including JSON.
- Thread-safe synchronous, asynchronous, and `async`/`await` database access.
- Full support for [transactions](#perform-a-transaction) and savepoints.
- Prepared statement caching.
- [Custom SQL functions](#custom-sql-functions), including aggregate and window functions.
- [Custom collating sequences](#custom-collating-sequences).
- Custom commit, rollback, update, WAL commit, and busy handler hooks.
- Custom virtual tables.
- Custom FTS5 tokenizers.
- Optional support for pre-update hooks and [sessions](https://www.sqlite.org/sessionintro.html).

FeistyDB allows fast, easy database access with robust error handling.  It is not a general-purpose object-relational mapper.

## Requirements

Swift 6.2 or later

## Installation

### Swift Package Manager

Add a package dependency to https://github.com/feistydog/FeistyDB in Xcode.

### Manual or Custom Build

1. Clone the [FeistyDB](https://github.com/feistydog/FeistyDB) repository.
2. `swift build`.

### Package Traits

FeistyDB is built atop [CSQLite](https://github.com/sbooth/CSQLite), a Swift package of the SQLite [amalgamation](https://sqlite.org/amalgamation.html) with the [carray](https://www.sqlite.org/carray.html), [decimal](https://sqlite.org/src/file/ext/misc/decimal.c), [ieee754](https://sqlite.org/src/file/ext/misc/ieee754.c), [series](https://sqlite.org/src/file/ext/misc/series.c), [sha3](https://sqlite.org/src/file/ext/misc/shathree.c), and [uuid](https://sqlite.org/src/file/ext/misc/uuid.c) extensions added.

Features may be enabled or disabled using package traits.

| Package Trait | Default | Enables | SQLite Option |
| --- | :---: | --- | --- |
| ENABLE_DATABASE_CONCURRENCY | Y | `DatabaseActor`; `DatabaseQueue` and `DatabaseReadQueue` on platforms where Dispatch is available | [SQLITE_THREADSAFE=2](https://sqlite.org/threadsafe.html) |
| ENABLE_COLUMN_METADATA | | `Statement.databaseName(ofColumn:)`, `tableName(ofColumn:)`, and `originName(ofColumn:)` | [SQLITE_ENABLE_COLUMN_METADATA](https://sqlite.org/compile.html#enable_column_metadata) |
| ENABLE_NORMALIZE | | `Statement.normalizedSQL` | [SQLITE_ENABLE_NORMALIZE](https://sqlite.org/compile.html#enable_normalize) |
| ENABLE_PREUPDATE_HOOK | | `Database.setPreUpdateHook(_:)` and `PreUpdateChange` | [SQLITE_ENABLE_PREUPDATE_HOOK](https://sqlite.org/c3ref/preupdate_blobwrite.html) |
| ENABLE_SESSION | | `Session`, `Changeset`, `Changegroup`, and related types | [SQLITE_ENABLE_SESSION](https://sqlite.org/sessionintro.html) |

`ENABLE_DATABASE_CONCURRENCY` enables the CSQLite `THREADSAFE_MULTITHREAD` trait; the other traits enable the CSQLite trait of the same name.

> [!NOTE]
> The `ENABLE_SESSION` trait also enables the `ENABLE_PREUPDATE_HOOK` trait.

To enable a trait, list it in the package dependency along with the default traits:

```swift
.package(url: "https://github.com/feistydog/FeistyDB", from: "…", traits: [.defaults, "ENABLE_SESSION"])
```

Listing traits without `.defaults` disables the default traits, including `ENABLE_DATABASE_CONCURRENCY`.

When building FeistyDB directly, use `swift build --traits ENABLE_SESSION`.

#### SQLite Configuration

FeistyDB uses CSQLite's default traits, which reflect the SQLite [recommended compile-time options](https://sqlite.org/compile.html#recommended_compile_time_options), with one addition: the `ENABLE_DATABASE_CONCURRENCY` trait enables `THREADSAFE_MULTITHREAD` (`SQLITE_THREADSAFE=2`), which `DatabaseQueue`, `DatabaseReadQueue`, and `DatabaseActor` require.

Without `ENABLE_DATABASE_CONCURRENCY`, SQLite is built in single-thread mode (`SQLITE_THREADSAFE=0`) unless another package requests a thread-safe mode. In single-thread mode SQLite must only be used from one thread at a time, including when using separate `Database` instances. To use single-thread mode, disable the default traits:

```swift
.package(url: "https://github.com/feistydog/FeistyDB", from: "…", traits: [])
```

To change other SQLite options, add CSQLite as a direct dependency and enable the [traits](https://github.com/sbooth/CSQLite#customization) you need. Traits are combined across all packages in the build, so enabling a CSQLite trait in your package enables it for FeistyDB too. If a package requests `THREADSAFE_SERIALIZED`, it takes precedence over FeistyDB's multi-thread mode.

#### WebAssembly

FeistyDB builds for WebAssembly using a [Swift SDK for WebAssembly](https://www.swift.org/documentation/articles/wasm-getting-started.html). On WASI some features are unavailable or behave differently:

- `DatabaseQueue` and `DatabaseReadQueue` are unavailable because Dispatch is unavailable. Use `DatabaseActor` for asynchronous access.
- [WAL mode](https://sqlite.org/wal.html) is unavailable because SQLite doesn't support shared memory on WASI. `pragma journal_mode=wal` leaves the journal mode unchanged.
- SQLite locks databases using a lock file ([`unix-dotfile`](https://sqlite.org/vfs.html)), so only one connection can hold a lock on a database at a time. While one connection is reading or writing, other connections to the same database, including readers, get `SQLITE_BUSY`.
- SQLite extensions can't be loaded at run time.
- Databases can only be opened in host directories the WebAssembly runtime makes available, which may not include the temporary directory.

## Quick Start

```swift
// Create an in-memory database
let db = try Database()

// Create a table
try db.execute(sql: "CREATE TABLE t1(a,b);")

// Insert a row
try db.execute(sql: "INSERT INTO t1(a,b) VALUES (?,?);", 
               parameterValues: [33, "lulu"])

// Retrieve the values
try db.results(sql: "SELECT a,b FROM t1;") { row in
    let a: Int = try row.value(at: 0)
    let b: String = try row.value(at: 1)
}
```

### Segue to Thread Safety

By default FeistyDB builds SQLite in [multi-thread mode](https://sqlite.org/threadsafe.html), which avoids the cost of locking inside SQLite. Separate `Database` instances may be used on different threads at the same time, but a single `Database` instance may only be accessed from one thread or dispatch queue at a time.

Most applications should not create a `Database` directly but instead should use a `DatabaseActor` or a `DatabaseQueue`, both of which serialize access to a database.

```swift
// Create an actor serializing access to an in-memory database
let dbActor = try DatabaseActor()

// Perform a database access
let count = try await dbActor.perform { db in
    try db.prepare(sql: "SELECT count(*) FROM t1;").scalar() as Int
}
```

Database work inside the actor should not suspend because an `await` during an open transaction allows other tasks to execute statements as part of that transaction. For this reason `perform`, `transaction`, `readTransaction`, and `savepoint` take synchronous blocks.

`DatabaseQueue` provides the same serialization using a dispatch queue.

```swift
// Create a queue serializing access to an in-memory database
let dbQueue = try DatabaseQueue(label: "myapp.database-isolation-queue")
```

This creates a queue which may be used from multiple threads or dispatch queues safely. The queue serializes access to the database ensuring only a single operation occurs at a time. Database operations may be performed synchronously or asynchronously.

```swift
// Perform a synchronous database access
try dbQueue.sync { db in
    // Do something with `db`
}

// Perform an asynchronous database access
dbQueue.async { db in
    // Do something with `db`
} completion: { result in
    // Handle any errors that occurred
}
```

For databases using [Write-Ahead Logging](https://www.sqlite.org/wal.html) concurrent reading and writing is supported. Multiple read operations may be performed simultaneously using more than one `DatabaseReadQueue` instance.  Write operations must always be confined to a single `DatabaseQueue`.  A typical usage pattern is one global `DatabaseQueue` instance used for writing located in the application's delegate, with `DatabaseReadQueue` instances located in individual view or window controllers.  When used with long-running read transactions each `DatabaseReadQueue` maintains a separate, consistent snapshot of the database that may be updated in response to database changes.

## Design

The core of FeistyDB is the types `Database`, `Statement`, and `Row`.

- `Database` is an SQLite database.

- `Statement` is a compiled SQL statement.

- `Row` is a single result row.

The fundamental type for native database values is `DatabaseValue`.

- `DatabaseValue` contains an integer, floating-point, text, BLOB, or null value.

Type-safe access to database values is provided by types adopting the `ColumnConvertible` protocol.

- `ColumnConvertible` is a type that can be initialized from a column in a result row.

SQL parameter binding is provided by types adopting the `ParameterBindable` protocol.

- `ParameterBindable` is a type that can bind its value to an SQL parameter.

General object storage is provided by types adopting the `DatabaseSerializable` protocol.

- `DatabaseSerializable` is a type that can be serialized to and deserialized from a database column.

Conversions that are not a type's own, or for types you don't control, are provided by converter values.

- `ColumnConverter` converts a column to a type, for example a `Date` stored as seconds since 1970 or a `Codable` type stored as JSON.
- `ParameterBinder` binds a value of a type to an SQL parameter.
- `RowConverter` converts a result row to a type. A type adopting `RowConvertible` provides its own `RowConverter`.

Serialized access to a database is provided by `DatabaseActor` and `DatabaseQueue`.

- `DatabaseActor` serializes work on a database using Swift concurrency.
- `DatabaseQueue` serializes work items on a database using a dispatch queue.
- `DatabaseReadQueue` serializes read operations on a database using a dispatch queue.

## Examples

### Create an In-Memory Database

```swift
let db = try Database()
```

This creates a database for use on a single thread or dispatch queue only. Most applications should not create a `Database` directly but instead should use a thread-safe `DatabaseQueue`.

### Create a Table

```swift
try db.execute(sql: "CREATE TABLE t1(a,b);")
```

The created table *t1* has two columns, *a* and *b*.

### Insert Data

```swift
for i in 0..<5 {
    try db.execute(sql: "INSERT INTO t1(a,b) VALUES (?,?);",
                   parameterValues: [2*i, 2*i+1])
}
```
SQL parameters are passed as a sequence or series of values.  Named parameters are also supported.

```swift
try db.execute(sql: "INSERT INTO t1(a,b) VALUES (:a,:b);",
               parameters: [":a": 100, ":b": 404])
```

### Insert Data Efficiently

Rather than parsing SQL each time a statement is executed, it is more efficient to prepare a statement and reuse it.

```swift
let s = try db.prepare(sql: "INSERT INTO t1(a,b) VALUES (?,?);")
for i in 0..<5 {
    try s.bind(parameterValues: [2*i, 2*i+1])
    try s.execute()
    try s.reset()
    try s.clearBindings()
}
```

### Fetch Data

The closure passed to `results(sql:)` will be called with each result row.

```swift
try db.results(sql: "SELECT * FROM t1;") { row in
    let x: Int = try row.value(at: 0)
    let y: Int? = try row.value(at: 1)
}
```

*row* is a `Row` instance.

A statement returning a single value may use `scalar()`.

```swift
let count: Int = try db.prepare(sql: "SELECT count(*) FROM t1;").scalar()
```

### Fetch Objects

A type adopting `RowConvertible` can be created directly from result rows.

```swift
struct Point: RowConvertible {
    let x: Int
    let y: Int?

    init(row: Row) throws {
        x = try row.value(at: 0)
        y = try row.value(at: 1)
    }
}

let points = try db.query(RowConverter<Point>.default, sql: "SELECT a,b FROM t1;")
```

Columns may be converted using a `ColumnConverter`.

```swift
let created: Date = try row.value(named: "created", using: .timeIntervalSince1970)
let settings: Settings? = try row.value(named: "settings", using: .json())
```

### Perform a Transaction

```swift
let count = try db.transaction { db, action in
    try db.execute(sql: "DELETE FROM items WHERE expired = 1;")
    if db.changes > 1_000 {
        // The default action is .commit
        action = .rollback
    }
    return db.changes
}
```

Database transactions may also be performed asynchronously using `DatabaseQueue`.

```swift
dbQueue.asyncTransaction { db, _ in
    try db.execute(sql: "DELETE FROM items WHERE expired = 1;")
    return db.changes
} completion: { result in
    switch result {
    case .success(let count):
        print("Deleted \(count) items")
    case .failure(let error):
        print("Transaction failed: \(error)")
    }
}
```

### Custom SQL Functions

```swift
let rot13Mapping: [Character: Character] = [
    "A": "N", "B": "O", "C": "P", "D": "Q", "E": "R", "F": "S", "G": "T", "H": "U", "I": "V", "J": "W", "K": "X", "L": "Y", "M": "Z",
    "N": "A", "O": "B", "P": "C", "Q": "D", "R": "E", "S": "F", "T": "G", "U": "H", "V": "I", "W": "J", "X": "K", "Y": "L", "Z": "M",
    "a": "n", "b": "o", "c": "p", "d": "q", "e": "r", "f": "s", "g": "t", "h": "u", "i": "v", "j": "w", "k": "x", "l": "y", "m": "z",
    "n": "a", "o": "b", "p": "c", "q": "d", "r": "e", "s": "f", "t": "g", "u": "h", "v": "i", "w": "j", "x": "k", "y": "l", "z": "m"]

try db.addFunction("rot13", arity: 1) { values in
    let value = values.first.unsafelyUnwrapped
    switch value {
        case .text(let s):
            return .text(String(s.map { rot13Mapping[$0] ?? $0 }))
        default:
            return value
    }
}
```

*rot13* can now be used just like any other [SQL function](https://www.sqlite.org/lang_corefunc.html).

```swift
let s = try db.prepare(sql: "INSERT INTO t1(a) VALUES (rot13(?));")
```

### Custom Collating Sequences

```swift
try db.addCollation("localized_compare", { (lhs, rhs) -> ComparisonResult in
    return lhs.localizedCompare(rhs)
})
```

*localized_compare* is now available as a [collating sequence](https://www.sqlite.org/c3ref/create_collation.html).

```swift
let s = try db.prepare(sql: "SELECT * FROM t1 ORDER BY a COLLATE localized_compare;")
```

## Documentation

The [latest documentation](https://swiftpackageindex.com/feistydog/FeistyDB/main/documentation/feistydb) is hosted by [Swift Package Index](https://swiftpackageindex.com/).

All public classes, structs, and functions should be documented. If you notice a documentation shortcoming please [open a new issue](https://github.com/feistydog/FeistyDB/issues/new/choose).

## License

FeistyDB is released under the [MIT License](LICENSE.txt).
