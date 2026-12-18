//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

// C -> Swift Hacks
let SQLITE_STATIC = unsafeBitCast(0, to: sqlite3_destructor_type.self)
let SQLITE_TRANSIENT = unsafeBitCast(-1, to: sqlite3_destructor_type.self)

/// An `sqlite3 *` object.
///
/// - SeeAlso: [SQLite Database Connection Handle](https://sqlite.org/c3ref/sqlite3.html).
public typealias SQLiteDatabaseConnection = OpaquePointer

/// A connection to an [SQLite](https://sqlite.org) database.
///
/// A connection supports SQL statement execution, transactions and savepoints, custom collation sequences, and custom SQL functions.
///
/// ```swift
/// let db = try Database()
/// try db.execute(sql: "create table t1(a);")
/// try db.execute(sql: "insert into t1 default values;")
/// let rowCount: Int = db.prepare(sql: "select count(*) from t1;").scalar()
/// print("t1 has \(rowCount) rows")
/// ```
public final class Database {
	/// The underlying `sqlite3 *` database connection handle.
	let db: SQLiteDatabaseConnection

	/// The connection's custom busy handler.
	var busyHandler: HookContext<BusyHandler>?

	/// The connection's commit hook.
	var commitHook: HookContext<CommitHook>?

	/// The connection's rollback hook.
	var rollbackHook: HookContext<RollbackHook>?

	/// The connection's update hook.
	var updateHook: HookContext<UpdateHook>?

	/// The connection's write-ahead log commit hook.
	var walCommitHook: HookContext<WALCommitHook>?

#if ENABLE_PREUPDATE_HOOK
	/// The connection's pre-update hook.
	var preUpdateHook: HookContext<PreUpdateHook>?
#endif

	/// A compiled SQL statement cached for later use.
	private struct CachedStatement {
		/// The underlying `sqlite3_stmt *` object.
		let stmt: SQLitePreparedStatement
		/// `true` if a `Statement` using `stmt` exists.
		var isInUse = false
	}

	/// Compiled SQL statement cache.
	///
	/// The cache stores `sqlite3_stmt *` objects rather than `Statement` objects, which hold a strong
	/// reference to the database and would create a reference cycle.
	///
	/// Statements cached by ``cacheStatement(sql:)`` or ``withCachedStatement(sql:_:)`` use a
	/// `StaticSQLKey` which can't be equal to a caller's key.
	private var statementCache = [AnyHashable: CachedStatement]()

	/// Creates a connection to a new, empty in-memory database.
	///
	/// The database ceases to exist when the connection is closed.
	///
	/// - Throws: An error if the database could not be created.
	///
	/// - SeeAlso: [In-Memory Databases](https://sqlite.org/inmemorydb.html).
	public convenience init() throws {
		try self.init(temporaryPath: ":memory:")
	}

	/// Creates a connection to a new, empty temporary database.
	///
	/// SQLite keeps a temporary database in memory but may write it to a private temporary
	/// file when it grows, so it can be larger than an in-memory database. The file is deleted
	/// when the connection is closed.
	///
	/// - Throws: An error if the database could not be created.
	///
	/// - Returns: A connection to the temporary database.
	///
	/// - SeeAlso: [Temporary Databases](https://sqlite.org/inmemorydb.html#temp_db).
	public static func temporary() throws -> Database {
		try Database(temporaryPath: "")
	}

	/// Creates a connection to an in-memory or temporary database.
	///
	/// - Parameter path: `:memory:` for an in-memory database or an empty string for a temporary database.
	///
	/// - Throws: An error if the database could not be created.
	private convenience init(temporaryPath path: String) throws {
		// SQLite may be built with SQLITE_OMIT_AUTOINIT, so ensure it is initialized before use
		try SQLite.initialize()
		var db: SQLiteDatabaseConnection?
		let result = sqlite3_open_v2(path, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nil)
		guard result == SQLITE_OK else {
			sqlite3_close(db)
			throw SQLiteError("Error creating temporary database", code: result)
		}
		self.init(rawSQLiteDatabase: db!)
	}

	/// Creates a connection to a read-only database.
	///
	/// - Parameter url: The location of the SQLite database.
	///
	/// - Throws: An error if the database could not be opened.
	public convenience init(readingFrom url: URL) throws {
		// SQLite may be built with SQLITE_OMIT_AUTOINIT, so ensure it is initialized before use
		try SQLite.initialize()
		var db: SQLiteDatabaseConnection?
		try url.withUnsafeFileSystemRepresentation { path in
			let result = sqlite3_open_v2(path, &db, SQLITE_OPEN_READONLY, nil)
			guard result == SQLITE_OK else {
				sqlite3_close(db)
				throw SQLiteError("Error opening database \(url)", code: result)
			}
		}
		self.init(rawSQLiteDatabase: db!)
	}

	/// Creates a connection to a read-write database.
	///
	/// - Parameter url: The location of the SQLite database.
	/// - Parameter create: Whether to create the database if it does not exist.
	///
	/// - Throws: An error if the database could not be opened.
	public convenience init(url: URL, create: Bool = true) throws {
		// SQLite may be built with SQLITE_OMIT_AUTOINIT, so ensure it is initialized before use
		try SQLite.initialize()
		var db: SQLiteDatabaseConnection?
		try url.withUnsafeFileSystemRepresentation { path in
			var flags = SQLITE_OPEN_READWRITE
			if create {
				flags |= SQLITE_OPEN_CREATE
			}

			let result = sqlite3_open_v2(path, &db, flags, nil)
			guard result == SQLITE_OK else {
				sqlite3_close(db)
				throw SQLiteError("Error opening database \(url)", code: result)
			}
		}
		self.init(rawSQLiteDatabase: db!)
	}

	/// Creates a connection to a database from an existing `sqlite3 *` database connection handle.
	///
	/// - Attention: The connection takes ownership of `db`. The result of further use of `db` is undefined.
	///
	/// - Parameter db: An `sqlite3 *` database connection handle.
	public init(rawSQLiteDatabase db: SQLiteDatabaseConnection) {
		self.db = db
	}

	deinit {
		// The write-ahead log commit hook receives the database, so unregister it before
		// finalizing cached statements in case finalizing one commits
		if walCommitHook != nil {
			_ = sqlite3_wal_hook(db, nil, nil)
		}
		for cachedStatement in statementCache.values {
			sqlite3_finalize(cachedStatement.stmt)
		}
		sqlite3_close(db)
	}

	/// `true` if this database is read only, `false` otherwise.
	public var isReadOnly: Bool {
		sqlite3_db_readonly(db, nil) == 1
	}

	/// The rowid of the most recent successful `INSERT` into a rowid table or virtual table.
	public var lastInsertRowid: Int64 {
		get {
			sqlite3_last_insert_rowid(db)
		}
		set {
			sqlite3_set_last_insert_rowid(db, newValue)
		}
	}

	/// The number of rows modified, inserted, or deleted by the most recently completed `INSERT`, `UPDATE` or `DELETE` statement.
	public var changes: Int64 {
		sqlite3_changes64(db)
	}

	/// The total number of rows inserted, modified, or deleted by all `INSERT`, `UPDATE` or `DELETE` statements.
	public var totalChanges: Int64 {
		sqlite3_total_changes64(db)
	}

	/// Interrupts a long-running query.
	public func interrupt() {
		sqlite3_interrupt(db)
	}

	/// `true` if an interrupt is currently in effect
	public var isInterrupted: Bool {
		sqlite3_is_interrupted(db) != 0
	}

	/// Returns the location of the file associated with database schema `schema`.
	///
	/// - Note: The main database has the schema name *main*.
	///
	/// - Parameter schema: The name of the database schema whose location is desired.
	///
	/// - Throws: An error if there is no database schema with the specified name, or if `schema` is a temporary or in-memory database.
	///
	/// - Returns: The URL for the file associated with database schema `schema`.
	public func url(forSchema schema: String = "main") throws -> URL {
		guard let path = sqlite3_db_filename(db, schema) else {
			throw DatabaseError("The database schema \"\(schema)\" does not exist")
		}
		let pathString = String(cString: path)
		guard !pathString.isEmpty else {
			throw DatabaseError("The database schema \"\(schema)\" is a temporary or in-memory database")
		}
		return URL(fileURLWithPath: pathString)
	}

	/// Performs a low-level SQLite database operation.
	///
	/// **Use of this function should be avoided whenever possible.**
	///
	/// - Parameter block: The closure performing the database operation. It receives `db`, the raw `sqlite3 *` database connection handle.
	///
	/// - Throws: Any error thrown in `block`.
	///
	/// - Returns: The value returned by `block`.
	public func withUnsafeRawSQLiteDatabase<T>(_ block: (_ db: SQLiteDatabaseConnection) throws -> T) rethrows -> T {
		return try block(db)
	}
}

extension Database {
	/// Returns a compiled SQL statement.
	///
	/// - Parameter sql: The SQL statement to compile.
	///
	/// - Throws: An error if `sql` could not be compiled.
	///
	/// - Returns: A compiled SQL statement.
	public func prepare(sql: String) throws -> Statement {
		return try Statement(database: self, sql: sql)
	}

	/// Executes an SQL statement.
	///
	/// This is a shortcut for `prepare(sql: sql).execute()`.
	///
	/// - Requires: `sql` does not return any result rows.
	///
	/// - Parameter sql: The SQL statement to execute.
	///
	/// - Throws: An error if `sql` returned any result rows or could not be compiled or executed.
	public func execute(sql: String) throws {
		try prepare(sql: sql).execute()
	}

	/// Executes an SQL statement and applies `block` to each result row.
	///
	/// This is a shortcut for `prepare(sql: sql).results(block)`.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter block: A closure applied to each result row.
	///
	/// - Throws: An error if `sql` could not be compiled or executed.
	public func results(sql: String, _ block: (_ row: Row) throws -> Void) throws {
		try prepare(sql: sql).results(block)
	}

	/// Executes one or more SQL statements and optionally applies `block` to each result row.
	///
	/// Multiple SQL statements are separated with a semicolon (`;`).
	///
	/// - Parameter sql: The SQL statement or statements to execute.
	/// - Parameter block: An optional closure applied to each result row. It receives `row`, a dictionary of returned data keyed by column name, with `nil` for null values.
	///
	/// - Throws: An error if `sql` could not be compiled or executed.
	public func batch(sql: String, _ block: ((_ row: [String: String?]) -> Void)? = nil) throws {
		var result: Int32
		var errmsg: UnsafeMutablePointer<CChar>?
		if let block = block {
			typealias ContextType = (_ row: [String: String?]) -> Void
			let context_ptr = UnsafeMutablePointer<ContextType>.allocate(capacity: 1)
			context_ptr.initialize(to: block)
			defer {
				context_ptr.deinitialize(count: 1)
				context_ptr.deallocate()
			}

			result = sqlite3_exec(db, sql, { (context, count, raw_values, raw_names) -> Int32 in
				let values = UnsafeBufferPointer(start: raw_values, count: Int(count))
				let names = UnsafeBufferPointer(start: raw_names, count: Int(count))

				var row = [String: String?]()
				for i in 0 ..< Int(count) {
					let name = String(cString: names[i].unsafelyUnwrapped)
					if let raw_value = values[i] {
						row[name] = String(cString: raw_value)
					} else {
						row[name] = .some(nil)
					}
				}

				let context_ptr = context.unsafelyUnwrapped.assumingMemoryBound(to: ContextType.self)
				context_ptr.pointee(row)

				return SQLITE_OK
			}, context_ptr, &errmsg)
		} else {
			result = sqlite3_exec(db, sql, nil, nil, &errmsg)
		}
		guard result == SQLITE_OK else {
			guard let errmsg else {
				throw DatabaseError("Error executing SQL")
			}
			let details = String(cString: errmsg)
			sqlite3_free(errmsg)
			throw DatabaseError(message: "Error executing SQL", details: details)
		}
	}
}

extension Database {
	/// Compiles and caches an SQL statement for later use.
	///
	/// Cached statements are compiled with `SQLITE_PREPARE_PERSISTENT`, indicating
	/// to SQLite that they will be retained for a long time.
	///
	/// If a statement was already stored for `key` it is replaced.
	///
	/// SQL known at compile time can instead be cached using ``cacheStatement(sql:)`` or on first
	/// use by ``withCachedStatement(sql:_:)``.
	///
	/// - Parameter sql: The SQL statement to prepare.
	/// - Parameter key: A key used to identify the statement.
	///
	/// - Throws: An error if `sql` could not be compiled.
	public func cacheStatement(sql: String, forKey key: AnyHashable) throws {
		let stmt = try compileStatement(db, sql: sql, flags: UInt32(SQLITE_PREPARE_PERSISTENT))
		removeCachedStatement(forKey: key)
		statementCache[key] = CachedStatement(stmt: stmt)
	}

	/// Removes a cached SQL statement.
	///
	/// If the statement is in use within ``withCachedStatement(forKey:_:)`` it remains usable until no longer referenced.
	///
	/// - Parameter key: The key used to identify the statement.
	///
	/// - Returns: `true` if a statement for `key` was removed, `false` if the key was not present.
	@discardableResult
	public func removeCachedStatement(forKey key: AnyHashable) -> Bool {
		guard let cachedStatement = statementCache.removeValue(forKey: key) else {
			return false
		}
		// An in-use statement is finalized when it is returned to the cache
		if !cachedStatement.isInUse {
			sqlite3_finalize(cachedStatement.stmt)
		}
		return true
	}

	/// Removes all cached SQL statements.
	///
	/// If a statement is in use within ``withCachedStatement(forKey:_:)`` or ``withCachedStatement(sql:_:)`` it remains usable until no longer referenced.
	public func removeAllCachedStatements() {
		let cachedStatements = statementCache
		statementCache.removeAll()
		// An in-use statement is finalized when it is returned to the cache
		for cachedStatement in cachedStatements.values where !cachedStatement.isInUse {
			sqlite3_finalize(cachedStatement.stmt)
		}
	}

	/// Executes the cached SQL statement for `key` and after execution resets the statement.
	///
	/// This method does not clear bound host parameters.
	///
	/// The statement may be used by only one call at a time, and must not be retained outside
	/// `block`.
	///
	/// - Parameter key: The key used to identify the statement.
	/// - Parameter block: A closure performing the statement operation.
	///
	/// - Throws: An error if no statement for the specified key was found or the statement is in use,
	///   any error thrown by `block`, or an error if the statement could not be reset.
	///
	/// - Returns: The value returned by `block`.
	public func withCachedStatement<T>(forKey key: AnyHashable, _ block: (_ statement: Statement) throws -> T) throws -> T {
		guard var cachedStatement = statementCache[key] else {
			throw DatabaseError("No cached statement for key \"\(key)\"")
		}
		guard !cachedStatement.isInUse else {
			throw DatabaseError("Cached statement for key \"\(key)\" is in use")
		}
		cachedStatement.isInUse = true
		statementCache[key] = cachedStatement

		// The statement is returned to the cache and reset when deallocated, including when an error is thrown.
		// Resetting here as well reports any error from the last step or from finishing the statement.
		var statement = Statement(database: self, stmt: cachedStatement.stmt, ownership: .cached(key: key))
		let result = try block(statement)
		try statement.reset()

#if DEBUG
		// A retained statement would remain in use after this method returns
		precondition(isKnownUniquelyReferenced(&statement), "Cached statement for key \"\(key)\" was retained outside the closure passed to withCachedStatement")
#endif

		return result
	}

	/// Returns a cached statement's `sqlite3_stmt *` object when its `Statement` is deallocated.
	///
	/// The statement is reset for later use. If the statement was removed or replaced while it was
	/// in use it is finalized instead.
	///
	/// - Parameter stmt: The `sqlite3_stmt *` object.
	/// - Parameter key: The key used to identify the statement.
	func returnCachedStatement(_ stmt: SQLitePreparedStatement, forKey key: AnyHashable) {
		guard var cachedStatement = statementCache[key], cachedStatement.stmt == stmt else {
			sqlite3_finalize(stmt)
			return
		}
		// Resetting an unfinished statement may commit; the result reflects the last step and is not an error here
		sqlite3_reset(stmt)
		cachedStatement.isInUse = false
		statementCache[key] = cachedStatement
	}
}

/// The key for a statement cached by ``Database/cacheStatement(sql:)`` or ``Database/withCachedStatement(sql:_:)``.
///
/// Keys with the same SQL text are equal even if the text is stored by separate literals.
/// The text is compared and hashed directly without creating a `String`.
private struct StaticSQLKey: Hashable, CustomStringConvertible {
	/// The SQL text.
	let sql: StaticString

	/// Creates a key for `sql`, or returns `nil` if `sql` is stored without a pointer.
	///
	/// A literal consisting of a single Unicode scalar is stored without a pointer.
	init?(_ sql: StaticString) {
		guard sql.hasPointerRepresentation else {
			return nil
		}
		self.sql = sql
	}

	var description: String {
		sql.description
	}

	static func == (lhs: Self, rhs: Self) -> Bool {
		let count = lhs.sql.utf8CodeUnitCount
		guard count == rhs.sql.utf8CodeUnitCount else {
			return false
		}
		// Literals at the same address have the same text
		return lhs.sql.utf8Start == rhs.sql.utf8Start || memcmp(lhs.sql.utf8Start, rhs.sql.utf8Start, count) == 0
	}

	func hash(into hasher: inout Hasher) {
		hasher.combine(bytes: UnsafeRawBufferPointer(start: sql.utf8Start, count: sql.utf8CodeUnitCount))
	}
}

extension Database {
	/// Compiles and caches an SQL statement for later use with ``withCachedStatement(sql:_:)``.
	///
	/// Caching a statement in advance reports errors in `sql`, for example a missing table,
	/// before the statement is used, and avoids compiling it when first used.
	///
	/// If `sql` is already cached this method does nothing. Separate literals with the same
	/// text are the same statement.
	///
	/// - Parameter sql: The SQL statement to prepare.
	///
	/// - Throws: An error if `sql` could not be compiled.
	public func cacheStatement(sql: StaticString) throws {
		_ = try cachedStatementKey(sql: sql)
	}

	/// Executes a cached SQL statement and after execution resets the statement.
	///
	/// The statement is compiled and cached the first time `sql` is used, unless it was cached
	/// in advance by ``cacheStatement(sql:)``, and reused afterwards. Separate literals with the
	/// same text are the same statement.
	///
	/// Because `sql` must be a string literal the number of cached statements is limited by the
	/// number of literals passed to this method, and SQL built using string interpolation can't be
	/// used. To execute SQL created at runtime use ``prepare(sql:)``, or ``cacheStatement(sql:forKey:)``
	/// to cache it explicitly.
	///
	/// ```swift
	/// let count: Int = try db.withCachedStatement(sql: "SELECT count(*) FROM t1 WHERE a = ?;") { statement in
	///     try statement.bind(value: 42, toParameter: 1)
	///     return try statement.scalar()
	/// }
	/// ```
	///
	/// This method does not clear bound host parameters.
	///
	/// The statement may be used by only one call at a time, and must not be retained outside
	/// `block`.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter block: A closure performing the statement operation.
	///
	/// - Throws: An error if `sql` could not be compiled or the statement is in use, any error
	///   thrown by `block`, or an error if the statement could not be reset.
	///
	/// - Returns: The value returned by `block`.
	public func withCachedStatement<T>(sql: StaticString, _ block: (_ statement: Statement) throws -> T) throws -> T {
		try withCachedStatement(forKey: try cachedStatementKey(sql: sql), block)
	}

	/// Removes an SQL statement cached using static SQL.
	///
	/// If the statement is in use within ``withCachedStatement(sql:_:)`` it remains usable until no longer referenced.
	///
	/// - Parameter sql: The SQL statement.
	///
	/// - Returns: `true` if the statement for `sql` was removed, `false` if it was not cached.
	@discardableResult
	public func removeCachedStatement(sql: StaticString) -> Bool {
		// A literal consisting of a single Unicode scalar is never cached
		guard let staticSQLKey = StaticSQLKey(sql) else {
			return false
		}
		return removeCachedStatement(forKey: AnyHashable(staticSQLKey))
	}

	/// Returns the cache key for `sql`, compiling and caching the statement if it isn't cached.
	///
	/// - Parameter sql: The SQL statement.
	///
	/// - Throws: An error if `sql` could not be compiled.
	///
	/// - Returns: The cache key for `sql`.
	private func cachedStatementKey(sql: StaticString) throws -> AnyHashable {
		// A literal consisting of a single Unicode scalar is stored without a pointer,
		// and can't be an SQL statement
		guard let staticSQLKey = StaticSQLKey(sql) else {
			throw DatabaseError("SQL \"\(sql)\" does not contain a statement")
		}
		let key = AnyHashable(staticSQLKey)
		if statementCache[key] == nil {
			let stmt = try compileStatement(db, sql: sql.description, flags: UInt32(SQLITE_PREPARE_PERSISTENT))
			statementCache[key] = CachedStatement(stmt: stmt)
		}
		return key
	}
}
