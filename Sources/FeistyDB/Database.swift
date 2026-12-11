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
/// let rowCount: Int = db.prepare(sql: "select count(*) from t1;").front()
/// print("t1 has \(rowCount) rows")
/// ```
public final class Database {
	/// The database connection.
	let connection: ConnectionHandle

	/// The `sqlite3 *` database connection handle.
	var db: SQLiteDatabaseConnection {
		connection.db
	}

	/// The database's custom busy handler.
	var busyHandler: HookContext<BusyHandler>?

	/// The database's commit hook.
	var commitHook: HookContext<CommitHook>?

	/// The database's rollback hook.
	var rollbackHook: HookContext<RollbackHook>?

	/// The database's update hook.
	var updateHook: HookContext<UpdateHook>?

	/// The database's write-ahead log commit hook.
	var walCommitHook: HookContext<WALCommitHook>?

#if ENABLE_PREUPDATE_HOOK
	/// The database's pre-update hook.
	var preUpdateHook: HookContext<PreUpdateHook>?
#endif

	/// Prepared statements.
	var preparedStatements = [AnyHashable: Statement]()

	/// Creates a connection to a temporary database.
	///
	/// - Parameter inMemory: Whether the temporary database should be created in-memory or on-disk.
	///
	/// - Throws: An error if the database could not be created.
	public convenience init(inMemory: Bool = true) throws {
		var db: SQLiteDatabaseConnection?
		let path = inMemory ? ":memory:" : ""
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
	/// This is the designated initializer, which every other initializer calls after opening a connection.
	///
	/// - Attention: The database takes ownership of `db`. The result of further use of `db` is undefined.
	///
	/// - Parameter db: An `sqlite3 *` database connection handle.
	public init(rawSQLiteDatabase db: SQLiteDatabaseConnection) {
		self.connection = ConnectionHandle(db)
	}

	deinit {
		// The write-ahead log commit hook receives the database, so unregister it before
		// releasing cached statements because finalizing an unfinished statement can commit
		if walCommitHook != nil {
			_ = sqlite3_wal_hook(db, nil, nil)
		}
		preparedStatements.removeAll()
		// Statements keep the connection open after the database is deallocated.
		// Hook contexts stored in properties are released with the database, so unregister them.
		if busyHandler != nil {
			_ = sqlite3_busy_handler(db, nil, nil)
		}
		if commitHook != nil {
			_ = sqlite3_commit_hook(db, nil, nil)
		}
		if rollbackHook != nil {
			_ = sqlite3_rollback_hook(db, nil, nil)
		}
		if updateHook != nil {
			_ = sqlite3_update_hook(db, nil, nil)
		}
		if walCommitHook != nil {
			_ = sqlite3_wal_hook(db, nil, nil)
		}
#if ENABLE_PREUPDATE_HOOK
		if preUpdateHook != nil {
			_ = sqlite3_preupdate_hook(db, nil, nil)
		}
#endif
	}

	/// `true` if this database is read only, `false` otherwise.
	public lazy var isReadOnly: Bool = {
		return sqlite3_db_readonly(db, nil) == 1
	}()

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

	/// Returns the location of the file associated with database `name`.
	///
	/// - Note: The main database file has the name *main*.
	///
	/// - Parameter name: The name of the attached database whose location is desired.
	///
	/// - Throws: An error if there is no attached database with the specified name, or if `name` is a temporary or in-memory database.
	///
	/// - Returns: The URL for the file associated with database `name`.
	public func url(forDatabase name: String = "main") throws -> URL {
		guard let path = sqlite3_db_filename(db, name) else {
			throw DatabaseError("The database \"\(name)\" does not exist")
		}
		let pathString = String(cString: path)
		guard !pathString.isEmpty else {
			throw DatabaseError("The database \"\(name)\" is a temporary or in-memory database")
		}
		return URL(fileURLWithPath: pathString)
	}

	/// Performs a low-level SQLite database operation.
	///
	/// **Use of this function should be avoided whenever possible.**
	///
	/// - Parameter block: The closure performing the database operation.
	/// - Parameter db: The raw `sqlite3 *` database connection handle.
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
	/// - Parameter row: A result row of returned data.
	///
	/// - Throws: An error if `sql` could not be compiled or executed.
	public func results(sql: String, _ block: ((_ row: Row) throws -> ())) throws {
		try prepare(sql: sql).results(block)
	}

	/// Executes one or more SQL statements and optionally applies `block` to each result row.
	///
	/// Multiple SQL statements are separated with a semicolon (`;`).
	///
	/// - Parameter sql: The SQL statement or statements to execute.
	/// - Parameter block: An optional closure applied to each result row.
	/// - Parameter row: A dictionary of returned data keyed by column name.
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
	/// Compiles and stores an SQL statement for later use.
	///
	/// - Parameter sql: The SQL statement to prepare.
	/// - Parameter key: A key used to identify the statement.
	///
	/// - Throws: An error if `sql` could not be compiled.
	///
	/// - Returns: A compiled SQL statement.
	public func prepareStatement(sql: String, forKey key: AnyHashable) throws {
		preparedStatements[key] = try prepare(sql: sql)
	}

	/// Returns the compiled SQL statement for `key`.
	///
	/// - Parameter key: The key used to identify the statement.
	///
	/// - Returns: A compiled SQL statement or `nil` if no statement for the specified key was found.
	public func preparedStatement(forKey key: AnyHashable) -> Statement? {
		return preparedStatements[key]
	}

	/// Stores a compiled SQL statement for later use.
	///
	/// - Requires: `statement` was compiled by this database.
	///
	/// - Parameter statement: A compiled SQL statement.
	/// - Parameter key: A key used to identify the statement.
	public func setPreparedStatement(_ statement: Statement, forKey key: AnyHashable) {
		preparedStatements[key] = statement
	}

	/// Removes a compiled SQL statement.
	///
	/// - Parameter key: The key used to identify the statement.
	///
	/// - Returns: The statement that was removed, or `nil` if the key was not present.
	public func removePreparedStatement(forKey key: AnyHashable) -> Statement? {
		return preparedStatements.removeValue(forKey: key)
	}

	/// Executes the compiled SQL statement for `key` and after execution resets the statement.
	///
	/// This method does not clear bound host parameters.
	///
	/// - Parameter key: The key used to identify the statement.
	/// - Parameter block: A closure performing the statement operation.
	/// - Parameter statement: A `Statement` used for statement access within `block`.
	///
	/// - Throws: An error if no statement for the specified key was found, any error thrown by `block`, or an error if the statement could not be reset.
	///
	/// - Returns: The value returned by `block`.
	public func withPreparedStatement<T>(forKey key: AnyHashable, _ block: (_ statement: Statement) throws -> T) throws -> T {
		guard let statement = preparedStatements[key] else {
			throw DatabaseError("No prepared statement for key \"\(key)\"")
		}
		do {
			let result = try block(statement)
			try statement.reset()
			return result
		} catch {
			try? statement.reset()
			throw error
		}
	}

	/// Returns or stores the compiled SQL statement for `key`.
	///
	/// - Parameter key: The key used to identify the statement.
	public subscript(key: AnyHashable) -> Statement? {
		get {
			return preparedStatements[key]
		}
		set(newValue) {
			preparedStatements[key] = newValue
		}
	}
}
