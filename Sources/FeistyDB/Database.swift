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

/// An [SQLite](https://sqlite.org) database.
///
/// A database supports SQL statement execution, transactions and savepoints, custom collation sequences, and custom SQL functions.
///
/// ```swift
/// let db = try Database()
/// try db.execute(sql: "create table t1(a);")
/// try db.execute(sql: "insert into t1 default values;")
/// let rowCount: Int = db.prepare(sql: "select count(*) from t1;").front()
/// print("t1 has \(rowCount) rows")
/// ```
public final class Database {
	/// The underlying `sqlite3 *` database.
	let db: SQLiteDatabaseConnection

	/// The database's custom busy handler.
	var busyHandler: UnsafeMutablePointer<BusyHandler>?

	/// Prepared statements.
	var preparedStatements = [AnyHashable: Statement]()

	/// Creates a temporary database.
	///
	/// - Parameter inMemory: Whether the temporary database should be created in-memory or on-disk.
	///
	/// - Throws: An error if the database could not be created.
	public init(inMemory: Bool = true) throws {
		var db: SQLiteDatabaseConnection?
		let path = inMemory ? ":memory:" : ""
		let result = sqlite3_open_v2(path, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nil)
		guard result == SQLITE_OK else {
			sqlite3_close(db)
			throw SQLiteError("Error creating temporary database", code: result)
		}

		self.db =  db!
	}

	/// Creates a read-only database from a file.
	///
	/// - Parameter url: The location of the SQLite database.
	///
	/// - Throws: An error if the database could not be opened.
	public init(readingFrom url: URL) throws {
		var db: SQLiteDatabaseConnection?
		try url.withUnsafeFileSystemRepresentation { path in
			let result = sqlite3_open_v2(path, &db, SQLITE_OPEN_READONLY, nil)
			guard result == SQLITE_OK else {
				sqlite3_close(db)
				throw SQLiteError("Error opening database \(url)", code: result)
			}
		}

		self.db = db!
	}

	/// Creates a read-write database from a file.
	///
	/// - Parameter url: The location of the SQLite database.
	/// - Parameter create: Whether to create the database if it does not exist.
	///
	/// - Throws: An error if the database could not be opened.
	public init(url: URL, create: Bool = true) throws {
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

		self.db = db!
	}

	/// Creates a database from an existing `sqlite3 *` database connection handle.
	///
	/// - Attention: The database takes ownership of `db`. The result of further use of `db` is undefined.
	///
	/// - Parameter db: An `sqlite3 *` database connection handle.
	public init(rawSQLiteDatabase db: SQLiteDatabaseConnection) {
		self.db = db

		#if false
			sqlite3_trace_v2(db, UInt32(SQLITE_TRACE_PROFILE), { (T, C, P, X) -> Int32 in
				if T == UInt32(SQLITE_TRACE_PROFILE) {
					// P = sqlite3_stmt
					// X = int64_t*

					let stmt = SQLitePreparedStatement(P)
					let sql = String(cString: sqlite3_sql(stmt))

					if let nanos = X?.assumingMemoryBound(to: Int64.self).pointee {
						let seconds = Double(nanos) / Double(NSEC_PER_SEC)
						print("\"\(sql)\" took \(seconds) sec")
					}

				}

				return 0
			}, nil)
		#endif
	}

	deinit {
		preparedStatements.removeAll()
		sqlite3_close(db)
		busyHandler?.deinitialize(count: 1)
		busyHandler?.deallocate()
	}

	/// `true` if this database is read only, `false` otherwise.
	public lazy var isReadOnly: Bool = {
		return sqlite3_db_readonly(self.db, nil) == 1
	}()

	/// The rowid of the most recent successful `INSERT` into a rowid table or virtual table.
	public var lastInsertRowid: Int64? {
		let rowid = sqlite3_last_insert_rowid(db)
		return rowid != 0 ? rowid : nil
	}

	/// The number of rows modified, inserted or deleted by the most recently completed `INSERT`, `UPDATE` or `DELETE` statement.
	public var changes: Int {
		return Int(sqlite3_changes(db))
	}

	/// The total number of rows inserted, modified or deleted by all `INSERT`, `UPDATE` or `DELETE` statements.
	public var totalChanges: Int {
		return Int(sqlite3_total_changes(db))
	}

	/// Interrupts a long-running query.
	public func interrupt() {
		sqlite3_interrupt(db)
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
		return try block(self.db)
	}
}

extension Database {
	/// Returns the result or error code associated with the most recent `sqlite3_` API call.
	var errorCode: Int32 {
		sqlite3_errcode(self.db)
	}

	/// Returns the result or extended error code associated with the most recent `sqlite3_` API call.
	var extendedErrorCode: Int32 {
		sqlite3_extended_errcode(self.db)
	}

	/// Returns the result or error message associated with the most recent `sqlite3_` API call.
	var errorMessage: String {
		String(cString: sqlite3_errmsg(self.db))
	}
}

extension Database {
	/// Returns `true` if the last `sqlite3_` API call succeeded.
	var success: Bool {
		let result = errorCode
		return result == SQLITE_OK || result == SQLITE_ROW || result == SQLITE_DONE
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
	public func batch(sql: String, _ block: ((_ row: [String: String]) -> Void)? = nil) throws {
		var result: Int32
		var errmsg: UnsafeMutablePointer<Int8>?
		if let block = block {
			let context_ptr = UnsafeMutablePointer<((_ row: [String: String]) -> Void)?>.allocate(capacity: 1)
			context_ptr.initialize(to: block)
			defer {
				context_ptr.deinitialize(count: 1)
				context_ptr.deallocate()
			}

			result = sqlite3_exec(db, sql, { (context, count, raw_values, raw_names) -> Int32 in
				let values = UnsafeMutableBufferPointer<UnsafeMutablePointer<Int8>?>(start: raw_values, count: Int(count))
				let names = UnsafeMutableBufferPointer<UnsafeMutablePointer<Int8>?>(start: raw_names, count: Int(count))

				var row = [String: String]()
				for i in 0 ..< Int(count) {
					let raw_value = values[i].unsafelyUnwrapped
					let value = String(bytesNoCopy: raw_value, length: strlen(raw_value), encoding: .utf8, freeWhenDone: false).unsafelyUnwrapped
					let raw_name = names[i].unsafelyUnwrapped
					let name = String(bytesNoCopy: raw_name, length: strlen(raw_name), encoding: .utf8, freeWhenDone: false).unsafelyUnwrapped
					row[name] = value
				}

				let context_ptr = context.unsafelyUnwrapped.assumingMemoryBound(to: (([String: String]) -> Void).self)
				context_ptr.pointee(row)

				return SQLITE_OK
			}, context_ptr, &errmsg)
		}
		else {
			result = sqlite3_exec(db, sql, nil, nil, &errmsg)
		}
		guard result == SQLITE_OK else {
			let details = errmsg != nil ? String(bytesNoCopy: errmsg.unsafelyUnwrapped, length: strlen(errmsg.unsafelyUnwrapped), encoding: .utf8, freeWhenDone: true).unsafelyUnwrapped : nil
			throw DatabaseError(message: "Error executing SQL", details: details)
		}
	}
}

extension Database {
	/// Possible transaction states for a database.
	public enum TransactionState: Sendable {
		/// No transaction is currently pending.
		case none
		/// The database is currently in a read transaction.
		case read
		/// The database is currently in a write transaction.
		case write
	}

	/// Determines the transaction state of a database.
	///
	/// - Note: If `schema` is `nil` the highest transaction state of any schema is returned.
	///
	/// - Parameter schema: The name of the database schema to query or `nil`.
	///
	/// - Throws: An error if `schema` is not the name of a known schema.
	public func transactionState(_ schema: String? = nil) throws -> TransactionState {
		switch sqlite3_txn_state(db, schema) {
		case SQLITE_TXN_NONE:
			return .none
		case SQLITE_TXN_READ:
			return .read
		case SQLITE_TXN_WRITE:
			return .write
		default:
			throw SQLiteError("Error getting transaction state for schema \(schema ?? "")", takingDescriptionFromDatabase: db)
		}
	}

	/// `true` if this database is in autocommit mode, `false` otherwise.
	///
	/// - SeeAlso: [Test For Auto-Commit Mode](https://www.sqlite.org/c3ref/get_autocommit.html).
	public var isInAutocommitMode: Bool {
		return sqlite3_get_autocommit(db) != 0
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
	/// - Parameter statement: A compiled SQL statement.
	/// - Parameter key: A key used to identify the statement.
	public func setPreparedStatement(_ statement: Statement, forKey key: AnyHashable) {
//		precondition(statement.database.db == self.db)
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
		} catch let error {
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
