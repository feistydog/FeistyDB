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
	/// The underlying `sqlite3 *` database connection handle.
	let connection: SQLiteDatabaseConnection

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
		var connection: SQLiteDatabaseConnection?
		let path = inMemory ? ":memory:" : ""
		let result = sqlite3_open_v2(path, &connection, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nil)
		guard result == SQLITE_OK else {
			sqlite3_close(connection)
			throw SQLiteError("Error creating temporary database", code: result)
		}

		self.connection =  connection!
	}

	/// Creates a read-only database from a file.
	///
	/// - Parameter url: The location of the SQLite database.
	///
	/// - Throws: An error if the database could not be opened.
	public init(readingFrom url: URL) throws {
		var connection: SQLiteDatabaseConnection?
		try url.withUnsafeFileSystemRepresentation { path in
			let result = sqlite3_open_v2(path, &connection, SQLITE_OPEN_READONLY, nil)
			guard result == SQLITE_OK else {
				sqlite3_close(connection)
				throw SQLiteError("Error opening database \(url)", code: result)
			}
		}

		self.connection = connection!
	}

	/// Creates a read-write database from a file.
	///
	/// - Parameter url: The location of the SQLite database.
	/// - Parameter create: Whether to create the database if it does not exist.
	///
	/// - Throws: An error if the database could not be opened.
	public init(url: URL, create: Bool = true) throws {
		var connection: SQLiteDatabaseConnection?
		try url.withUnsafeFileSystemRepresentation { path in
			var flags = SQLITE_OPEN_READWRITE
			if create {
				flags |= SQLITE_OPEN_CREATE
			}

			let result = sqlite3_open_v2(path, &connection, flags, nil)
			guard result == SQLITE_OK else {
				sqlite3_close(connection)
				throw SQLiteError("Error opening database \(url)", code: result)
			}
		}

		self.connection = connection!
	}

	/// Creates a database from an existing `sqlite3 *` database connection handle.
	///
	/// - Attention: The database takes ownership of `connection`. The result of further use of `connection` is undefined.
	///
	/// - Parameter connection: An `sqlite3 *` database connection handle.
	public init(rawSQLiteDatabase connection: SQLiteDatabaseConnection) {
		self.connection = connection

		#if false
			sqlite3_trace_v2(connection, UInt32(SQLITE_TRACE_PROFILE), { (T, C, P, X) -> Int32 in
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
		sqlite3_close(connection)
		busyHandler?.deinitialize(count: 1)
		busyHandler?.deallocate()
	}

	/// `true` if this database is read only, `false` otherwise.
	public lazy var isReadOnly: Bool = {
		return sqlite3_db_readonly(self.connection, nil) == 1
	}()

	/// The rowid of the most recent successful `INSERT` into a rowid table or virtual table.
	public var lastInsertRowid: Int64? {
		let rowid = sqlite3_last_insert_rowid(connection)
		return rowid != 0 ? rowid : nil
	}

	/// The number of rows modified, inserted or deleted by the most recently completed `INSERT`, `UPDATE` or `DELETE` statement.
	public var changes: Int {
		return Int(sqlite3_changes(connection))
	}

	/// The total number of rows inserted, modified or deleted by all `INSERT`, `UPDATE` or `DELETE` statements.
	public var totalChanges: Int {
		return Int(sqlite3_total_changes(connection))
	}

	/// Interrupts a long-running query.
	public func interrupt() {
		sqlite3_interrupt(connection)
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
		guard let path = sqlite3_db_filename(connection, name) else {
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
	/// - Parameter connection: The raw `sqlite3 *` database connection handle.
	///
	/// - Throws: Any error thrown in `block`.
	///
	/// - Returns: The value returned by `block`.
	public func withUnsafeRawSQLiteDatabase<T>(_ block: (_ connection: SQLiteDatabaseConnection) throws -> T) rethrows -> T {
		return try block(self.connection)
	}
}

extension Database {
	/// Returns the result or error code associated with the most recent `sqlite3_` API call.
	var errorCode: Int32 {
		sqlite3_errcode(self.connection)
	}

	/// Returns the result or extended error code associated with the most recent `sqlite3_` API call.
	var extendedErrorCode: Int32 {
		sqlite3_extended_errcode(self.connection)
	}

	/// Returns the result or error message associated with the most recent `sqlite3_` API call.
	var errorMessage: String {
		String(cString: sqlite3_errmsg(self.connection))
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

			result = sqlite3_exec(connection, sql, { (context, count, raw_values, raw_names) -> Int32 in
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
			result = sqlite3_exec(connection, sql, nil, nil, &errmsg)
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
		switch sqlite3_txn_state(connection, schema) {
		case SQLITE_TXN_NONE:
			return .none
		case SQLITE_TXN_READ:
			return .read
		case SQLITE_TXN_WRITE:
			return .write
		default:
			throw SQLiteError("Error getting transaction state for schema \(schema ?? "")", takingDescriptionFromDatabase: connection)
		}
	}

	/// `true` if this database is in autocommit mode, `false` otherwise.
	///
	/// - SeeAlso: [Test For Auto-Commit Mode](https://www.sqlite.org/c3ref/get_autocommit.html).
	public var isInAutocommitMode: Bool {
		return sqlite3_get_autocommit(connection) != 0
	}
}

extension Database {
	/// Possible database transaction types.
	///
	/// - SeeAlso: [Transactions in SQLite](https://sqlite.org/lang_transaction.html).
	public enum TransactionType: Sendable {
		/// A deferred transaction.
		case deferred
		/// An immediate transaction.
		case immediate
		/// An exclusive transaction.
		case exclusive
	}

	/// Begins a database transaction.
	///
	/// - Note: Database transactions may not be nested.
	///
	/// - Parameter type: The type of transaction to initiate.
	///
	/// - Throws: An error if the transaction could not be started.
	///
	/// - SeeAlso: [BEGIN TRANSACTION](https://sqlite.org/lang_transaction.html).
	public func begin(type: TransactionType = .deferred) throws {
		let sql: String
		switch type {
		case .deferred:		sql = "BEGIN DEFERRED TRANSACTION;"
		case .immediate:	sql = "BEGIN IMMEDIATE TRANSACTION;"
		case .exclusive:	sql = "BEGIN EXCLUSIVE TRANSACTION;"
		}

		guard sqlite3_exec(connection, sql, nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error beginning transaction", takingDescriptionFromDatabase: connection)
		}
	}

	/// Rolls back the active database transaction.
	///
	/// - Throws: An error if the transaction could not be rolled back or there is no active transaction.
	public func rollback() throws {
		guard sqlite3_exec(connection, "ROLLBACK;", nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error rolling back", takingDescriptionFromDatabase: connection)
		}
	}

	/// Commits the active database transaction.
	///
	/// - Throws: An error if the transaction could not be committed or there is no active transaction.
	public func commit() throws {
		guard sqlite3_exec(connection, "COMMIT;", nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error committing", takingDescriptionFromDatabase: connection)
		}
	}

	/// The action taken to end a transaction when its block returns.
	public enum TransactionAction: Sendable {
		/// Commit the transaction when the block returns (the default).
		case commit
		/// Roll back the transaction when the block returns.
		case rollback
	}

	/// A series of database actions grouped into a transaction.
	///
	/// - Parameter database: A `Database` used for database access within the block.
	/// - Parameter action: Set to `.rollback` to roll the transaction back; defaults to `.commit`.
	///
	/// - Returns: The value to return from the transaction.
	public typealias TransactionBlock<T> = (_ database: Database, _ action: inout TransactionAction) throws -> T

	/// Performs a transaction on the database.
	///
	/// - Parameter type: The type of transaction to perform.
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the transaction could not be started, rolled back, or committed.
	///
	/// - Returns: The result of the transaction.
	///
	/// - Important: The transaction commits unless `action` is set to `.rollback` or `block` throws an error.
	///   If `block` throws an error the transaction is rolled back and the error is re-thrown.
	/// - Note: If an error occurs committing the transaction a rollback is attempted and the error is re-thrown.
	public func transaction<T>(type: Database.TransactionType = .deferred, _ block: TransactionBlock<T>) throws -> T {
		try begin(type: type)
		do {
			var action = TransactionAction.commit
			let result = try block(self, &action)
			switch action {
			case .commit:
				try commit()
			case .rollback:
				try rollback()
			}
			return result
		} catch let error {
			if !isInAutocommitMode {
				try? rollback()
			}
			throw error
		}
	}
}

extension Database {
	/// Begins a long-running read transaction on the database.
	///
	/// This is equivalent to the SQL `BEGIN DEFERRED TRANSACTION;`.
	///
	/// - Throws: An error if the transaction could not be started.
	public func beginReadTransaction() throws {
		try begin(type: .deferred)
	}

	/// Ends a long-running read transaction on the database.
	///
	/// This is equivalent to the SQL `ROLLBACK;`.
	///
	/// - Throws: An error if the transaction could not be rolled back.
	public func endReadTransaction() throws {
		try rollback()
	}

	/// Updates a long-running read transaction to make the latest database changes visible.
	///
	/// If there is an active read transaction it is ended before beginning a new read transaction.
	///
	/// - Throws: An error if the transaction could not be started.
	public func updateReadTransaction() throws {
		if !isInAutocommitMode {
			try rollback()
		}
		try beginReadTransaction()
	}

	/// A series of database read actions grouped into a read transaction.
	///
	/// - Parameter database: A `Database` used for database access within the block.
	///
	/// - Returns: The value to return from the transaction.
	public typealias ReadTransactionBlock<T> = (_ database: Database) throws -> T

	/// Performs a read transaction on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the transaction could not be started or rolled back.
	///
	/// - Returns: The result of the transaction.
	///
	/// - Note: If `block` throws an error the transaction is rolled back and the error is re-thrown.
	public func readTransaction<T>(_ block: ReadTransactionBlock<T>) throws -> T {
		try begin(type: .deferred)
		do {
			let result = try block(self)
			try rollback()
			return result
		} catch let error {
			if !isInAutocommitMode {
				try? rollback()
			}
			throw error
		}
	}
}

extension Database {
	/// Begins a database savepoint.
	///
	/// - Note: Savepoints may be nested.
	///
	/// - Parameter name: The name of the savepoint.
	///
	/// - Throws: An error if the savepoint could not be started.
	///
	/// - SeeAlso: [SAVEPOINT](https://sqlite.org/lang_savepoint.html).
	public func begin(savepoint name: String) throws {
		guard sqlite3_exec(connection, "SAVEPOINT '\(name)';", nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error creating savepoint", takingDescriptionFromDatabase: connection)
		}
	}

	/// Rolls back a database savepoint.
	///
	/// - Parameter name: The name of the savepoint.
	///
	/// - Throws: An error if the savepoint could not be rolled back or does not exist.
	public func rollback(to name: String) throws {
		guard sqlite3_exec(connection, "ROLLBACK TO '\(name)';", nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error rolling back savepoint", takingDescriptionFromDatabase: connection)
		}
	}

	/// Releases (commits) a database savepoint.
	///
	/// - Note: Changes are not saved until the outermost transaction is released or committed.
	///
	/// - Parameter name: The name of the savepoint.
	///
	/// - Throws: An error if the savepoint could not be released or does not exist.
	public func release(savepoint name: String) throws {
		guard sqlite3_exec(connection, "RELEASE '\(name)';", nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error releasing savepoint", takingDescriptionFromDatabase: connection)
		}
	}

	/// The action taken to end a savepoint when its block returns.
	public enum SavepointAction: Sendable {
		/// Release the savepoint when the block returns (the default).
		case release
		/// Roll back the savepoint when the block returns.
		case rollback
	}

	/// A series of database actions grouped into a savepoint.
	///
	/// - Parameter database: A `Database` used for database access within the block.
	/// - Parameter action: Set to `.rollback` to roll the savepoint back; defaults to `.release`.
	///
	/// - Returns: The value to return from the savepoint.
	public typealias SavepointBlock<T> = (_ database: Database, _ action: inout SavepointAction) throws -> T

	/// Performs a savepoint on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the savepoint could not be started, rolled back, or released.
	///
	/// - Returns: The result of the savepoint.
	///
	/// - Important: The savepoint releases unless `action` is set to `.rollback` or `block` throws an error.
	///   If `block` throws an error the savepoint's changes are rolled back and the error is re-thrown.
	/// - Note: If an error occurs releasing the savepoint a rollback is attempted and the error is re-thrown.
	public func savepoint<T>(_ block: SavepointBlock<T>) throws -> T {
		let savepointUUID = UUID().uuidString
		let startedTransaction = isInAutocommitMode
		try begin(savepoint: savepointUUID)
		do {
			var action = SavepointAction.release
			let result = try block(self, &action)
			switch action {
			case .release:
				try release(savepoint: savepointUUID)
			case .rollback:
				try rollbackSavepoint(savepointUUID, startedTransaction: startedTransaction)
			}
			return result
		} catch let error {
			try? rollbackSavepoint(savepointUUID, startedTransaction: startedTransaction)
			throw error
		}
	}

	/// Rolls back a savepoint's changes and removes the savepoint.
	///
	/// - Parameter name: The name of the savepoint.
	/// - Parameter startedTransaction: `true` if the savepoint began the current transaction.
	private func rollbackSavepoint(_ name: String, startedTransaction: Bool) throws {
		if startedTransaction {
			// The transaction may already have ended, e.g. if SQLite rolled it back automatically after an error
			if !isInAutocommitMode {
				try rollback()
			}
		} else {
			try rollback(to: name)
			try release(savepoint: name)
		}
	}
}

extension Database {
	/// Possible write-ahead log (WAL) checkpoint types.
	///
	/// - SeeAlso: [Write-Ahead Logging](https://www.sqlite.org/wal.html).
	public enum WALCheckpointType: Sendable {
		/// Checkpoint as many frames as possible without waiting for any database readers or writers to finish.
		case passive
		/// Blocks until there is no writer and all readers are reading from the most recent database snapshot then checkpoints all frames.
		case full
		/// Same as `WALCheckpointType.full` except after checkpointing it blocks until all readers are reading from the database file.
		case restart
		/// Same as `WALCheckpointType.restart` except it also truncates the log file prior to a successful return.
		case truncate
	}

	/// Perform a write-ahead log checkpoint on the database.
	///
	/// - Note: Checkpoints are only valid for databases using write-ahead logging (WAL) mode.
	///
	/// - Parameter type: The type of checkpoint to perform.
	///
	/// - Throws: An error if the checkpoint failed or if the database is not in WAL mode.
	///
	/// - SeeAlso: [Checkpoint a database](https://www.sqlite.org/c3ref/wal_checkpoint_v2.html).
	/// - SeeAlso: [PRAGMA wal_checkpoint](https://www.sqlite.org/pragma.html#pragma_wal_checkpoint).
	public func walCheckpoint(type: WALCheckpointType = .passive) throws {
		let mode: Int32
		switch type {
		case .passive:		mode = SQLITE_CHECKPOINT_PASSIVE
		case .full:			mode = SQLITE_CHECKPOINT_FULL
		case .restart:		mode = SQLITE_CHECKPOINT_RESTART
		case .truncate:		mode = SQLITE_CHECKPOINT_TRUNCATE
		}

		guard sqlite3_wal_checkpoint_v2(connection, nil, mode, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error performing WAL checkpoint", takingDescriptionFromDatabase: connection)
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
	/// - Parameter statement: A compiled SQL statement.
	/// - Parameter key: A key used to identify the statement.
	public func setPreparedStatement(_ statement: Statement, forKey key: AnyHashable) {
//		precondition(statement.database.connection == self.connection)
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

extension Database {
	/// A callback for reporting the progress of a database backup.
	///
	/// - Parameter remaining: The number of database pages left to copy.
	/// - Parameter total: The total number of database pages.
	public typealias BackupProgress = (_ remaining: Int, _ total: Int) -> Void

	/// Backs up the database to the specified URL.
	///
	/// - Parameter url: The destination for the backup.
	/// - Parameter callback: An optional closure to receive progress information.
	///
	/// - Throws: An error if the backup could not be completed.
	///
	/// - SeeAlso: [Online Backup API](https://www.sqlite.org/c3ref/backup_finish.html).
	/// - SeeAlso: [Using the SQLite Online Backup API](https://www.sqlite.org/backup.html).
	public func backup(to url: URL, progress callback: BackupProgress? = nil) throws {
		let destination = try Database(url: url)

		if let backup = sqlite3_backup_init(destination.connection, "main", self.connection, "main") {
			var result: Int32
			repeat {
				result = sqlite3_backup_step(backup, 5)
				callback?(Int(sqlite3_backup_remaining(backup)), Int(sqlite3_backup_pagecount(backup)))
				if result == SQLITE_OK || result == SQLITE_BUSY || result == SQLITE_LOCKED {
					sqlite3_sleep(250)
				}
			} while result == SQLITE_OK || result == SQLITE_BUSY || result == SQLITE_LOCKED

			sqlite3_backup_finish(backup)

			guard sqlite3_errcode(destination.connection) == SQLITE_OK else {
				throw SQLiteError("Unable to backup database", takingDescriptionFromDatabase: destination.connection)
			}
		}
	}
}

extension Database {
	/// Available database status parameters.
	///
	/// - SeeAlso: [Status Parameters for database connections](https://www.sqlite.org/c3ref/c_dbstatus_options.html).
	public enum StatusParameter: Sendable {
		/// The number of lookaside memory slots currently checked out.
		case lookasideUsed
		/// The approximate number of bytes of heap memory used by all pager caches.
		case cacheUsed
		/// The approximate number of bytes of heap memory used to store the schema for all databases.
		case schemaUsed
		/// The approximate number of bytes of heap and lookaside memory used by all prepared statements.
		case stmtUsed
		/// The number of malloc attempts that were satisfied using lookaside memory.
		case lookasideHit
		/// The number of malloc attempts that might have been satisfied using lookaside memory but failed due to the amount of memory requested being larger than the lookaside slot size.
		case lookasideMissSize
		/// The number of malloc attempts that might have been satisfied using lookaside memory but failed due to all lookaside memory already being in use.
		case lookasideMissFull
		/// The number of pager cache hits that have occurred.
		case cacheHit
		/// The number of pager cache misses that have occurred.
		case cacheMiss
		/// The number of dirty cache entries that have been written to disk.
		case cacheWrite
		/// Returns zero for the current value if and only if all foreign key constraints (deferred or immediate) have been resolved.
		case deferredForeignKeys
		/// Similar to `cacheUsed` except that if a pager cache is shared between two or more connections the bytes of heap memory used by that pager cache is divided evenly between the attached connections.
		case cacheUsedShared
	}

	/// Returns status information on the current and highwater values of a database parameter.
	///
	/// Not all parameters support both current and highwater values.
	///
	/// - Parameter parameter: The desired database parameter.
	/// - Parameter resetHighwater: If `true` the highwater mark, if applicable, is reset to the current value.
	///
	/// - Returns: A tuple containing the current and highwater values of the requested parameter, as applicable.
	///
	/// - SeeAlso: [Database Connection Status](https://www.sqlite.org/c3ref/db_status.html).
	public func status(ofParameter parameter: StatusParameter, resetHighwater: Bool = false) throws -> (Int, Int) {
		let op: Int32
		switch parameter {
		case .lookasideUsed: 		op = SQLITE_DBSTATUS_LOOKASIDE_USED
		case .cacheUsed:			op = SQLITE_DBSTATUS_CACHE_USED
		case .schemaUsed:			op = SQLITE_DBSTATUS_SCHEMA_USED
		case .stmtUsed:				op = SQLITE_DBSTATUS_STMT_USED
		case .lookasideHit:			op = SQLITE_DBSTATUS_LOOKASIDE_HIT
		case .lookasideMissSize:	op = SQLITE_DBSTATUS_LOOKASIDE_MISS_SIZE
		case .lookasideMissFull:	op = SQLITE_DBSTATUS_LOOKASIDE_MISS_FULL
		case .cacheHit:				op = SQLITE_DBSTATUS_CACHE_HIT
		case .cacheMiss:			op = SQLITE_DBSTATUS_CACHE_MISS
		case .cacheWrite:			op = SQLITE_DBSTATUS_CACHE_WRITE
		case .deferredForeignKeys:	op = SQLITE_DBSTATUS_DEFERRED_FKS
		case .cacheUsedShared:		op = SQLITE_DBSTATUS_CACHE_USED_SHARED
		}

		var current: Int32 = 0
		var highwater: Int32 = 0

		guard sqlite3_db_status(connection, op, &current, &highwater, resetHighwater ? 1 : 0) == SQLITE_OK else {
			throw SQLiteError("Error retrieving database status", takingDescriptionFromDatabase: connection)
		}

		return (Int(current), Int(highwater))
	}
}

extension Database {
	/// Enables or disables the enforcement of foreign key constraints for the database connection.
	/// - SeeAlso: [SQLite Foreign Key Support](https://sqlite.org/foreignkeys.html).
	public var enforcesForeignKeyConstraints: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_enable_fkey(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_enable_fkey(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables triggers for the database connection.
	/// - SeeAlso: [CREATE TRIGGER](https://sqlite.org/lang_createtrigger.html).
	public var triggersAreEnabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_enable_trigger(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_enable_trigger(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables views for the database connection.
	/// - SeeAlso: [CREATE VIEW](https://sqlite.org/lang_createview.html).
	public var viewsAreEnabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_enable_view(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_enable_view(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables `sqlite3_load_extension()` independent of the `load_extension()` SQL function.
	/// - SeeAlso: [Enable Or Disable Extension Loading](https://sqlite.org/c3ref/enable_load_extension.html).
	/// - SeeAlso: [Load An Extension](https://sqlite.org/c3ref/load_extension.html).
	/// - SeeAlso: [load_extension(X)](https://sqlite.org/lang_corefunc.html#load_extension).
	public var extensionLoadingIsEnabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_enable_load_extension(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_enable_load_extension(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables a checkpoint operation for the database connection when closing the last connection to a database in WAL mode.
	public var checkpointOnCloseIsDisabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_no_ckpt_on_close(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_no_ckpt_on_close(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables the query planner stability guarantee for the database connection.
	/// - SeeAlso: [The SQLite Query Planner Stability Guarantee](https://sqlite.org/queryplanner-ng.html#qpstab).
	public var queryPlannerStabilityGuarantee: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_enable_qpsg(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_enable_qpsg(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables the defensive flag for the database connection.
	///
	/// When enabled the defensive flag disables language features that allow ordinary SQL to deliberately corrupt the database.
	public var defensive: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_defensive(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_defensive(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables the `writable_schema` flag for the database connection.
	/// - SeeAlso: [PRAGMA writable_schema](https://sqlite.org/pragma.html#pragma_writable_schema).
	public var writableSchema: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_writable_schema(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_writable_schema(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables the legacy `ALTER TABLE RENAME` behavior for the database connection.
	/// - SeeAlso: [PRAGMA legacy_alter_table](https://sqlite.org/pragma.html#pragma_legacy_alter_table).
	/// - SeeAlso: [ALTER TABLE RENAME](https://sqlite.org/lang_altertable.html#altertabrename).
	public var legacyAlterTableBehavior: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_legacy_alter_table(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_legacy_alter_table(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Activates or deactivates the legacy double-quoted string "misfeature" for the database connection for DML statements only.
	///
	/// DML statements include `DELETE`, `INSERT`, `SELECT`, and `UPDATE` statements.
	/// - SeeAlso: [Double-quoted String Literals Are Accepted](https://sqlite.org/quirks.html#dblquote).
	public var doubleQuotedStringsInDMLAreEnabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_dqs_dml(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_dqs_dml(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Activates or deactivates the legacy double-quoted string "misfeature" for the database connection for DDL statements.
	///
	/// DDL statements include `CREATE TABLE` and `CREATE INDEX`.
	/// - SeeAlso: [Double-quoted String Literals Are Accepted](https://sqlite.org/quirks.html#dblquote).
	public var doubleQuotedStringsInDDLAreEnabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_dqs_ddl(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_dqs_ddl(connection, newValue ? 1 : 0, nil)
		}
	}

	/// Tells SQLite to assume that database schemas for the database connection are untainted by malicious content.
	/// - SeeAlso: [PRAGMA trusted_schema](https://sqlite.org/pragma.html#pragma_trusted_schema).
	public var trustedSchema: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_trusted_schema(connection, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_trusted_schema(connection, newValue ? 1 : 0, nil)
		}
	}
}
