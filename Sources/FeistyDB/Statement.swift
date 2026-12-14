//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// An `sqlite3_stmt *` object.
///
/// - SeeAlso: [SQLite Prepared Statement Object](https://sqlite.org/c3ref/stmt.html).
public typealias SQLitePreparedStatement = OpaquePointer

/// A compiled SQL statement with support for SQL parameter binding and result row processing.
///
/// **Creation**
///
/// A statement is not created directly but is obtained from a ``Database``.
///
/// ```swift
/// let statement = try db.prepare(sql: "select count(*) from t1;")
/// ```
///
/// **Parameter Binding**
///
/// A statement supports binding values to SQL parameters by index or by name.
///
/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
///
/// ```swift
/// let statement = try db.prepare(sql: "insert into t1(a, b, c, d, e, f) values (?, ?, ?, :d, :e, :f);")
/// try statement.bind(value: 30, toParameter: 3)
/// try statement.bind(value: 40, toParameter: ":d")
/// try statement.bind(parameterValues: 10, 20)
/// try statement.bind(parameters: [":f": 60, ":e": 50])
/// ```
///
/// **Result Rows**
///
/// When executed a statement provides zero or more result rows.
///
/// ```swift
/// try statement.results { row in
///     // Do something with `row`
/// }
/// ```
///
/// ```swift
/// for row in statement {
///     // Do something with `row`
/// }
/// ```
///
/// It is generally preferred to use the block-based method because any errors may be explicitly handled instead of
/// silently discarded.
public final class Statement {
	/// The owning database connection.
	public let database: Database

	/// The underlying `sqlite3_stmt *` object.
	let stmt: SQLitePreparedStatement

	/// Who is responsible for the underlying `sqlite3_stmt *` object.
	enum Ownership {
		/// The statement finalizes `stmt` when deallocated.
		case owned
		/// `stmt` is stored in the database's statement cache for `key` and is returned to the
		/// cache when the statement is deallocated.
		case cached(key: AnyHashable)
	}

	/// Who is responsible for `stmt`.
	let ownership: Ownership

	/// Creates a compiled SQL statement.
	///
	/// - Parameter database: The owning database.
	/// - Parameter sql: The SQL statement to compile.
	///
	/// - Throws: An error if `sql` could not be compiled.
	convenience init(database: Database, sql: String) throws {
		let stmt = try compileStatement(database.db, sql: sql)
		self.init(database: database, stmt: stmt, ownership: .owned)
	}

	/// Creates a statement for an existing `sqlite3_stmt *` object.
	///
	/// - Parameter database: The owning database.
	/// - Parameter stmt: The `sqlite3_stmt *` object.
	/// - Parameter ownership: Who is responsible for `stmt`.
	init(database: Database, stmt: SQLitePreparedStatement, ownership: Ownership) {
		self.database = database
		self.stmt = stmt
		self.ownership = ownership
	}

	deinit {
		switch ownership {
		case .owned:
			sqlite3_finalize(stmt)
		case .cached(let key):
			database.returnCachedStatement(stmt, forKey: key)
		}
	}

	/// `true` if this statement makes no direct changes to the database, `false` otherwise.
	///
	/// - SeeAlso: [Read-only statements in SQLite](https://sqlite.org/c3ref/stmt_readonly.html).
	public var isReadOnly: Bool {
		sqlite3_stmt_readonly(stmt) != 0
	}

	/// The number of SQL parameters in this statement.
	public var parameterCount: Int {
		Int(sqlite3_bind_parameter_count(stmt))
	}

	/// The original SQL text of the statement.
	public private(set) lazy var sql: String = {
		String(cString: sqlite3_sql(stmt))
	}()

#if ENABLE_NORMALIZE
	/// The normalized SQL text of the statement.
	public var normalizedSQL: String {
		guard let str = sqlite3_normalized_sql(stmt) else {
			return ""
		}
		return String(cString: str)
	}
#endif

	/// The SQL text of the statement with bound parameters expanded.
	public var expandedSQL: String {
		guard let s = sqlite3_expanded_sql(stmt) else {
			return ""
		}
		defer { sqlite3_free(s) }
		return String(cString: s)
	}

	/// The number of columns in the result set.
	public var columnCount: Int {
		Int(sqlite3_column_count(stmt))
	}

	/// Cached mapping of column names to indexes, cleared when the result columns change.
	var cachedColumnNamesAndIndexes: [String: Int]?

	/// The mapping of column names to indexes.
	var columnNamesAndIndexes: [String: Int] {
		if let map = cachedColumnNamesAndIndexes {
			return map
		}
		let columnCount = sqlite3_column_count(stmt)
		var map = [String: Int](minimumCapacity: Int(columnCount))
		for i in 0..<columnCount {
			let name = String(cString: sqlite3_column_name(stmt, i))
			map[name] = Int(i)
		}
		cachedColumnNamesAndIndexes = map
		return map
	}

	/// Returns the name of the column at `index`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a result row has index 0.
	///
	/// - Requires: `index >= 0`.
	/// - Requires: `index < columnCount`.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Throws: An error if `index` is out of bounds or an out-of-memory error occurs.
	///
	/// - Returns: The name of the column for the specified index.
	public func name(ofColumn index: Int) throws -> String {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Column index \(index) out of range")
		}
		guard let name = sqlite3_column_name(stmt, idx) else {
			throw DatabaseError("Column index \(index) out of bounds")
		}
		return String(cString: name)
	}

	/// Returns the index of the column `name`.
	///
	/// - Parameter name: The name of the desired column.
	///
	/// - Throws: An error if the column does not exist.
	///
	/// - Returns: The index of the column with the specified name.
	public func index(ofColumn name: String) throws -> Int {
		guard let index = columnNamesAndIndexes[name] else {
			throw DatabaseError("Unknown column \"\(name)\"")
		}
		return index
	}

	/// Executes the statement.
	///
	/// - Requires: The statement does not return any result rows.
	///
	/// - Throws: An error if the statement returned any result rows or did not successfully run to completion.
	public func execute() throws {
		switch sqlite3_step(stmt) {
		case SQLITE_DONE:
			break
		case SQLITE_ROW:
			throw DatabaseError("Result rows may not be discarded")
		default:
			throw SQLiteError("Error executing statement", takingDescriptionFromStatement: stmt)
		}
	}

	/// Executes the statement and applies `block` to each result row.
	///
	/// - Parameter block: A closure applied to each result row.
	/// - Parameter row: A result row of returned data.
	///
	/// - Throws: Any error thrown in `block` or an error if the statement did not successfully run to completion.
	public func results(_ block: ((_ row: Row) throws -> ())) throws {
		var result = sqlite3_step(stmt)
		while result == SQLITE_ROW {
			try block(Row(statement: self))
			result = sqlite3_step(stmt)
		}

		guard result == SQLITE_DONE else {
			throw SQLiteError("Error executing statement", takingDescriptionFromStatement: stmt)
		}
	}

	/// Returns the next result row or `nil` if none.
	///
	/// - Returns: The next result row of returned data.
	///
	/// - Throws: An error if the statement encountered an execution error.
	public func nextRow() throws -> Row? {
		switch sqlite3_step(stmt) {
		case SQLITE_ROW:
			return Row(statement: self)
		case SQLITE_DONE:
			return nil
		default:
			throw SQLiteError("Error executing statement", takingDescriptionFromStatement: stmt)
		}
	}

	/// Resets the statement to its initial state, ready to be re-executed.
	///
	/// - Note: This function does not change the value of any bound SQL parameters.
	///
	/// - Throws: An error if the statement could not be reset.
	public func reset() throws {
		guard sqlite3_reset(stmt) == SQLITE_OK else {
			throw SQLiteError("Error resetting statement", takingDescriptionFromStatement: stmt)
		}
	}

	/// Clears all statement bindings by setting SQL parameters to null.
	///
	/// - Throws: An error if the bindings could not be cleared.
	public func clearBindings() throws {
		guard sqlite3_clear_bindings(stmt) == SQLITE_OK else {
			throw SQLiteError("Error clearing bindings", takingDescriptionFromStatement: stmt)
		}
	}

	/// Performs a low-level SQLite statement operation.
	///
	/// **Use of this function should be avoided whenever possible.**
	///
	/// - Parameter block: A closure performing the operation.
	/// - Parameter stmt: The raw `sqlite3_stmt *` statement object.
	///
	/// - Throws: Any error thrown in `block`.
	///
	/// - Returns: The value returned by `block`.
	public func withUnsafeRawSQLiteStatement<T>(_ block: (_ stmt: SQLitePreparedStatement) throws -> T) rethrows -> T {
		return try block(stmt)
	}
}

extension Statement {
	/// Returns the first result row or `nil` if none.
	///
	/// This steps the statement once and does not reset it first, so it returns the first row
	/// only if the statement has not been stepped since it was prepared or reset. Statements
	/// provided by ``Database.withCachedStatement(forKey:_:)`` are always reset.
	///
	/// - Requires: The statement has not been stepped since it was prepared or reset.
	///
	/// - Throws: An error if the statement encountered an execution error.
	///
	/// - Returns: The first result row.
	public func firstRow() throws -> Row? {
		return try nextRow()
	}
}

extension Statement: Sequence {
	/// Returns an iterator for accessing the result rows.
	///
	/// Because the iterator discards errors, the preferred way of accessing result rows
	/// is via ``nextRow()`` or ``results(_:)``.
	///
	/// - Returns: An iterator over the result rows.
	public func makeIterator() -> Statement {
		return self
	}
}

extension Statement: IteratorProtocol {
	/// Returns the next result row or `nil` if none.
	///
	/// Because the iterator discards errors, the preferred way of accessing result rows
	/// is via ``nextRow()`` or ``results(_:)``.
	///
	/// - Returns: The next result row of returned data.
	public func next() -> Row? {
		return try? nextRow()
	}
}

/// Compiles an SQL statement.
///
/// - Parameter db: An `sqlite3 *` database connection handle.
/// - Parameter sql: The SQL statement to compile.
/// - Parameter flags: Flags for `sqlite3_prepare_v3()`, such as `SQLITE_PREPARE_PERSISTENT`.
///
/// - Throws: An error if `sql` could not be compiled or does not contain an SQL statement.
///
/// - Returns: An `sqlite3_stmt *` object.
func compileStatement(_ db: SQLiteDatabaseConnection, sql: String, flags: UInt32 = 0) throws -> SQLitePreparedStatement {
	var stmt: SQLitePreparedStatement? = nil
	guard sqlite3_prepare_v3(db, sql, -1, flags, &stmt, nil) == SQLITE_OK else {
		throw SQLiteError("Error preparing SQL \"\(sql)\"", takingDescriptionFromDatabase: db)
	}
	guard let stmt else {
		throw DatabaseError("SQL \"\(sql)\" does not contain a statement")
	}
	return stmt
}
