//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// A type that can be initialized directly from a column in an SQLite result row.
///
/// The implementation should use one of the `sqlite_column_X()` functions documented at [Result Values From A Query](https://sqlite.org/c3ref/column_blob.html).
///
/// For example, the implementation for `Int64` is:
///
/// ```swift
/// extension Int64: ColumnConvertible {
///     public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
///        self = sqlite3_column_int64(stmt, idx)
///     }
/// }
///  ```
public protocol ColumnConvertible {
	/// Creates an instance containing the value of column `idx` in `stmt`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Precondition: `sqlite3_column_type(stmt, idx) != SQLITE_NULL`.
	///
	/// - Parameter stmt: An `sqlite3_stmt *` object.
	/// - Parameter idx: The index of the desired column.
	///
	/// - Throws: An error if initialization fails.
	init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws
}

extension Row {
	/// Returns the value of the column at `index`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Requires: `index >= 0`.
	/// - Requires: `index < self.columnCount`.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Throws: An error if `index` is out of bounds or the column contains an illegal value.
	///
	/// - Returns: The column's value or `nil` if null.
	public func value<T: ColumnConvertible>(at index: Int) throws -> T? {
		guard index >= 0, index < self.columnCount else {
			throw DatabaseError("Column index \(index) out of bounds")
		}

		let stmt = statement.stmt
		let idx = Int32(index)
		switch sqlite3_column_type(stmt, idx) {
		case SQLITE_NULL:
			return nil
		default:
			return try T(stmt, column: idx)
		}
	}

	/// Returns the value of the column at `index`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Requires: `index >= 0`.
	/// - Requires: `index < self.columnCount`.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Throws: An error if `index` is out of bounds or the column contains a null or illegal value.
	///
	/// - Returns: The column's value.
	public func value<T: ColumnConvertible>(at index: Int) throws -> T {
		guard index >= 0, index < self.columnCount else {
			throw DatabaseError("Column index \(index) out of bounds")
		}

		let stmt = statement.stmt
		let idx = Int32(index)
		switch sqlite3_column_type(stmt, idx) {
		case SQLITE_NULL:
			throw DatabaseError("Database null encountered at column \(index)")
		default:
			return try T(stmt, column: idx)
		}
	}

	/// Returns the value of the column with name `name`.
	///
	/// - Parameter name: The name of the desired column.
	///
	/// - Throws: An error if the column does not exist or contains an illegal value.
	///
	/// - Returns: The column's value or `nil` if null.
	public func value<T: ColumnConvertible>(named name: String) throws -> T? {
		return try value(at: statement.index(ofColumn: name))
	}

	/// Returns the value of the column with name `name`.
	///
	/// - Parameter name: The name of the desired column.
	///
	/// - Throws: An error if the column does not exist or contains a null or illegal value.
	///
	/// - Returns: The column's value.
	public func value<T: ColumnConvertible>(named name: String) throws -> T {
		return try value(at: statement.index(ofColumn: name))
	}

	/// Returns the value of the column at `index`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Requires: `index >= 0`.
	/// - Requires: `index < self.columnCount`.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Returns: The column's value or `nil` if null, the column does not exist, or contains an illegal value.
	public subscript<T: ColumnConvertible>(at index: Int) -> T? {
		return try? value(at: index)
	}

	/// Returns the value of the column with name `name`.
	///
	/// - Parameter name: The name of the desired column.
	///
	/// - Returns: The column's value or `nil` if null, the column does not exist, or contains an illegal value.
	public subscript<T: ColumnConvertible>(named name: String) -> T? {
		return try? value(named: name)
	}
}

extension Statement {
	/// Returns the values of the columns at `indexes` for each row in the result set.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Requires: `indexes.min() >= 0`.
	/// - Requires: `indexes.max() < self.columnCount`.
	///
	/// - Parameter indexes: The indexes of the desired columns.
	///
	/// - Throws: An error if any element of `indexes` is out of bounds.
	public func columns<S: Collection, T: ColumnConvertible>(_ indexes: S) throws -> [[T]] where S.Element == Int {
		var values = [[T]](repeating: [], count: indexes.count)
		try results { row in
			for (n, x) in indexes.enumerated() {
				values[n].append(try row.value(at: x))
			}
		}
		return values
	}

	/// Returns the value of the column at `index` for each row in the result set.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Requires: `index >= 0`.
	/// - Requires: `index < self.columnCount`.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Throws: An error if `index` is out of bounds or the column contains a null or illegal value.
	public func column<T: ColumnConvertible>(_ index: Int) throws -> [T] {
		var values = [T]()
		try results { row in
			values.append(try row.value(at: index))
		}
		return values
	}

	/// Returns the value of the leftmost column for each row in the result set.
	///
	/// This is a shortcut for `column(0)`.
	///
	/// - Throws: An error if there are no columns.
	///
	/// - Returns: An array containing the leftmost column's values.
	public func leftmostColumn<T: ColumnConvertible>() throws -> [T] {
		return try column(0)
	}
}

extension Row {
	/// Returns the value of the leftmost column.
	///
	/// This is a shortcut for `value(at: 0)`.
	///
	/// - Throws: An error if there are no columns or the column contains a null or illegal value.
	///
	/// - Returns: The column's value.
	public func leftmostValue<T: ColumnConvertible>() throws -> T {
		return try value(at: 0)
	}
}

extension Statement {
	/// Returns the value of the leftmost column in the first row.
	///
	/// - Throws: An error if there are no columns or the column contains an illegal value.
	///
	/// - Returns: The value of the leftmost column in the first row.
	public func front<T: ColumnConvertible>() throws -> T? {
		return try firstRow()?.value(at: 0)
	}

	/// Returns the value of the leftmost column in the first row.
	///
	/// - Throws: An error if there are no rows, no columns, or the column contains a null or illegal value.
	///
	/// - Returns: The value of the leftmost column in the first row.
	public func front<T: ColumnConvertible>() throws -> T {
		guard let row = try firstRow() else {
			throw DatabaseError("Statement returned no rows")
		}
		return try row.value(at: 0)
	}
}

extension String: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		// sqlite3_column_text() must be called before sqlite3_column_bytes()
		let text = sqlite3_column_text(stmt, idx)
		let byteCount = sqlite3_column_bytes(stmt, idx)
		self.init(sqliteText: text, count: byteCount)
	}
}

extension Data: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		let byteCount = Int(sqlite3_column_bytes(stmt, idx))
		if byteCount > 0 {
			self.init(bytes: sqlite3_column_blob(stmt, idx).assumingMemoryBound(to: UInt8.self), count: byteCount)
		} else {
			self.init()
		}
	}
}

extension Int: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = Int(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for Int")
		}
		self = v
	}
}

extension UInt: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		// The value is interpreted as a bit pattern, matching how `UInt` is bound
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = Int(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for UInt")
		}
		self.init(bitPattern: v)
	}
}

extension Int8: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = Int8(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for Int8")
		}
		self = v
	}
}

extension UInt8: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = UInt8(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for UInt8")
		}
		self = v
	}
}

extension Int16: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = Int16(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for Int16")
		}
		self = v
	}
}

extension UInt16: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = UInt16(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for UInt16")
		}
		self = v
	}
}

extension Int32: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = Int32(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for Int32")
		}
		self = v
	}
}

extension UInt32: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = UInt32(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for UInt32")
		}
		self = v
	}
}

extension Int64: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		self = sqlite3_column_int64(stmt, idx)
	}
}

extension UInt64: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		self.init(bitPattern: sqlite3_column_int64(stmt, idx))
	}
}

extension Float: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		self.init(sqlite3_column_double(stmt, idx))
	}
}

extension Double: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		self = sqlite3_column_double(stmt, idx)
	}
}

extension Bool: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		self.init(sqlite3_column_int64(stmt, idx) != 0)
	}
}

extension UUID: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let s = String(cString: sqlite3_column_text(stmt, idx))
		guard let u = UUID(uuidString: s) else {
			throw DatabaseError("String \"\(s)\" is not a valid UUID")
		}
		self = u
	}
}

extension URL: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let s = String(cString: sqlite3_column_text(stmt, idx))
		guard let u = URL(string: s) else {
			throw DatabaseError("String \"\(s)\" is not a valid URL")
		}

		self = u
	}
}

extension Date: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		self.init(timeIntervalSinceReferenceDate: sqlite3_column_double(stmt, idx))
	}
}

extension ColumnConvertible where Self: Decodable {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let byteCount = Int(sqlite3_column_bytes(stmt, idx))
		guard byteCount > 0 else {
			throw DatabaseError("Empty value cannot be decoded as \(Self.self)")
		}
		let data = Data(bytes: sqlite3_column_blob(stmt, idx).assumingMemoryBound(to: UInt8.self), count: byteCount)
		self = try JSONDecoder().decode(Self.self, from: data)
	}
}
