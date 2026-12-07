//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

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
