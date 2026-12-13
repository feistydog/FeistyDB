//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// A result row containing one or more columns with type-safe value access.
///
/// **Creation**
///
/// A row is not created directly but is obtained from a `Statement`.
///
/// ```swift
/// try statement.execute() { row in
///     // Do something with `row`
/// }
/// ```
///
/// **Column Value Access**
///
/// The database-native column value is expressed by `DatabaseValue`, however custom type conversion is possible when
/// a type implements either the `ColumnConvertible` or `DatabaseSerializable` protocol.
///
/// The value of columns is accessed by the `value(at:)` or `value(named:)` methods.
///
/// ```swift
/// let value = try row.value(at: 0)
/// let uuid: UUID = try row.value(named: "session_uuid")
/// ```
///
/// It is also possible to iterate over column values:
///
/// ```swift
/// for row in statement {
///     for value in row {
///         // Do something with `value`
///     }
///
/// }
/// ```
///
/// This allows for simple result row processing at the expense of error handling.
public struct Row {
	/// The statement owning this row.
	public let statement: Statement

	/// Creates a result row.
	///
	/// - Parameter statement: The owning statement.
	init(statement: Statement) {
		self.statement = statement
		self.columnCount = Int(sqlite3_data_count(statement.stmt))
	}

	/// The number of columns in the row.
	public let columnCount: Int

	/// Returns the name of the column at `index`.
	///
	/// This is a shortcut for `statement.name(ofColumn: index)`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a result row has index 0.
	///
	/// - Requires: `index >= 0`.
	/// - Requires: `index < columnCount`.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Throws: An error if `index` is out of bounds.
	///
	/// - Returns: The name of the column.
	public func name(ofColumn index: Int) throws -> String {
		return try statement.name(ofColumn: index)
	}

	/// Returns the index of the column with name `name`.
	///
	/// This is a shortcut for `statement.index(ofColumn: name)`.
	///
	/// - Parameter name: The name of the desired column.
	///
	/// - Throws: An error if the column does not exist.
	///
	/// - Returns: The index of the column.
	public func index(ofColumn name: String) throws -> Int {
		return try statement.index(ofColumn: name)
	}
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
	/// - Throws: An error if `index` is out of bounds.
	///
	/// - Returns: The column's value.
	public func value(at index: Int) throws -> DatabaseValue {
		guard index >= 0, index < self.columnCount else {
			throw DatabaseError("Column index \(index) out of bounds")
		}
		return DatabaseValue(statement.stmt, column: Int32(index))
	}

	/// Returns the value of the column with name `name`.
	///
	/// - Parameter name: The name of the desired column.
	///
	/// - Throws: An error if the column does not exist.
	///
	/// - Returns: The column's value.
	public func value(named name: String) throws -> DatabaseValue {
		return try value(at: statement.index(ofColumn: name))
	}

	/// Returns the value of the leftmost column.
	///
	/// This is a shortcut for `value(at: 0)`.
	///
	/// - Throws: An error if there are no columns.
	///
	/// - Returns: The column's value.
	public func leftmostValue() throws -> DatabaseValue {
		return try value(at: 0)
	}

	/// Returns a dictionary of the row's values keyed by column name.
	///
	/// - Returns: A dictionary of the row's values.
	public func values() -> [String: DatabaseValue] {
		var values = [String: DatabaseValue](minimumCapacity: Int(columnCount))
		let stmt = statement.stmt
		for (name, index) in statement.columnNamesAndIndexes {
			values[name] = DatabaseValue(stmt, column: Int32(index))
		}
		return values
	}

	/// Returns the value of the column with name `name`.
	///
	/// - Parameter name: The name of the desired column.
	///
	/// - Returns: The column's value or `nil` if the column does not exist.
	public subscript(name: String) -> DatabaseValue? {
		return try? value(named: name)
	}
}

extension Row: CustomStringConvertible {
	/// A description of the type and value of `self`.
	public var description: String {
		return values().description
	}
}

extension Row: Collection {
	public var startIndex: Int {
		return 0
	}

	public var endIndex: Int {
		return columnCount
	}

	public subscript(position: Int) -> DatabaseValue {
		do {
			return try value(at: position)
		} catch {
			return .null
		}
	}

	public func index(after i: Int) -> Int {
		return i + 1
	}
}
