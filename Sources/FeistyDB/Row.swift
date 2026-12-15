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
/// A row is not created directly but is obtained from a ``Statement``.
///
/// ```swift
/// try statement.execute() { row in
///     // Do something with `row`
/// }
/// ```
///
/// **Column Value Access**
///
/// The database-native column value is expressed by ``DatabaseValue``, however custom type conversion is possible when
/// a type implements either the ``ColumnConvertible`` or ``DatabaseSerializable`` protocol.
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
	}

	/// The number of columns in the row.
	///
	/// This is `0` if the owning statement does not have a current row, for example
	/// after it has been stepped past the last row or reset.
	public var columnCount: Int {
		Int(sqlite3_data_count(statement.stmt))
	}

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
	/// Throws an error if `index` is not a valid column index for the current row.
	///
	/// - Parameter index: The column index to validate.
	///
	/// - Throws: An error if the statement has no current row or `index` is out of bounds.
	func validateColumnIndex(_ index: Int) throws {
		let columnCount = self.columnCount
		guard columnCount > 0 else {
			throw DatabaseError("Statement has no current row")
		}
		guard index >= 0, index < columnCount else {
			throw DatabaseError("Column index \(index) out of bounds")
		}
	}
}
