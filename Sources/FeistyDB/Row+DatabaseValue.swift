//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation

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
		try validateColumnIndex(index)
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

	/// Returns a dictionary of the row's values keyed by column name.
	///
	/// - Returns: A dictionary of the row's values.
	public func values() -> [String: DatabaseValue] {
		let columnCount = self.columnCount
		guard columnCount > 0 else {
			return [:]
		}
		var values = [String: DatabaseValue](minimumCapacity: columnCount)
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
