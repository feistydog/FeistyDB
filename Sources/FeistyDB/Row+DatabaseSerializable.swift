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
	/// - Throws: An error if the column contains an illegal value.
	///
	/// - Returns: The column's value.
	public func value<T: DatabaseSerializable>(at index: Int) throws -> T {
		return try T.deserialize(from: value(at: index))
	}

	/// Returns the value of the column with name `name`.
	///
	/// - Parameter name: The name of the desired column.
	///
	/// - Throws: An error if the column was not found or contains an illegal value.
	///
	/// - Returns: The column's value.
	public func value<T: DatabaseSerializable>(named name: String) throws -> T {
		return try T.deserialize(from: value(named: name))
	}

	/// Returns the value of the leftmost column.
	///
	/// This is a shortcut for `value(at: 0)`.
	///
	/// - Throws: An error if there are no columns or the column contains an illegal value.
	///
	/// - Returns: The column's value.
	public func leftmostValue<T: DatabaseSerializable>() throws -> T {
		return try value(at: 0)
	}
}
