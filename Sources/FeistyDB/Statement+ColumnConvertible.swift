//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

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
		try column(0)
	}
}

extension Statement {
	/// Returns the value of the leftmost column in the first row.
	///
	/// - Requires: The statement has not been stepped since it was prepared or reset.
	///
	/// - Throws: An error if there are no columns or the column contains an illegal value.
	///
	/// - Returns: The value of the leftmost column in the first row, or `nil` if there are no rows or the value is null.
	public func scalar<T: ColumnConvertible>() throws -> T? {
		try firstRow()?.value(at: 0)
	}

	/// Returns the value of the leftmost column in the first row.
	///
	/// - Requires: The statement has not been stepped since it was prepared or reset.
	///
	/// - Throws: An error if there are no rows, no columns, or the column contains a null or illegal value.
	///
	/// - Returns: The value of the leftmost column in the first row.
	public func scalar<T: ColumnConvertible>() throws -> T {
		guard let row = try firstRow() else {
			throw DatabaseError("Statement returned no rows")
		}
		return try row.value(at: 0)
	}
}
