//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation

extension Statement {
	/// Returns the values of the columns at `indexes` for each row in the result set, converted using `converter`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Parameter indexes: The indexes of the desired columns.
	/// - Parameter converter: The converter to apply to each value.
	///
	/// - Throws: An error if any element of `indexes` is out of bounds, a column contains a null value, or `converter` throws.
	public func columns<S: Collection, T>(_ indexes: S, using converter: ColumnConverter<T>) throws -> [[T]] where S.Element == Int {
		var values = [[T]](repeating: [], count: indexes.count)
		try results { row in
			for (n, x) in indexes.enumerated() {
				values[n].append(try row.value(at: x, using: converter))
			}
		}
		return values
	}

	/// Returns the values of the column at `index` for each row in the result set, converted using `converter`.
	///
	/// - Parameter index: The index of the desired column.
	/// - Parameter converter: The converter to apply to each value.
	///
	/// - Throws: An error if `index` is out of bounds, the column contains a null value, or `converter` throws.
	public func column<T>(_ index: Int, using converter: ColumnConverter<T>) throws -> [T] {
		var values = [T]()
		try results { row in
			values.append(try row.value(at: index, using: converter))
		}
		return values
	}

	/// Returns the values of the leftmost column for each row in the result set, converted using `converter`.
	///
	/// This is a shortcut for `column(0, using: converter)`.
	///
	/// - Parameter converter: The converter to apply to each value.
	///
	/// - Throws: An error if there are no columns, the column contains a null value, or `converter` throws.
	public func leftmostColumn<T>(using converter: ColumnConverter<T>) throws -> [T] {
		try column(0, using: converter)
	}

	/// Returns the value of the leftmost column in the first row, converted using `converter`, or `nil` if there are no rows or the value is null.
	///
	/// - Requires: The statement has not been stepped since it was prepared or reset.
	public func scalar<T>(using converter: ColumnConverter<T>) throws -> T? {
		try firstRow()?.value(at: 0, using: converter)
	}

	/// Returns the value of the leftmost column in the first row, converted using `converter`.
	///
	/// - Requires: The statement has not been stepped since it was prepared or reset.
	///
	/// - Throws: An error if there are no rows, no columns, the value is null, or `converter` throws.
	///
	/// - Note: This overload is disfavored so that when both overloads match, such as
	///   with an optional result and a converter like ``ColumnConverter/json(decoder:)`` that also applies to
	///   `Optional`, the optional-returning overload is chosen.
	@_disfavoredOverload
	public func scalar<T>(using converter: ColumnConverter<T>) throws -> T {
		guard let row = try firstRow() else {
			throw DatabaseError("Statement returned no rows")
		}
		return try row.value(at: 0, using: converter)
	}
}

