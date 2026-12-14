//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation

extension Statement {
	/// Returns the values of the column at `index` for each row in the result set, converted using `converter`.
	public func column<T>(_ index: Int, using converter: ColumnConverter<T>) throws -> [T] {
		var values = [T]()
		try results { row in
			values.append(try row.value(at: index, using: converter))
		}
		return values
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
	///   with an optional result and a converter like `.json()` that also applies to
	///   `Optional`, the optional-returning overload is chosen.
	@_disfavoredOverload
	public func scalar<T>(using converter: ColumnConverter<T>) throws -> T {
		guard let row = try firstRow() else {
			throw DatabaseError("Statement returned no rows")
		}
		return try row.value(at: 0, using: converter)
	}
}

