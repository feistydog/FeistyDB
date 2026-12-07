//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Row {
	/// Returns the value of the column at `index` converted using `converter`.
	///
	/// - Throws: An error if `index` is out of bounds, the column is null, or `converter` throws.
	public func value<T>(at index: Int, using converter: ColumnConverter<T>) throws -> T {
		guard let value = try optionalValue(at: index, converter) else {
			throw DatabaseError("Database null encountered at column \(index)")
		}
		return value
	}

	/// Returns the value of the column at `index` converted using `converter`, or `nil` if null.
	///
	/// - Throws: An error if `index` is out of bounds or `converter` throws.
	public func value<T>(at index: Int, using converter: ColumnConverter<T>) throws -> T? {
		try optionalValue(at: index, converter)
	}

	/// Returns the value of the column named `name` converted using `converter`.
	public func value<T>(named name: String, using converter: ColumnConverter<T>) throws -> T {
		try value(at: statement.index(ofColumn: name), using: converter)
	}

	/// Returns the value of the column named `name` converted using `converter`, or `nil` if null.
	public func value<T>(named name: String, using converter: ColumnConverter<T>) throws -> T? {
		try value(at: statement.index(ofColumn: name), using: converter)
	}

	private func optionalValue<T>(at index: Int, _ converter: ColumnConverter<T>) throws -> T? {
		guard index >= 0, index < self.columnCount else {
			throw DatabaseError("Column index \(index) out of bounds")
		}
		let stmt = statement.stmt
		let idx = Int32(index)
		guard sqlite3_column_type(stmt, idx) != SQLITE_NULL else {
			return nil
		}
		return try converter.convert(stmt, idx)
	}
}
