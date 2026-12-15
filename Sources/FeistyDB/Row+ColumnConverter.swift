//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Row {
	/// Returns the value of the column at `index` converted using `converter`, or `nil` if null.
	///
	/// - Throws: An error if `index` is out of bounds or `converter` throws.
	public func value<T>(at index: Int, using converter: ColumnConverter<T>) throws -> T? {
		try validateColumnIndex(index)
		let stmt = statement.stmt
		let idx = Int32(index)
		guard sqlite3_column_type(stmt, idx) != SQLITE_NULL else {
			return nil
		}
		return try converter.convert(stmt, idx)
	}

	/// Returns the value of the column at `index` converted using `converter`.
	///
	/// - Throws: An error if `index` is out of bounds, the column is null, or `converter` throws.
	///
	/// - Note: This overload is disfavored so that when both overloads match, such as
	///   with an optional result and a converter like ``ColumnConverter/json(decoder:)`` that also applies to
	///   `Optional`, the optional-returning overload is chosen.
	@_disfavoredOverload
	public func value<T>(at index: Int, using converter: ColumnConverter<T>) throws -> T {
		guard let value: T = try value(at: index, using: converter) else {
			throw DatabaseError("Database null encountered at column \(index)")
		}
		return value
	}

	/// Returns the value of the column named `name` converted using `converter`, or `nil` if null.
	///
	/// - Throws: An error if the column does not exist or converter throws.
	public func value<T>(named name: String, using converter: ColumnConverter<T>) throws -> T? {
		try value(at: statement.index(ofColumn: name), using: converter)
	}

	/// Returns the value of the column named `name` converted using `converter`.
	///
	/// - Throws: An error if the column does not exist, the column is null, or `converter` throws.
	///
	/// - Note: This overload is disfavored so that when both overloads match, such as
	///   with an optional result and a converter like ``ColumnConverter/json(decoder:)`` that also applies to
	///   `Optional`, the optional-returning overload is chosen.
	@_disfavoredOverload
	public func value<T>(named name: String, using converter: ColumnConverter<T>) throws -> T {
		try value(at: statement.index(ofColumn: name), using: converter)
	}
}
