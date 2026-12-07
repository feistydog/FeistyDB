//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// A conversion from a non-null column in a result row to a value of type `T`.
///
/// `ColumnConvertible` gives each type exactly one representation. A `ColumnConverter`
/// lets the call site choose the representation instead:
///
/// ```swift
/// let created: Date = try row.value(at: 0, using: .timeIntervalSince1970)
/// let tag: UUID? = try row.value(named: "tag", using: .uuidString)
/// ```
///
/// Most converters are built from a type that is already `ColumnConvertible`:
///
/// ```swift
/// extension ColumnConverter where T == Money {
///     static var cents: Self { Self { (cents: Int64) in Money(cents: cents) } }
/// }
/// ```
public struct ColumnConverter<T>: Sendable {
	/// Converts column `idx` of `stmt` to `T`.
	///
	/// - Precondition: `sqlite3_column_type(stmt, idx) != SQLITE_NULL`.
	public let convert: @Sendable (_ stmt: SQLitePreparedStatement, _ idx: Int32) throws -> T

	/// Creates a converter operating directly on the prepared statement.
	///
	/// This is the fastest form and mirrors `ColumnConvertible.init(_:column:)`.
	public init(raw convert: @escaping @Sendable (_ stmt: SQLitePreparedStatement, _ idx: Int32) throws -> T) {
		self.convert = convert
	}

	/// Creates a converter that reads the column as `U` and converts it to `T` with `transform`.
	public init<U: ColumnConvertible & SendableMetatype>(_ transform: @escaping @Sendable (U) throws -> T) {
		self.convert = { stmt, idx in try transform(U(stmt, column: idx)) }
	}

	/// Creates a converter from the column's ``DatabaseValue``.
	///
	/// Useful when the stored type varies; costs materializing a `DatabaseValue`.
	public init(databaseValue transform: @escaping @Sendable (_ value: DatabaseValue) throws -> T) {
		self.convert = { stmt, idx in try transform(DatabaseValue(stmt, column: idx)) }
	}

	/// Returns a converter that applies `transform` to the result of this converter.
	public func map<U>(_ transform: @escaping @Sendable (T) throws -> U) -> ColumnConverter<U> {
		ColumnConverter<U>(raw: { stmt, idx in try transform(self.convert(stmt, idx)) })
	}
}

extension ColumnConverter where T: ColumnConvertible & SendableMetatype {
	/// The type's own `ColumnConvertible` conversion.
	public static var `default`: Self {
		Self(raw: { stmt, idx in try T(stmt, column: idx) })
	}
}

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
	public func front<T>(using converter: ColumnConverter<T>) throws -> T? {
		guard let row = try firstRow() else {
			return nil
		}
		return try row.value(at: 0, using: converter)
	}
}
