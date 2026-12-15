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
/// ``ColumnConvertible`` gives each type exactly one representation. A ``ColumnConverter``
/// lets the call site choose the representation instead:
///
/// ```swift
/// let created: Date = try row.value(at: 0, using: .timeIntervalSince1970)
/// let tag: UUID? = try row.value(named: "tag", using: .uuidString)
/// ```
///
/// Most converters are built from a type that is already ``ColumnConvertible``:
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
	/// This is the fastest form and mirrors ``ColumnConvertible/init(_:column:)``.
	public init(raw convert: @escaping @Sendable (_ stmt: SQLitePreparedStatement, _ idx: Int32) throws -> T) {
		self.convert = convert
	}

	/// Creates a converter that reads the column as `U` and converts it to `T` with `transform`.
	public init<U: ColumnConvertible>(_ transform: @escaping @Sendable (U) throws -> T) {
		self.convert = { stmt, idx in try transform(U(stmt, column: idx)) }
	}

	/// Creates a converter from the column's ``DatabaseValue``.
	///
	/// Useful when the stored type varies; costs materializing a ``DatabaseValue``.
	public init(databaseValue transform: @escaping @Sendable (_ value: DatabaseValue) throws -> T) {
		self.convert = { stmt, idx in try transform(DatabaseValue(stmt, column: idx)) }
	}

	/// Returns a converter that applies `transform` to the result of this converter.
	public func map<U>(_ transform: @escaping @Sendable (T) throws -> U) -> ColumnConverter<U> {
		ColumnConverter<U>(raw: { stmt, idx in try transform(self.convert(stmt, idx)) })
	}
}

extension ColumnConverter where T: ColumnConvertible {
	/// The type's own ``ColumnConvertible`` conversion.
	public static var `default`: Self {
		Self(raw: { stmt, idx in try T(stmt, column: idx) })
	}
}

// MARK: - Built-in conversions

extension ColumnConverter where T == Date {
	/// Seconds since 00:00:00 UTC on 1 January 2001 stored as REAL (same as `Date: ColumnConvertible`).
	public static var timeIntervalSinceReferenceDate: Self {
		Self { (seconds: Double) in Date(timeIntervalSinceReferenceDate: seconds) }
	}

	/// Seconds since the Unix epoch stored as REAL or INTEGER.
	public static var timeIntervalSince1970: Self {
		Self { (seconds: Double) in Date(timeIntervalSince1970: seconds) }
	}

	/// An ISO 8601 string, as produced by SQLite's `datetime()` and `strftime()` with a `T` separator.
	@available(macOS 12, iOS 15, tvOS 15, watchOS 8, *)
	public static var iso8601: Self {
		Self { (string: String) in
			guard let date = try? Date(string, strategy: .iso8601) else {
				throw DatabaseError("String is not a valid ISO 8601 date")
			}
			return date
		}
	}
}

extension ColumnConverter where T == UUID {
	/// A UUID stored as its 16 raw bytes.
	public static var uuidBytes: Self {
		Self { (data: Data) in
			guard data.count == 16 else {
				throw DatabaseError("BLOB of \(data.count) bytes is not a valid UUID")
			}
			return data.withUnsafeBytes { UUID(uuid: $0.load(as: uuid_t.self)) }
		}
	}

	/// A UUID stored as its canonical string (same as `UUID: ColumnConvertible`).
	public static var uuidString: Self { .default }
}

extension ColumnConverter where T: RawRepresentable & SendableMetatype, T.RawValue: ColumnConvertible {
	/// A `RawRepresentable` stored as its raw value; throws on an unknown raw value.
	public static var rawValue: Self {
		Self { (raw: T.RawValue) in
			guard let value = T(rawValue: raw) else {
				throw DatabaseError("Invalid raw value for \(T.self)")
			}
			return value
		}
	}
}

extension ColumnConverter where T: Decodable & SendableMetatype {
	/// A `Decodable` value stored as JSON text in a TEXT or BLOB, decoded with `decoder`.
	///
	/// JSONB, SQLite's binary JSON format, can't be decoded directly. Convert it to text
	/// in SQL with `json()`, for example `SELECT json(doc) FROM t;`.
	///
	/// - Parameter decoder: The decoder to use.
	public static func json(decoder: JSONDecoder = JSONDecoder()) -> Self {
		Self { (data: Data) in try decoder.decode(T.self, from: data) }
	}
}
