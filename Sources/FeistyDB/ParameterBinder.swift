//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// A way of binding a value of type `T` to an SQL parameter.
///
/// The binding counterpart of ``ColumnConverter``:
///
/// ```swift
/// try statement.bind(value: date, using: .timeIntervalSince1970, toParameter: 1)
/// ```
///
/// Most binders convert to a type that is already ``ParameterBindable``:
///
/// ```swift
/// extension ParameterBinder where T == Money {
///     static var cents: Self { Self { $0.cents } }
/// }
/// ```
public struct ParameterBinder<T>: Sendable {
	/// Binds `value` to parameter `idx` of `stmt`.
	public let bind: @Sendable (_ value: T, _ stmt: SQLitePreparedStatement, _ idx: Int32) throws -> Void

	/// Creates a binder operating directly on the prepared statement.
	public init(raw bind: @escaping @Sendable (_ value: T, _ stmt: SQLitePreparedStatement, _ idx: Int32) throws -> Void) {
		self.bind = bind
	}

	/// Creates a binder that converts `T` to `U` with `transform` and binds the result.
	public init<U: ParameterBindable>(_ transform: @escaping @Sendable (T) throws -> U) {
		self.bind = { value, stmt, idx in try transform(value).bind(to: stmt, parameter: idx) }
	}

	/// Creates a binder that converts `T` to a ``DatabaseValue`` and binds that.
	public init(databaseValue transform: @escaping @Sendable (_ value: T) throws -> DatabaseValue) {
		self.init(transform)
	}
}

extension ParameterBinder where T: ParameterBindable {
	/// The type's own ``ParameterBindable`` binding.
	public static var `default`: Self {
		Self(raw: { value, stmt, idx in try value.bind(to: stmt, parameter: idx) })
	}
}

// MARK: - Built-in bindings

extension ParameterBinder where T == Date {
	/// Seconds since 00:00:00 UTC on 1 January 2001 bound as REAL (same as `Date: ParameterBindable`).
	public static var timeIntervalSinceReferenceDate: Self {
		Self { $0.timeIntervalSinceReferenceDate }
	}

	/// Seconds since the Unix epoch bound as REAL.
	public static var timeIntervalSince1970: Self {
		Self { $0.timeIntervalSince1970 }
	}

	/// An ISO 8601 string.
	@available(macOS 12, iOS 15, tvOS 15, watchOS 8, *)
	public static var iso8601: Self {
		Self { $0.formatted(.iso8601) }
	}
}

extension ParameterBinder where T == UUID {
	/// A UUID bound as its 16 raw bytes.
	public static var uuidBytes: Self {
		Self { (uuid: UUID) in withUnsafeBytes(of: uuid.uuid) { Data($0) } }
	}

	/// A UUID bound as its lowercase canonical string (same as `UUID: ParameterBindable`).
	public static var uuidString: Self { .default }
}

extension ParameterBinder where T: RawRepresentable & SendableMetatype, T.RawValue: ParameterBindable {
	/// A `RawRepresentable` bound as its raw value.
	public static var rawValue: Self {
		Self { $0.rawValue }
	}
}

extension ParameterBinder where T: Encodable & SendableMetatype {
	/// An `Encodable` value bound as JSON text encoded with `encoder`.
	///
	/// JSON is bound as TEXT because SQLite's JSON functions interpret a BLOB as JSONB,
	/// and only accept a BLOB containing JSON text for backwards compatibility.
	///
	/// To store JSONB, SQLite's binary JSON format, convert in SQL with `jsonb()`
	/// and read it back with `json()`:
	///
	/// ```sql
	/// INSERT INTO t(doc) VALUES (jsonb(?));
	/// SELECT json(doc) FROM t;
	/// ```
	///
	/// - Parameter encoder: The encoder to use.
	public static func json(encoder: JSONEncoder = JSONEncoder()) -> Self {
		Self(raw: { value, stmt, idx in
			let data = try encoder.encode(value)
			try data.withUnsafeBytes {
				guard sqlite3_bind_text64(stmt, idx, $0.baseAddress?.assumingMemoryBound(to: CChar.self), UInt64(data.count), SQLITE_TRANSIENT, UInt8(SQLITE_UTF8)) == SQLITE_OK else {
					throw SQLiteError("Error binding JSON text to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
				}
			}
		})
	}
}
