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
/// Most binders convert to a type that is already `ParameterBindable`:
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
	/// The type's own `ParameterBindable` binding.
	public static var `default`: Self {
		Self(raw: { value, stmt, idx in try value.bind(to: stmt, parameter: idx) })
	}
}

/// A value paired with the binder to use for it.
///
/// Lets converter-bound values be mixed with ordinary values in the existing
/// `parameterValues:` and `parameters:` APIs without any new overloads:
///
/// ```swift
/// try db.execute(sql: "INSERT INTO event(name, at) VALUES (?, ?);",
///                parameterValues: ["launch", Bound(date, using: .timeIntervalSince1970)])
/// ```
public struct Bound<T>: ParameterBindable {
	public let value: T
	public let binder: ParameterBinder<T>

	public init(_ value: T, using binder: ParameterBinder<T>) {
		self.value = value
		self.binder = binder
	}

	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		try binder.bind(value, stmt, idx)
	}
}

extension Bound: Sendable where T: Sendable {}

extension Statement {
	/// Binds `value` to the SQL parameter at `index` using `binder`.
	public func bind<T>(value: T, using binder: ParameterBinder<T>, toParameter index: Int) throws {
		try binder.bind(value, stmt, Int32(index))
	}

	/// Binds `value` to the SQL parameter at `index` using `binder`, or binds null if `value` is `nil`.
	public func bind<T>(value: T?, using binder: ParameterBinder<T>, toParameter index: Int) throws {
		if let value {
			try binder.bind(value, stmt, Int32(index))
		}
		else {
			try bindNull(toParameter: index)
		}
	}

	/// Binds `value` to the SQL parameter named `name` using `binder`.
	public func bind<T>(value: T, using binder: ParameterBinder<T>, toParameter name: String) throws {
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}
		try binder.bind(value, stmt, idx)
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
				throw DatabaseError("\"\(string)\" is not a valid ISO 8601 date")
			}
			return date
		}
	}
}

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

extension ColumnConverter where T == UUID {
	/// A UUID stored as its 16 raw bytes (same as `UUID: ColumnConvertible`).
	public static var uuidBytes: Self { .default }

	/// A UUID stored as its canonical string.
	public static var uuidString: Self {
		Self { (string: String) in
			guard let uuid = UUID(uuidString: string) else {
				throw DatabaseError("\"\(string)\" is not a valid UUID")
			}
			return uuid
		}
	}
}

extension ParameterBinder where T == UUID {
	/// A UUID bound as its 16 raw bytes (same as `UUID: ParameterBindable`).
	public static var uuidBytes: Self { .default }

	/// A UUID bound as its canonical string.
	public static var uuidString: Self {
		Self { $0.uuidString }
	}
}

extension ColumnConverter where T: RawRepresentable & SendableMetatype, T.RawValue: ColumnConvertible {
	/// A `RawRepresentable` stored as its raw value; throws on an unknown raw value.
	public static var rawValue: Self {
		Self { (raw: T.RawValue) in
			guard let value = T(rawValue: raw) else {
				throw DatabaseError("Invalid raw value \(raw) for \(T.self)")
			}
			return value
		}
	}
}

extension ParameterBinder where T: RawRepresentable, T.RawValue: ParameterBindable {
	/// A `RawRepresentable` bound as its raw value.
	public static var rawValue: Self {
		Self { $0.rawValue }
	}
}
