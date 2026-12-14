//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

/// A type that can be initialized from a result row.
///
/// ``RowConvertible`` gives a type a single conversion from a result row.
/// Use ``RowConverter`` directly when a type needs more than one conversion.
///
/// ```swift
/// struct Person: RowConvertible {
///     let firstName: String
///     let lastName: String?
///
///     init(row: Row) throws {
///         firstName = try row.value(at: 0)
///         lastName = try row.value(at: 1)
///     }
/// }
///
/// let people = try db.query(RowConverter<Person>.default, sql: "SELECT first_name, last_name FROM person;")
/// ```
public protocol RowConvertible: SendableMetatype {
	/// Creates an instance from the values in `row`.
	///
	/// - Parameter row: A result row.
	///
	/// - Throws: An error if initialization fails.
	init(row: Row) throws
}

extension RowConverter where T: RowConvertible {
	/// The type's own ``RowConvertible`` conversion.
	public static var `default`: Self {
		Self { row in
			try T(row: row)
		}
	}
}
