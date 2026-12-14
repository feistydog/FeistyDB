//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation

/// A struct responsible for converting a result row to `T`.
///
/// If a table `person` is defined as
///
/// ```
/// CREATE TABLE person(first_name TEXT, last_name TEXT);
/// ```
///
/// and a corresponding `Person` struct is defined as
///
/// ```swift
/// struct Person {
///     let firstName: String
///     let lastName: String
/// }
/// ```
///
/// An implementation of ``RowConverter`` for `Person` could be:
///
/// ```swift
/// extension RowConverter where T == Person {
///     static var person: RowConverter<Person> {
///         RowConverter { row in
///             let firstName: String = try row.value(at: 0)
///             let lastName: String = try row.value(at: 1)
///             return Person(firstName: firstName, lastName: lastName)
///         }
///     }
/// }
/// ```
///
/// The row converter could be used from a database connection as:
///
/// ```swift
/// let sql = "SELECT * FROM person LIMIT 1;"
/// let someone = try db.query(.person, sql: sql).first
/// ```
public struct RowConverter<T>: Sendable {
	/// Converts `row` to `T` and returns the result.
	///
	/// - Parameter row: A ``Row`` object.
	///
	/// - Throws: An error if the type conversion could not be accomplished.
	public let convert: @Sendable (_ row: Row) throws -> T

	/// Creates a new row converter.
	///
	/// - Parameter convert: A closure converting `row` to `T`.
	/// - Parameter row: A ``Row`` object.
	public init(convert: @escaping @Sendable (_ row: Row) throws -> T) {
		self.convert = convert
	}
}
