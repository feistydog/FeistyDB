//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation

extension Database {
	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter converter: A ``RowConverter`` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func query<T>(_ converter: RowConverter<T>, sql: String) throws -> [T] {
		try prepare(sql: sql).rows(using: converter)
	}

	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter converter: A ``RowConverter`` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	/// - Parameter parameterValues: A collection of values to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func query<T, C: Collection>(_ converter: RowConverter<T>, sql: String, parameterValues: C) throws -> [T] where C.Element: ParameterBindable {
		try prepare(sql: sql).bind(parameterValues: parameterValues).rows(using: converter)
	}

	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter converter: A ``RowConverter`` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	/// - Parameter parameters: A collection of name and value pairs to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func query<T, C: Collection, V: ParameterBindable>(_ converter: RowConverter<T>, sql: String, parameters: C) throws -> [T] where C.Element == (key: String, value: V) {
		try prepare(sql: sql).bind(parameters: parameters).rows(using: converter)
	}
}

extension Database {
	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter converter: A ``RowConverter`` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	/// - Parameter parameterValues: A series of values to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func query<T>(_ converter: RowConverter<T>, sql: String, parameterValues: [ParameterBindable?]) throws -> [T] {
		try prepare(sql: sql).bind(parameterValues: parameterValues).rows(using: converter)
	}

	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter converter: A ``RowConverter`` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	/// - Parameter parameters: A series of name and value pairs to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func query<T>(_ converter: RowConverter<T>, sql: String, parameters: [String: ParameterBindable?]) throws -> [T] {
		try prepare(sql: sql).bind(parameters: parameters).rows(using: converter)
	}
}
