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
	/// - Parameter converter: A `RowConverter` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func query<T>(_ converter: RowConverter<T>, sql: String) throws -> [T] {
		let statement = try prepare(sql: sql)
		var results = [T]()
		try statement.results(converter) { object in
			results.append(object)
		}
		return results
	}

	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter converter: A `RowConverter` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	/// - Parameter parameterValues: A collection of values to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func query<T, C: Collection>(_ converter: RowConverter<T>, sql: String, parameterValues: C) throws -> [T] where C.Element: ParameterBindable {
		let statement = try prepare(sql: sql)
		try statement.bind(parameterValues: parameterValues)
		var results = [T]()
		try statement.results(converter) { object in
			results.append(object)
		}
		return results
	}

	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter converter: A `RowConverter` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	/// - Parameter parameters: A collection of name and value pairs to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func query<T, C: Collection, V: ParameterBindable>(_ converter: RowConverter<T>, sql: String, parameters: C) throws -> [T] where C.Element == (key: String, value: V) {
		let statement = try prepare(sql: sql)
		try statement.bind(parameters: parameters)
		var results = [T]()
		try statement.results(converter) { object in
			results.append(object)
		}
		return results
	}
}

extension Database {
	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter converter: A `RowConverter` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	/// - Parameter parameterValues: A series of values to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func query<T>(_ converter: RowConverter<T>, sql: String, parameterValues: [ParameterBindable?]) throws -> [T] {
		let statement = try prepare(sql: sql)
		try statement.bind(parameterValues: parameterValues)
		var results = [T]()
		try statement.results(converter) { object in
			results.append(object)
		}
		return results
	}

	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter converter: A `RowConverter` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	/// - Parameter parameters: A series of name and value pairs to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func query<T>(_ converter: RowConverter<T>, sql: String, parameters: [String: ParameterBindable?]) throws -> [T] {
		let statement = try prepare(sql: sql)
		try statement.bind(parameters: parameters)
		var results = [T]()
		try statement.results(converter) { object in
			results.append(object)
		}
		return results
	}
}
