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
	/// - Parameter type: The type of object to create from each row.
	/// - Parameter converter: A `RowConverter` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - returns: The result rows converter to `type`.
	public func query<T>(as type: T.Type = T.self, _ converter: RowConverter<T>, sql: String) throws -> [T] {
		let statement = try prepare(sql: sql)
		var results = [T]()
		try statement.results(as: type, converter) { object in
			results.append(object)
		}
		return results
	}

	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter type: The type of object to create from each row.
	/// - Parameter converter: A `RowConverter` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	/// - Parameter parameters: A collection of values to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - returns: The result rows converter to `type`.
	public func query<T, C: Collection>(as type: T.Type = T.self, _ converter: RowConverter<T>, sql: String, parameters: C) throws -> [T] where C.Element: ParameterBindable {
		let statement = try prepare(sql: sql)
		try statement.bind(parameterValues: parameters)
		var results = [T]()
		try statement.results(as: type, converter) { object in
			results.append(object)
		}
		return results
	}

	/// Returns all result rows from `sql` converted to `type` using `converter`.
	///
	/// - Parameter type: The type of object to create from each row.
	/// - Parameter converter: A `RowConverter` object to use for converting result rows to `type`.
	/// - Parameter sql: The SQL to execute.
	/// - Parameter parameters: A collection of name and value pairs to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL could not be compiled or executed, or if initialization fails.
	///
	/// - returns: The result rows converter to `type`.
	public func query<T, C: Collection>(as type: T.Type = T.self, _ converter: RowConverter<T>, sql: String, parameters: C) throws -> [T] where C.Element == (String, V: ParameterBindable) {
		let statement = try prepare(sql: sql)
		try statement.bind(parameters: parameters)
		var results = [T]()
		try statement.results(as: type, converter) { object in
			results.append(object)
		}
		return results
	}
}
