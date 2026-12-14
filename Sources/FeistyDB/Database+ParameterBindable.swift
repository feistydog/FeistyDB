//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// Executes `sql` with the *n* parameters in `values` bound to the first *n* SQL parameters of `sql`.
	///
	/// - Requires: `sql` does not return any result rows.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter values: A collection of values to bind to SQL parameters.
	///
	/// - Throws: An error if `sql` could not be compiled, `values` could not be bound, or the statement returned any result rows or could not be executed.
	public func execute<C: Collection>(sql: String, parameterValues values: C) throws where C.Element: ParameterBindable {
		try prepare(sql: sql).bind(parameterValues: values).execute()
	}

	/// Executes `sql` with *value* bound to SQL parameter *name* for each (*name*, *value*) in `parameters`.
	///
	/// - Requires: `sql` does not return any result rows.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter parameters: A collection of name and value pairs to bind to SQL parameters.
	///
	/// - Throws: An error if `sql` could not be compiled, `parameters` could not be bound, or the statement returned any result rows or could not be executed.
	public func execute<C: Collection, V: ParameterBindable>(sql: String, parameters: C) throws where C.Element == (key: String, value: V) {
		try prepare(sql: sql).bind(parameters: parameters).execute()
	}

	/// Executes `sql` with the *n* parameters in `values` bound to the first *n* SQL parameters of `sql` and applies `block` to each result row.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter values: A collection of values to bind to SQL parameters.
	/// - Parameter block: A closure applied to each result row.
	/// - Parameter row: A result row of returned data.
	///
	/// - Throws: Any error thrown in `block` or an error if `sql` could not be compiled, `values` could not be bound, or the statement could not be executed.
	public func results<C: Collection>(sql: String, parameterValues values: C, _ block: ((_ row: Row) throws -> ())) throws where C.Element: ParameterBindable {
		try prepare(sql: sql).bind(parameterValues: values).results(block)
	}

	/// Executes `sql` with *value* bound to SQL parameter *name* for each (*name*, *value*) in `parameters` and applies `block` to each result row.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter parameters: A collection of name and value pairs to bind to SQL parameters.
	/// - Parameter block: A closure applied to each result row.
	/// - Parameter row: A result row of returned data.
	///
	/// - Throws: Any error thrown in `block` or an error if `sql` could not be compiled, `parameters` could not be bound, or the statement could not be executed.
	public func results<C: Collection, V: ParameterBindable>(sql: String, parameters: C, _ block: ((_ row: Row) throws -> ())) throws where C.Element == (key: String, value: V) {
		try prepare(sql: sql).bind(parameters: parameters).results(block)
	}
}

extension Database {
	/// Executes `sql` with the *n* parameters in `values` bound to the first *n* SQL parameters of `sql`.
	///
	/// - Requires: `sql` does not return any result rows.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter values: A series of values to bind to SQL parameters.
	///
	/// - Throws: An error if `sql` could not be compiled, `values` could not be bound, or the statement returned any result rows or could not be executed.
	public func execute(sql: String, parameterValues values: [ParameterBindable?]) throws {
		try prepare(sql: sql).bind(parameterValues: values).execute()
	}

	/// Executes `sql` with *value* bound to SQL parameter *name* for each (*name*, *value*) in `parameters`.
	///
	/// - Requires: `sql` does not return any result rows.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter parameters: A dictionary of names and values to bind to SQL parameters.
	///
	/// - Throws: An error if `sql` could not be compiled, `parameters` could not be bound, or the statement returned any result rows or could not be executed.
	public func execute(sql: String, parameters: [String: ParameterBindable?]) throws {
		try prepare(sql: sql).bind(parameters: parameters).execute()
	}

	/// Executes `sql` with the *n* parameters in `values` bound to the first *n* SQL parameters of `sql` and applies `block` to each result row.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter values: A series of values to bind to SQL parameters.
	/// - Parameter block: A closure applied to each result row.
	/// - Parameter row: A result row of returned data.
	///
	/// - Throws: Any error thrown in `block` or an error if `sql` could not be compiled, `values` could not be bound, or the statement could not be executed.
	public func results(sql: String, parameterValues values: [ParameterBindable?], _ block: ((_ row: Row) throws -> ())) throws {
		try prepare(sql: sql).bind(parameterValues: values).results(block)
	}

	/// Executes `sql` with *value* bound to SQL parameter *name* for each (*name*, *value*) in `parameters` and applies `block` to each result row.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter parameters: A dictionary of names and values to bind to SQL parameters.
	/// - Parameter block: A closure applied to each result row.
	/// - Parameter row: A result row of returned data.
	///
	/// - Throws: Any error thrown in `block` or an error if `sql` could not be compiled, `parameters` could not be bound, or the statement could not be executed.
	public func results(sql: String, parameters: [String: ParameterBindable?], _ block: ((_ row: Row) throws -> ())) throws {
		try prepare(sql: sql).bind(parameters: parameters).results(block)
	}
}
