//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation

extension Statement {
	/// Executes the statement, converts each result row to `type` using `converter`, and applies `block` to each resultant object.
	///
	/// - Parameter converter: A ``RowConverter`` object to use for converting result rows to `type`.
	/// - Parameter block: A closure applied to each resultant object.
	/// - Parameter object: A resultant object.
	///
	/// - Throws: Any error thrown in `block` or an error if the statement did not successfully run to completion or object initialization fails.
	public func results<T>(_ converter: RowConverter<T>, _ block: ((_ object: T) throws -> ())) throws {
		try results { row in
			try block(converter.convert(row))
		}
	}

	/// Executes the statement and returns the result rows converted to `type` using `converter`.
	///
	/// Unlike mapping the statement as a `Sequence`, this reports errors that occur while stepping the statement.
	///
	/// - Parameter converter: A ``RowConverter`` object to use for converting result rows to `type`.
	///
	/// - Throws: An error if the statement did not successfully run to completion or object initialization fails.
	///
	/// - Returns: The result rows converted to `type`.
	public func rows<T>(using converter: RowConverter<T>) throws -> [T] {
		var objects = [T]()
		try results(converter) { object in
			objects.append(object)
		}
		return objects
	}
}
