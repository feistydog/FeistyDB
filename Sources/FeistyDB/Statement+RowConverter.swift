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
	/// - Parameter type: The type of object to create from each row.
	/// - Parameter converter: A `RowConverter` object to use for converting result rows to `type`.
	/// - Parameter block: A closure applied to each resultant object.
	/// - Parameter object: A resultant object.
	///
	/// - Throws: Any error thrown in `block` or an error if the statement did not successfully run to completion or object initialization fails.
	public func results<T>(as type: T.Type = T.self, _ converter: RowConverter<T>, _ block: ((_ object: T) throws -> ())) throws {
		try results { row in
			try block(converter.convert(row))
		}
	}
}
