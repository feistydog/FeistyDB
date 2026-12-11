//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Statement {
	/// Binds database `NULL` to the SQL parameter at `index`.
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index <= parameterCount`.
	///
	/// - Parameter index: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `NULL` could not be bound.
	public func bindNull(toParameter index: Int) throws {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Parameter index \(index) out of range")
		}
		guard sqlite3_bind_null(stmt, idx) == SQLITE_OK else {
			throw SQLiteError("Error binding null to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}

	/// Binds database `NULL` to the SQL parameter `name`.
	///
	/// - Parameter name: The name of the SQL parameter to bind.
	///
	/// - Throws: An error if the SQL parameter `name` does not exist or `NULL` could not be bound.
	public func bindNull(toParameter name: String) throws {
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}
		guard sqlite3_bind_null(stmt, idx) == SQLITE_OK else {
			throw SQLiteError("Error binding null to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}
