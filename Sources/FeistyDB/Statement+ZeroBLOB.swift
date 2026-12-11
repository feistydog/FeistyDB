//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Statement {
	/// Binds a BLOB filled with zeroes to the SQL parameter at `index`.
	///
	/// The BLOB's contents may be updated using [incremental BLOB I/O](https://sqlite.org/c3ref/blob_open.html).
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index <= parameterCount`.
	/// - Requires: `length >= 0`.
	///
	/// - Parameter index: The index of the SQL parameter to bind.
	/// - Parameter length: The desired length of the BLOB in bytes.
	///
	/// - Throws: An error if the BLOB could not be bound.
	public func bindZeroBLOB(toParameter index: Int, length: Int) throws {
		guard length >= 0 else {
			throw DatabaseError("Invalid zeroblob length \(length)")
		}
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Parameter index \(index) out of range")
		}
		let n = UInt64(length)
		guard sqlite3_bind_zeroblob64(stmt, idx, n) == SQLITE_OK else {
			throw SQLiteError("Error binding zeroblob of length \(n) to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}

	/// Binds a BLOB filled with zeroes to the SQL parameter `name`.
	///
	/// The BLOB's contents may be updated using [incremental BLOB I/O](https://sqlite.org/c3ref/blob_open.html).
	///
	/// - Requires: `length >= 0`.
	///
	/// - Parameter name: The name of the SQL parameter to bind.
	/// - Parameter length: The desired length of the BLOB in bytes.
	///
	/// - Throws: An error if the SQL parameter `name` does not exist or the BLOB could not be bound.
	public func bindZeroBLOB(toParameter name: String, length: Int) throws {
		guard length >= 0 else {
			throw DatabaseError("Invalid zeroblob length \(length)")
		}
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}
		let n = UInt64(length)
		guard sqlite3_bind_zeroblob64(stmt, idx, n) == SQLITE_OK else {
			throw SQLiteError("Error binding zeroblob of length \(n) to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}
