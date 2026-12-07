//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension DatabaseValue: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		switch self {
		case .integer(let i):
			guard sqlite3_bind_int64(stmt, idx, i) == SQLITE_OK else {
				throw SQLiteError("Error binding Int64 \(i) to parameter \(idx)", takingDescriptionFromStatement: stmt)
			}

		case .float(let f):
			guard sqlite3_bind_double(stmt, idx, f) == SQLITE_OK else {
				throw SQLiteError("Error binding Double \(f) to parameter \(idx)", takingDescriptionFromStatement: stmt)
			}

		case .text(let t):
			guard sqlite3_bind_text(stmt, idx, t, -1, SQLITE_TRANSIENT) == SQLITE_OK else {
				throw SQLiteError("Error binding String \"\(t)\" to parameter \(idx)", takingDescriptionFromStatement: stmt)
			}

		case .blob(let b):
			try b.withUnsafeBytes {
				guard sqlite3_bind_blob64(stmt, idx, $0.baseAddress, UInt64(b.count), SQLITE_TRANSIENT) == SQLITE_OK else {
					throw SQLiteError("Error binding Data to parameter \(idx)", takingDescriptionFromStatement: stmt)
				}
			}

		case .null:
			guard sqlite3_bind_null(stmt, idx) == SQLITE_OK else {
				throw SQLiteError("Error binding null to parameter \(idx)", takingDescriptionFromStatement: stmt)
			}
		}
	}
}
