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
			try i.bind(to: stmt, parameter: idx)

		case .float(let f):
			try f.bind(to: stmt, parameter: idx)

		case .text(let t):
			try t.bind(to: stmt, parameter: idx)

		case .blob(let b):
			try b.bind(to: stmt, parameter: idx)

		case .null:
			guard sqlite3_bind_null(stmt, idx) == SQLITE_OK else {
				throw SQLiteError("Error binding null to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
			}
		}
	}
}
