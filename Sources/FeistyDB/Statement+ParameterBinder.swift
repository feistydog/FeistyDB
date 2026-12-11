//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Statement {
	/// Binds `value` to the SQL parameter at `index` using `binder`.
	public func bind<T>(value: T, using binder: ParameterBinder<T>, toParameter index: Int) throws {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Parameter index \(index) out of range")
		}
		try binder.bind(value, stmt, idx)
	}

	/// Binds `value` to the SQL parameter at `index` using `binder`, or binds null if `value` is `nil`.
	public func bind<T>(value: T?, using binder: ParameterBinder<T>, toParameter index: Int) throws {
		if let value {
			guard let idx = Int32(exactly: index) else {
				throw DatabaseError("Parameter index \(index) out of range")
			}
			try binder.bind(value, stmt, idx)
		} else {
			try bindNull(toParameter: index)
		}
	}

	/// Binds `value` to the SQL parameter named `name` using `binder`.
	public func bind<T>(value: T, using binder: ParameterBinder<T>, toParameter name: String) throws {
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}
		try binder.bind(value, stmt, idx)
	}

	/// Binds `value` to the SQL parameter named `name` using `binder`, or binds null if `value` is `nil`.
	public func bind<T>(value: T?, using binder: ParameterBinder<T>, toParameter name: String) throws {
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}
		if let value {
			try binder.bind(value, stmt, idx)
		} else {
			guard sqlite3_bind_null(stmt, idx) == SQLITE_OK else {
				throw SQLiteError("Error binding null to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
			}
		}
	}
}
