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
		try binder.bind(value, stmt, Int32(index))
	}

	/// Binds `value` to the SQL parameter at `index` using `binder`, or binds null if `value` is `nil`.
	public func bind<T>(value: T?, using binder: ParameterBinder<T>, toParameter index: Int) throws {
		if let value {
			try binder.bind(value, stmt, Int32(index))
		}
		else {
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
}
