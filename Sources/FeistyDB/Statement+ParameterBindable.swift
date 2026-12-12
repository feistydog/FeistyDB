//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Statement {
	/// Binds `value` to the SQL parameter at `index`.
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index <= parameterCount`.
	///
	/// - Parameter value: The desired value of the SQL parameter.
	/// - Parameter index: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `value` could not be bound.
	public func bind<T: ParameterBindable>(value: T, toParameter index: Int) throws {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Parameter index \(index) out of range")
		}
		try value.bind(to: stmt, parameter: idx)
	}

	/// Binds `value` to the SQL parameter at `index`.
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index <= parameterCount`.
	///
	/// - Parameter value: The desired value of the SQL parameter.
	/// - Parameter index: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `value` could not be bound.
	public func bind<T: ParameterBindable>(value: T?, toParameter index: Int) throws {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Parameter index \(index) out of range")
		}
		if let value = value {
			try value.bind(to: stmt, parameter: idx)
		} else {
			guard sqlite3_bind_null(stmt, idx) == SQLITE_OK else {
				throw SQLiteError("Error binding null to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
			}
		}
	}

	/// Binds `value` to the SQL parameter `name`.
	///
	/// - Parameter value: The desired value of the SQL parameter.
	/// - Parameter name: The name of the SQL parameter to bind.
	///
	/// - Throws: An error if the SQL parameter `name` does not exist or `value` could not be bound.
	public func bind<T: ParameterBindable>(value: T, toParameter name: String) throws {
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}

		try value.bind(to: stmt, parameter: idx)
	}

	/// Binds `value` to the SQL parameter `name`.
	///
	/// - Parameter value: The desired value of the SQL parameter.
	/// - Parameter name: The name of the SQL parameter to bind.
	///
	/// - Throws: An error if the SQL parameter `name` does not exist or `value` could not be bound.
	public func bind<T: ParameterBindable>(value: T?, toParameter name: String) throws {
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}

		if let value = value {
			try value.bind(to: stmt, parameter: idx)
		} else {
			guard sqlite3_bind_null(stmt, idx) == SQLITE_OK else {
				throw SQLiteError("Error binding null to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
			}
		}
	}
}

extension Statement {
	/// Binds the *n* parameters in `values` to the first *n* SQL parameters of `self`.
	///
	/// - Parameter values: A collection of values to bind to SQL parameters.
	///
	/// - Throws: An error if one of `values` could not be bound.
	///
	/// - Returns: `self`.
	@discardableResult
	public func bind<C: Collection>(parameterValues values: C) throws -> Statement where C.Element: ParameterBindable {
		var index: Int32 = 1
		for value in values {
			try value.bind(to: stmt, parameter: index)
			index += 1
		}
		return self
	}

	/// Binds *value* to SQL parameter *name* for each (*name*, *value*) in `parameters`.
	///
	/// - Parameter parameters: A collection of name and value pairs to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL parameter *name* does not exist or *value* could not be bound.
	///
	/// - Returns: `self`.
	@discardableResult
	public func bind<C: Collection, V: ParameterBindable>(parameters: C) throws -> Statement where C.Element == (key: String, value: V) {
		for (name, value) in parameters {
			let index = sqlite3_bind_parameter_index(stmt, name)
			guard index > 0 else {
				throw DatabaseError("Unknown parameter \"\(name)\"")
			}
			try value.bind(to: stmt, parameter: index)
		}
		return self
	}
}

extension Statement {
	/// Binds the *n* parameters in `values` to the first *n* SQL parameters of `self`.
	///
	/// - Requires: `values.count <= self.parameterCount`.
	///
	/// - Parameter values: A series of values to bind to SQL parameters.
	///
	/// - Throws: An error if one of `values` could not be bound.
	///
	/// - Returns: `self`.
	@discardableResult
	public func bind(parameterValues values: [ParameterBindable?]) throws -> Statement {
		var index: Int32 = 1
		for value in values {
			if let value = value {
				try value.bind(to: stmt, parameter: index)
			} else {
				guard sqlite3_bind_null(stmt, index) == SQLITE_OK else {
					throw SQLiteError("Error binding null to \(parameterDescription(stmt, index))", takingDescriptionFromStatement: stmt)
				}
			}
			index += 1
		}
		return self
	}

	/// Binds *value* to SQL parameter *name* for each (*name*, *value*) in `parameters`.
	///
	/// - Parameter parameters: A series of name and value pairs to bind to SQL parameters.
	///
	/// - Throws: An error if the SQL parameter *name* does not exist or *value* could not be bound.
	///
	/// - Returns: `self`.
	@discardableResult
	public func bind(parameters: [String: ParameterBindable?]) throws -> Statement {
		for (name, value) in parameters {
			let index = sqlite3_bind_parameter_index(stmt, name)
			guard index > 0 else {
				throw DatabaseError("Unknown parameter \"\(name)\"")
			}
			if let value = value {
				try value.bind(to: stmt, parameter: index)
			} else {
				guard sqlite3_bind_null(stmt, index) == SQLITE_OK else {
					throw SQLiteError("Error binding null to \(parameterDescription(stmt, index))", takingDescriptionFromStatement: stmt)
				}
			}
		}
		return self
	}
}
