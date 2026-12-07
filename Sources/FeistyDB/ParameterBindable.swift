//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// A type that can bind its value directly to a parameter in an SQLite statement.
///
/// The implementation should use one of the `sqlite_bind_X()` functions documented at [Binding Values To Prepared Statements](https://sqlite.org/c3ref/bind_blob.html).
///
/// For example, the implementation for `Int64` is:
///
/// ```swift
/// extension Int64: ParameterBindable {
///     public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
///         guard sqlite3_bind_int64(stmt, idx, self) == SQLITE_OK else {
///             throw SQLiteError("Error binding Int64 \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
///         }
///     }
/// }
/// ```
public protocol ParameterBindable {
	/// Binds the value of `self` to the SQL parameter at `idx` in `stmt`.
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index < parameterCount`.
	///
	/// - Parameter stmt: An `sqlite3_stmt *` object.
	/// - Parameter idx: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `idx` is out of bounds or `self` could not be bound.
	func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws
}

extension Database {
	/// Executes `sql` with the *n* parameters in `values` bound to the first *n* SQL parameters of `sql` and applies `block` to each result row.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter values: A collection of values to bind to SQL parameters.
	/// - Parameter block: A closure called for each result row.
	/// - Parameter row: A result row of returned data.
	///
	/// - Throws: Any error thrown in `block` or an error if `sql` could not be compiled, `values` could not be bound, or the statement could not be executed.
	public func execute<C: Collection>(sql: String, parameterValues values: C, _ block: ((_ row: Row) throws -> ())? = nil) throws where C.Element: ParameterBindable {
		let statement = try prepare(sql: sql)
		try statement.bind(parameterValues: values)
		if let block = block {
			try statement.results(block)
		}
		else {
			try statement.execute()
		}
	}

	/// Executes `sql` with *value* bound to SQL parameter *name* for each (*name*, *value*) in `parameters` and applies `block` to each result row.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter parameters: A collection of name and value pairs to bind to SQL parameters.
	/// - Parameter block: A closure called for each result row.
	/// - Parameter row: A result row of returned data.
	///
	/// - Throws: Any error thrown in `block` or an error if `sql` could not be compiled, `parameters` could not be bound, or the statement could not be executed.
	public func execute<C: Collection>(sql: String, parameters: C, _ block: ((_ row: Row) throws -> ())? = nil) throws where C.Element == (String, V: ParameterBindable) {
		let statement = try prepare(sql: sql)
		try statement.bind(parameters: parameters)
		if let block = block {
			try statement.results(block)
		}
		else {
			try statement.execute()
		}
	}
}

extension Database {
	/// Executes `sql` with the *n* parameters in `values` bound to the first *n* SQL parameters of `sql` and applies `block` to each result row.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter values: A series of values to bind to SQL parameters.
	/// - Parameter block: A closure called for each result row.
	/// - Parameter row: A result row of returned data.
	///
	/// - Throws: Any error thrown in `block` or an error if `sql` could not be compiled, `values` could not be bound, or the statement could not be executed.
	public func execute(sql: String, parameterValues values: [ParameterBindable?], _ block: ((_ row: Row) throws -> ())? = nil) throws {
		let statement = try prepare(sql: sql)
		try statement.bind(parameterValues: values)
		if let block = block {
			try statement.results(block)
		}
		else {
			try statement.execute()
		}
	}

	/// Executes `sql` with *value* bound to SQL parameter *name* for each (*name*, *value*) in `parameters` and applies `block` to each result row.
	///
	/// - Parameter sql: The SQL statement to execute.
	/// - Parameter parameters: A dictionary of names and values to bind to SQL parameters.
	/// - Parameter block: A closure called for each result row.
	/// - Parameter row: A result row of returned data.
	///
	/// - Throws: Any error thrown in `block` or an error if `sql` could not be compiled, `parameters` could not be bound, or the statement could not be executed.
	public func execute(sql: String, parameters: [String: ParameterBindable?], _ block: ((_ row: Row) throws -> ())? = nil) throws {
		let statement = try prepare(sql: sql)
		try statement.bind(parameters: parameters)
		if let block = block {
			try statement.results(block)
		}
		else {
			try statement.execute()
		}
	}
}

extension Statement {
	/// Binds database `NULL` to the SQL parameter at `index`.
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index < parameterCount`.
	///
	/// - Parameter index: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `NULL` could not be bound.
	public func bindNull(toParameter index: Int) throws {
		let idx = Int32(index)
		guard sqlite3_bind_null(stmt, idx) == SQLITE_OK else {
			throw SQLiteError("Error binding null to parameter \(idx)", takingDescriptionFromStatement: stmt)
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
			throw SQLiteError("Error binding null to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Statement {
	/// Binds a BLOB filled with zeroes to the SQL parameter at `index`.
	///
	/// The BLOB's contents may be updated using [incremental BLOB I/O](https://sqlite.org/c3ref/blob_open.html).
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index < parameterCount`.
	/// - Requires: `length >= 0`.
	///
	/// - Parameter index: The index of the SQL parameter to bind.
	/// - Parameter length: The desired length of the BLOB in bytes.
	///
	/// - Throws: An error if the BLOB could not be bound.
	public func bindZeroBLOB(toParameter index: Int, length: Int) throws {
		let idx = Int32(index)
		let n = Int32(length)
		guard sqlite3_bind_zeroblob(stmt, idx, n) == SQLITE_OK else {
			throw SQLiteError("Error binding zeroblob of length \(n) to parameter \(idx)", takingDescriptionFromStatement: stmt)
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
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}
		let n = Int32(length)
		guard sqlite3_bind_zeroblob(stmt, idx, n) == SQLITE_OK else {
			throw SQLiteError("Error binding zeroblob of length \(n) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Statement {
	/// Binds `value` to the SQL parameter at `index`.
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index < parameterCount`.
	///
	/// - Parameter value: The desired value of the SQL parameter.
	/// - Parameter index: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `value` could not be bound.
	public func bind<T: ParameterBindable>(value: T, toParameter index: Int) throws {
		let idx = Int32(index)
		try value.bind(to: stmt, parameter: idx)
	}

	/// Binds `value` to the SQL parameter at `index`.
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index < parameterCount`.
	///
	/// - Parameter value: The desired value of the SQL parameter.
	/// - Parameter index: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `value` could not be bound.
	public func bind<T: ParameterBindable>(value: T?, toParameter index: Int) throws {
		let idx = Int32(index)
		if let value = value {
			try value.bind(to: stmt, parameter: idx)
		}
		else {
			guard sqlite3_bind_null(stmt, idx) == SQLITE_OK else {
				throw SQLiteError("Error binding null to parameter \(idx)", takingDescriptionFromStatement: stmt)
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
		}
		else {
			guard sqlite3_bind_null(stmt, idx) == SQLITE_OK else {
				throw SQLiteError("Error binding null to parameter \(idx)", takingDescriptionFromStatement: stmt)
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
	@discardableResult public func bind<C: Collection>(parameterValues values: C) throws -> Statement where C.Element: ParameterBindable {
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
	@discardableResult public func bind<C: Collection>(parameters: C) throws -> Statement where C.Element == (String, V: ParameterBindable) {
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
	@discardableResult public func bind(parameterValues values: [ParameterBindable?]) throws -> Statement {
		var index: Int32 = 1
		for value in values {
			if let value = value {
				try value.bind(to: stmt, parameter: index)
			}
			else {
				guard sqlite3_bind_null(stmt, index) == SQLITE_OK else {
					throw SQLiteError("Error binding null to parameter \(index)", takingDescriptionFromStatement: stmt)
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
	@discardableResult public func bind(parameters: [String: ParameterBindable?]) throws -> Statement {
		for (name, value) in parameters {
			let index = sqlite3_bind_parameter_index(stmt, name)
			guard index > 0 else {
				throw DatabaseError("Unknown parameter \"\(name)\"")
			}
			if let value = value {
				try value.bind(to: stmt, parameter: index)
			}
			else {
				guard sqlite3_bind_null(stmt, index) == SQLITE_OK else {
					throw SQLiteError("Error binding null to parameter \(index)", takingDescriptionFromStatement: stmt)
				}
			}
		}
		return self
	}
}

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
			if b.count > 0 {
				try b.withUnsafeBytes {
					guard sqlite3_bind_blob(stmt, idx, $0.baseAddress, Int32(b.count), SQLITE_TRANSIENT) == SQLITE_OK else {
						throw SQLiteError("Error binding Data to parameter \(idx)", takingDescriptionFromStatement: stmt)
					}
				}
			} else {
				guard sqlite3_bind_zeroblob(stmt, idx, 0) == SQLITE_OK else {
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

extension String: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_text(stmt, idx, self, -1, SQLITE_TRANSIENT) == SQLITE_OK else {
			throw SQLiteError("Error binding String \"\(self)\" to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Data: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		if count > 0 {
			try self.withUnsafeBytes {
				guard sqlite3_bind_blob64(stmt, idx, $0.baseAddress, UInt64(self.count), SQLITE_TRANSIENT) == SQLITE_OK else {
					throw SQLiteError("Error binding Data to parameter \(idx)", takingDescriptionFromStatement: stmt)
				}
			}
		} else {
			guard sqlite3_bind_zeroblob(stmt, idx, 0) == SQLITE_OK else {
				throw SQLiteError("Error binding Data to parameter \(idx)", takingDescriptionFromStatement: stmt)
			}
		}
	}
}

extension Int: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding Int \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UInt: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(Int(bitPattern: self))) == SQLITE_OK else {
			throw SQLiteError("Error binding UInt \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Int8: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding Int8 \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UInt8: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding UInt8 \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Int16: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding Int16 \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UInt16: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding UInt16 \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Int32: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding Int32 \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UInt32: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding UInt32 \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Int64: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, self) == SQLITE_OK else {
			throw SQLiteError("Error binding Int64 \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UInt64: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(bitPattern: self)) == SQLITE_OK else {
			throw SQLiteError("Error binding UInt64 \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Float: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_double(stmt, idx, Double(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding Float \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Double: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_double(stmt, idx, self) == SQLITE_OK else {
			throw SQLiteError("Error binding Double \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Bool: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, self ? 1 : 0) == SQLITE_OK else {
			throw SQLiteError("Error binding Bool \(self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UUID: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_text(stmt, idx, self.uuidString.lowercased(), -1, SQLITE_TRANSIENT) == SQLITE_OK else {
			throw SQLiteError("Error binding UUID \"\(self)\" to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension URL: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_text(stmt, idx, self.absoluteString, -1, SQLITE_TRANSIENT) == SQLITE_OK else {
			throw SQLiteError("Error binding URL \"\(self)\" to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Date: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_double(stmt, idx, timeIntervalSinceReferenceDate) == SQLITE_OK else {
			throw SQLiteError("Error binding Date \"\(self)\" to parameter \(idx)", takingDescriptionFromStatement: stmt)
		}
	}
}

extension ParameterBindable where Self: Encodable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		let data = try JSONEncoder().encode(self)
		try data.withUnsafeBytes {
			guard sqlite3_bind_blob(stmt, idx, $0.baseAddress, Int32(data.count), SQLITE_TRANSIENT) == SQLITE_OK else {
				throw SQLiteError("Error binding \(Self.self) to parameter \(idx)", takingDescriptionFromStatement: stmt)
			}
		}
	}
}
