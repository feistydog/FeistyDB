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
///             throw SQLiteError("Error binding Int64 to parameter \(idx)", takingDescriptionFromStatement: stmt)
///         }
///     }
/// }
/// ```
public protocol ParameterBindable: SendableMetatype {
	/// Binds the value of `self` to the SQL parameter at `idx` in `stmt`.
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index <= parameterCount`.
	///
	/// - Parameter stmt: An `sqlite3_stmt *` object.
	/// - Parameter idx: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `idx` is out of bounds or `self` could not be bound.
	func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws
}

// MARK: - Built-in bindings

extension String: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		// Pass an explicit length so embedded null characters are preserved
		guard sqlite3_bind_text64(stmt, idx, self, UInt64(self.utf8.count), SQLITE_TRANSIENT, UInt8(SQLITE_UTF8)) == SQLITE_OK else {
			throw SQLiteError("Error binding String to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Data: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		if count > 0 {
			try self.withUnsafeBytes {
				guard sqlite3_bind_blob64(stmt, idx, $0.baseAddress, UInt64(self.count), SQLITE_TRANSIENT) == SQLITE_OK else {
					throw SQLiteError("Error binding Data to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
				}
			}
		} else {
			guard sqlite3_bind_zeroblob(stmt, idx, 0) == SQLITE_OK else {
				throw SQLiteError("Error binding Data to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
			}
		}
	}
}

extension Int: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding Int to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UInt: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(Int(bitPattern: self))) == SQLITE_OK else {
			throw SQLiteError("Error binding UInt to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Int8: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding Int8 to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UInt8: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding UInt8 to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Int16: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding Int16 to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UInt16: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding UInt16 to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Int32: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding Int32 to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UInt32: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding UInt32 to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Int64: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, self) == SQLITE_OK else {
			throw SQLiteError("Error binding Int64 to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UInt64: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, Int64(bitPattern: self)) == SQLITE_OK else {
			throw SQLiteError("Error binding UInt64 to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Float: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_double(stmt, idx, Double(self)) == SQLITE_OK else {
			throw SQLiteError("Error binding Float to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Double: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_double(stmt, idx, self) == SQLITE_OK else {
			throw SQLiteError("Error binding Double to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Bool: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_int64(stmt, idx, self ? 1 : 0) == SQLITE_OK else {
			throw SQLiteError("Error binding Bool to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension UUID: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_text(stmt, idx, self.uuidString.lowercased(), -1, SQLITE_TRANSIENT) == SQLITE_OK else {
			throw SQLiteError("Error binding UUID to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension URL: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_text(stmt, idx, self.absoluteString, -1, SQLITE_TRANSIENT) == SQLITE_OK else {
			throw SQLiteError("Error binding URL to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension Date: ParameterBindable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		guard sqlite3_bind_double(stmt, idx, timeIntervalSinceReferenceDate) == SQLITE_OK else {
			throw SQLiteError("Error binding Date to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}
}

extension ParameterBindable where Self: Encodable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		let data = try JSONEncoder().encode(self)
		try data.withUnsafeBytes {
			guard sqlite3_bind_text64(stmt, idx, $0.baseAddress?.assumingMemoryBound(to: CChar.self), UInt64(data.count), SQLITE_TRANSIENT, UInt8(SQLITE_UTF8)) == SQLITE_OK else {
				throw SQLiteError("Error binding JSON text to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
			}
		}
	}
}
