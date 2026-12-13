//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// A native data type that may be stored in an SQLite database.
///
/// - SeeAlso: [Datatypes In SQLite Version 3](https://sqlite.org/datatype3.html).
public enum DatabaseValue: Hashable, Sendable {
	/// An integer value.
	case integer(Int64)
	/// A floating-point value.
	case float(Double)
	/// A text value.
	case text(String)
	/// A BLOB (untyped bytes) value.
	case blob(Data)
	/// A null value.
	case null
}

extension DatabaseValue: ExpressibleByNilLiteral {
	public init(nilLiteral: ()) {
		self = .null
	}
}

extension DatabaseValue: ExpressibleByIntegerLiteral {
	public init(integerLiteral value: IntegerLiteralType) {
		self = .integer(Int64(value))
	}
}

extension DatabaseValue: ExpressibleByFloatLiteral {
	public init(floatLiteral value: FloatLiteralType) {
		self = .float(value)
	}
}

extension DatabaseValue: ExpressibleByStringLiteral {
	public init(stringLiteral value: StringLiteralType) {
		self = .text(value)
	}
}

extension DatabaseValue: ExpressibleByBooleanLiteral {
	public init(booleanLiteral value: BooleanLiteralType) {
		self = .integer(value ? 1 : 0)
	}
}

extension DatabaseValue {
	/// Creates an instance containing the value of column `idx` in `stmt`.
	///
	/// - Note: No bounds checking is performed on `idx`.
	///
	/// - Parameter stmt: An `sqlite3_stmt *` object.
	/// - Parameter idx: The index of the desired column.
	init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		let type = sqlite3_column_type(stmt, idx)
		switch type {
		case SQLITE_INTEGER:
			self = .integer(sqlite3_column_int64(stmt, idx))

		case SQLITE_FLOAT:
			self = .float(sqlite3_column_double(stmt, idx))

		case SQLITE_TEXT:
			// sqlite3_column_text() must be called before sqlite3_column_bytes()
			let text = sqlite3_column_text(stmt, idx)
			let byteCount = sqlite3_column_bytes(stmt, idx)
			self = .text(String(sqliteText: text, count: byteCount))

		case SQLITE_BLOB:
			let byteCount = Int(sqlite3_column_bytes(stmt, idx))
			if byteCount > 0 {
				self = .blob(Data(bytes: sqlite3_column_blob(stmt, idx).assumingMemoryBound(to: UInt8.self), count: byteCount))
			} else {
				self = .blob(Data())
			}

		case SQLITE_NULL:
			self = .null

		default:
			preconditionFailure("Unknown SQLite column type \(type)")
		}
	}
}

/// An `sqlite3_value *` object.
///
/// - SeeAlso: [Obtaining SQL Values](https://sqlite.org/c3ref/value_blob.html).
typealias SQLiteValue = OpaquePointer

extension DatabaseValue {
	/// Creates an instance containing `value`.
	///
	/// - Parameter value: An `sqlite3_value *` object.
	init(_ value: SQLiteValue) {
		let type = sqlite3_value_type(value)
		switch type {
		case SQLITE_INTEGER:
			self = .integer(sqlite3_value_int64(value))
		case SQLITE_FLOAT:
			self = .float(sqlite3_value_double(value))
		case SQLITE_TEXT:
			// sqlite3_value_text() must be called before sqlite3_value_bytes()
			let text = sqlite3_value_text(value)
			let byteCount = sqlite3_value_bytes(value)
			self = .text(String(sqliteText: text, count: byteCount))
		case SQLITE_BLOB:
			let byteCount = Int(sqlite3_value_bytes(value))
			if byteCount > 0 {
				self = .blob(Data(bytes: sqlite3_value_blob(value).assumingMemoryBound(to: UInt8.self), count: byteCount))
			} else {
				self = .blob(Data())
			}
		case SQLITE_NULL:
			self = .null
		default:
			preconditionFailure("Unknown SQLite value type \(type)")
		}
	}
}

extension DatabaseValue: CustomStringConvertible {
	/// A description of the type and value of `self`.
	public var description: String {
		switch self {
		case .integer(let i):
			return ".integer(\(i))"
		case .float(let f):
			return ".float(\(f))"
		case .text(let t):
			return ".text(\"\(t)\")"
		case .blob(let b):
			return ".blob(\(b))"
		case .null:
			return ".null"
		}
	}
}
