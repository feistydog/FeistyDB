//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// A type that can be initialized directly from a column in an SQLite result row.
///
/// The implementation should use one of the `sqlite_column_X()` functions documented at [Result Values From A Query](https://sqlite.org/c3ref/column_blob.html).
///
/// For example, the implementation for `Int64` is:
///
/// ```swift
/// extension Int64: ColumnConvertible {
///     public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
///        self = sqlite3_column_int64(stmt, idx)
///     }
/// }
///  ```
public protocol ColumnConvertible: SendableMetatype {
	/// Creates an instance containing the value of column `idx` in `stmt`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Precondition: `sqlite3_column_type(stmt, idx) != SQLITE_NULL`.
	///
	/// - Parameter stmt: An `sqlite3_stmt *` object.
	/// - Parameter idx: The index of the desired column.
	///
	/// - Throws: An error if initialization fails.
	init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws
}

// MARK: - Built-in conversions

extension String: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		// sqlite3_column_text() must be called before sqlite3_column_bytes()
		let text = sqlite3_column_text(stmt, idx)
		let byteCount = sqlite3_column_bytes(stmt, idx)
		self.init(sqliteText: text, count: byteCount)
	}
}

extension Data: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		let byteCount = Int(sqlite3_column_bytes(stmt, idx))
		if byteCount > 0 {
			self.init(bytes: sqlite3_column_blob(stmt, idx).assumingMemoryBound(to: UInt8.self), count: byteCount)
		} else {
			self.init()
		}
	}
}

extension Int: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = Int(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for Int")
		}
		self = v
	}
}

extension UInt: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		// The value is interpreted as a bit pattern, matching how `UInt` is bound
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = Int(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for UInt")
		}
		self.init(bitPattern: v)
	}
}

extension Int8: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = Int8(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for Int8")
		}
		self = v
	}
}

extension UInt8: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = UInt8(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for UInt8")
		}
		self = v
	}
}

extension Int16: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = Int16(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for Int16")
		}
		self = v
	}
}

extension UInt16: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = UInt16(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for UInt16")
		}
		self = v
	}
}

extension Int32: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = Int32(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for Int32")
		}
		self = v
	}
}

extension UInt32: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let value = sqlite3_column_int64(stmt, idx)
		guard let v = UInt32(exactly: value) else {
			throw DatabaseError("Integer \(value) out of range for UInt32")
		}
		self = v
	}
}

extension Int64: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		self = sqlite3_column_int64(stmt, idx)
	}
}

extension UInt64: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		self.init(bitPattern: sqlite3_column_int64(stmt, idx))
	}
}

extension Float: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		self.init(sqlite3_column_double(stmt, idx))
	}
}

extension Double: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		self = sqlite3_column_double(stmt, idx)
	}
}

extension Bool: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) {
		self.init(sqlite3_column_int64(stmt, idx) != 0)
	}
}

extension UUID: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let s = String(cString: sqlite3_column_text(stmt, idx))
		guard let u = UUID(uuidString: s) else {
			throw DatabaseError("String \"\(s)\" is not a valid UUID")
		}
		self = u
	}
}

extension URL: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let s = String(cString: sqlite3_column_text(stmt, idx))
		guard let u = URL(string: s) else {
			throw DatabaseError("String \"\(s)\" is not a valid URL")
		}

		self = u
	}
}

extension Date: ColumnConvertible {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		self.init(timeIntervalSinceReferenceDate: sqlite3_column_double(stmt, idx))
	}
}

extension ColumnConvertible where Self: Decodable {
	public init(_ stmt: SQLitePreparedStatement, column idx: Int32) throws {
		let byteCount = Int(sqlite3_column_bytes(stmt, idx))
		guard byteCount > 0 else {
			throw DatabaseError("Empty value cannot be decoded as \(Self.self)")
		}
		let data = Data(bytes: sqlite3_column_blob(stmt, idx).assumingMemoryBound(to: UInt8.self), count: byteCount)
		self = try JSONDecoder().decode(Self.self, from: data)
	}
}
