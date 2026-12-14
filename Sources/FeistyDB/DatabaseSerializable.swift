//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// A type that may be serialized to and deserialized from a database.
///
/// This is a more general method for database storage than ``ParameterBindable`` and ``ColumnConvertible``
/// because it allows types to customize their behavior based on the database value's data type.
/// A database value's data type is the value returned by the `sqlite3_column_type()` before any
/// type conversions have taken place.
///
/// - Note: Columns in SQLite have a type affinity (declared type) while stored values have an
/// individual storage class/data type. There are rules for conversion which are documented
/// at [Datatypes In SQLite Version 3](https://sqlite.org/datatype3.html).
///
/// For example, `NSNumber` can choose what to store in the database based on the boxed value:
///
/// ```swift
/// extension NSNumber: DatabaseSerializable {
///     public func serialized() -> DatabaseValue {
///         switch CFNumberGetType(self as CFNumber) {
///         case .sInt8Type, .sInt16Type, .sInt32Type, .charType, .shortType, .intType,
///              .sInt64Type, .longType, .longLongType, .cfIndexType, .nsIntegerType:
///             return DatabaseValue.integer(self.int64Value)
///
///         case .float32Type, .float64Type, .floatType, .doubleType, .cgFloatType:
///             return DatabaseValue.float(self.doubleValue)
///         }
///     }
///
///     public static func deserialize(from value: DatabaseValue) throws -> Self {
///         switch value {
///         case .integer(let i):
///             return self.init(value: i)
///         case .float(let f):
///             return self.init(value: f)
///         default:
///             throw DatabaseError("Value is not a number")
///         }
///     }
/// }
/// ```
public protocol DatabaseSerializable: ParameterBindable {
	/// Returns a serialized value of `self`.
	///
	/// - Returns: A serialized value representing `self`.
	func serialized() -> DatabaseValue

	/// Deserializes and returns `value` as `Self`.
	///
	/// - Parameter value: A serialized value of `Self`.
	///
	/// - Throws: An error if `value` contains an illegal value for `Self`.
	///
	/// - Returns: An instance of `Self`.
	static func deserialize(from value: DatabaseValue) throws -> Self
}

extension DatabaseSerializable {
	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		try serialized().bind(to: stmt, parameter: idx)
	}
}

#if canImport(ObjectiveC)
// These conformances exist for Objective-C interoperability.
// They rely on initializers that are unavailable with swift-corelibs-foundation,
// and keyed archiving of Swift classes is unreliable there.

/// Default serialization for classes adopting `NSSecureCoding`, stored as a keyed archive BLOB.
///
/// Decoding only accepts archives whose root object is `Self`. Objects of other classes nested within
/// the archive are permitted when `init(coder:)` decodes them using class-restricted methods such as
/// `decodeObject(of:forKey:)`, so no additional configuration is required for them.
///
/// Implement ``DatabaseSerializable/deserialize(from:)`` only if the archive's root object may be of a different class,
/// for example a collection, and use `NSKeyedUnarchiver.unarchivedObject(ofClasses:from:)`
/// with the allowed classes.
extension DatabaseSerializable where Self: NSObject & NSSecureCoding {
	public func serialized() -> DatabaseValue {
		let archiver = NSKeyedArchiver(requiringSecureCoding: true)
		archiver.encode(self, forKey: NSKeyedArchiveRootObjectKey)
		return .blob(archiver.encodedData)
	}

	public static func deserialize(from value: DatabaseValue) throws -> Self {
		switch value {
		case .blob(let b):
			guard let result = try NSKeyedUnarchiver.unarchivedObject(ofClass: Self.self, from: b) else {
				throw DatabaseError("BLOB is not a valid instance of \(Self.self)")
			}
			return result
		default:
			throw DatabaseError("Value is not a BLOB")
		}
	}
}

extension NSNumber: DatabaseSerializable {
	public func serialized() -> DatabaseValue {
		switch CFNumberGetType(self as CFNumber) {
		case .sInt8Type, .sInt16Type, .sInt32Type, .sInt64Type,
		     .charType, .shortType, .intType, .longType, .longLongType,
		     .cfIndexType, .nsIntegerType:
			guard let i = Int64(exactly: self) else {
				return .float(self.doubleValue)
			}
			return .integer(i)
		case .float32Type, .float64Type, .floatType, .doubleType, .cgFloatType:
			return .float(self.doubleValue)
		@unknown default:
			return .null
		}
	}

	public static func deserialize(from value: DatabaseValue) throws -> Self {
		switch value {
		case .integer(let i):
			return self.init(value: i)
		case .float(let f):
			return self.init(value: f)
		default:
			throw DatabaseError("Value is not a number")
		}
	}
}

extension NSNull: DatabaseSerializable {
	public func serialized() -> DatabaseValue {
		return .null
	}

	public static func deserialize(from value: DatabaseValue) throws -> Self {
		switch value {
		case .null:
			return self.init()
		default:
			throw DatabaseError("Value is not null")
		}
	}
}
#endif
