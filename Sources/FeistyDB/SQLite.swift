//
// SPDX-FileCopyrightText: 2018 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// SQLite library information.
///
/// ``SQLite`` is a namespace and has no instances.
public enum SQLite {
	/// The version of SQLite in the format *X.Y.Z*, for example `3.25.3`.
	///
	/// - SeeAlso: [Run-Time Library Version Numbers](https://www.sqlite.org/c3ref/libversion.html).
	public static let version = String(cString: sqlite3_libversion())

	/// The version of SQLite in the format *(X\*1000000 + Y\*1000 + Z)*, such as `3025003`.
	///
	/// - SeeAlso: [Run-Time Library Version Numbers](https://www.sqlite.org/c3ref/libversion.html).
	public static let versionNumber = Int(sqlite3_libversion_number())

	/// The identifier of the SQLite source tree, for example `89e099fbe5e13c33e683bef07361231ca525b88f7907be7092058007b75036f2`.
	///
	/// - SeeAlso: [Run-Time Library Version Numbers](https://www.sqlite.org/c3ref/libversion.html).
	public static let sourceID = String(cString: sqlite3_sourceid())

	/// Initializes the SQLite library.
	///
	/// SQLite is initialized when a database is opened, so this function doesn't normally need
	/// to be called. Calling it explicitly reports an initialization error before a database
	/// is opened. Calling it again after SQLite is initialized does nothing.
	///
	/// - Throws: An error if SQLite initialization fails.
	public static func initialize() throws {
		let rc = sqlite3_initialize()
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error initializing sqlite3", code: rc)
		}
	}

	/// Deallocates any resources allocated by ``initialize()``.
	///
	/// All open database connections must be closed and all other SQLite resources must be deallocated prior to invoking this function.
	///
	/// Extensions registered by ``registerExtensions(_:)`` are unregistered, and must be registered
	/// again to be available to database connections opened afterwards.
	///
	/// - Note: This function is not normally called directly.
	///
	/// - Throws: An error if SQLite shutdown fails.
	public static func shutdown() throws {
		let rc = sqlite3_shutdown()
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error shutting down sqlite3", code: rc)
		}
	}

	/// The number of bytes of memory `malloc`ed but not yet `free`d by SQLite.
	public static var memoryUsed: Int64 {
		return sqlite3_memory_used()
	}

	/// Returns the maximum amount of memory used by SQLite since the memory highwater mark was last reset.
	///
	/// - Parameter reset: If `true` the memory highwater mark is reset to the value of `memoryUsed`.
	public static func memoryHighwater(reset: Bool = false) -> Int64 {
		return sqlite3_memory_highwater(reset ? 1 : 0)
	}

	/// The keywords understood by SQLite.
	///
	/// - Note: Keywords in SQLite are not case sensitive.
	///
	/// - SeeAlso: [SQL Keyword Checking](https://www.sqlite.org/c3ref/keyword_check.html).
	public static let keywords: Set<String> = {
		var keywords = Set<String>()
		for i in 0 ..< sqlite3_keyword_count() {
			var chars: UnsafePointer<CChar>?
			var count = Int32(0)
			guard sqlite3_keyword_name(i, &chars, &count) == SQLITE_OK, chars != nil else {
				continue
			}

			let mutableChars = UnsafeMutablePointer(mutating: chars!)
			let data = Data(bytesNoCopy: mutableChars, count: Int(count), deallocator: .none)
			if let keyword = String(data: data, encoding: .utf8) {
				keywords.insert(keyword)
			}
		}
		return keywords
	}()

	/// Tests whether `identifier` is an SQLite keyword.
	///
	/// - Parameter identifier: The string to check.
	///
	/// - Returns: `True` if `identifier` is an SQLite keyword, `False` otherwise.
	///
	/// - SeeAlso: [SQL Keyword Checking](https://www.sqlite.org/c3ref/keyword_check.html).
	public static func isKeyword(_ identifier: String) -> Bool {
		return identifier.withCString {
			return sqlite3_keyword_check($0, Int32(strlen($0)))
		} != 0
	}

	/// Returns `count` bytes from SQLite's pseudo-random number generator.
	///
	/// - Parameter count: The number of random bytes to return.
	///
	/// - Throws: An error if SQLite could not be initialized.
	///
	/// - Returns: A `Data` object containing `count` random bytes, or an empty `Data` object if `count` is not positive.
	///
	/// - SeeAlso: [Pseudo-Random Number Generator](https://www.sqlite.org/c3ref/randomness.html).
	public static func randomBytes(count: Int) throws -> Data {
		guard count > 0 else {
			return Data()
		}
		// The random number generator requires SQLite to be initialized, which may not have
		// happened if no database has been opened
		try initialize()
		var data = Data(count: count)
		data.withUnsafeMutableBytes { buf in
			// sqlite3_randomness() takes an Int32 byte count, so fill larger buffers in chunks
			var offset = 0
			while offset < buf.count {
				let chunk = min(buf.count - offset, Int(Int32.max))
				sqlite3_randomness(Int32(chunk), buf.baseAddress.unsafelyUnwrapped + offset)
				offset += chunk
			}
		}
		return data
	}

	/// The options defined at compile time.
	///
	/// - SeeAlso: [Run-Time Library Compilation Options Diagnostics](https://sqlite.org/c3ref/compileoption_get.html).
	public static let compileOptions: Set<String> = {
		var options = Set<String>()
		var i: Int32 = 0
		while let option = sqlite3_compileoption_get(i) {
			options.insert(String(cString: option))
			i += 1
		}
		return options
	}()

	/// Tests whether `option` was defined at compile time.
	///
	/// - Parameter option: The option to check.
	///
	/// - Returns: `true` if `option` was defined at compile time, `false` otherwise.
	///
	/// - SeeAlso: [Run-Time Library Compilation Options Diagnostics](https://sqlite.org/c3ref/compileoption_get.html).
	public static func isCompileOptionUsed(_ option: String) -> Bool {
		return sqlite3_compileoption_used(option) != 0
	}
}

extension SQLite {
	/// SQLite extensions included with FeistyDB.
	///
	/// Extensions can be registered for all future database connections using ``SQLite/registerExtensions(_:)``
	/// or added to a single database connection using ``Database/addExtensions(_:)``.
	///
	/// - SeeAlso: [Run-Time Loadable Extensions](https://sqlite.org/loadext.html).
	public struct Extensions: OptionSet, Sendable {
		public let rawValue: Int

		public init(rawValue: Int) {
			self.rawValue = rawValue
		}

		/// Arbitrary-precision decimal arithmetic using functions such as `decimal()`,
		/// `decimal_add()`, and `decimal_sum()`.
		///
		/// - SeeAlso: [Floating Point Numbers](https://sqlite.org/floatingpoint.html).
		public static let decimal = Extensions(rawValue: 1 << 0)

		/// Conversion between floating-point values and their IEEE 754 representation using
		/// functions such as `ieee754()`.
		///
		/// - SeeAlso: [Floating Point Numbers](https://sqlite.org/floatingpoint.html).
		public static let ieee754 = Extensions(rawValue: 1 << 1)

		/// The `generate_series()` table-valued function.
		///
		/// - SeeAlso: [The generate_series Table-Valued Function](https://sqlite.org/series.html).
		public static let series = Extensions(rawValue: 1 << 2)

		/// SHA-3 hashes using the `sha3()` and `sha3_query()` functions.
		public static let sha3 = Extensions(rawValue: 1 << 3)

		/// UUIDs using the `uuid()`, `uuid_str()`, and `uuid_blob()` functions.
		public static let uuid = Extensions(rawValue: 1 << 4)

		/// All extensions.
		public static let all: Extensions = [.decimal, .ieee754, .series, .sha3, .uuid]

		/// Each extension with the functions registering and unregistering it for all database
		/// connections, and adding it to a single database connection.
		static var registrations: [(option: Extensions, name: String, register: () -> Int32, unregister: () -> Int32, add: (SQLiteDatabaseConnection?) -> Int32)] {
			[
				(.decimal, "decimal", csqlite_sqlite3_auto_extension_decimal, csqlite_sqlite3_cancel_auto_extension_decimal, csqlite_sqlite3_extension_decimal_init),
				(.ieee754, "ieee754", csqlite_sqlite3_auto_extension_ieee754, csqlite_sqlite3_cancel_auto_extension_ieee754, csqlite_sqlite3_extension_ieee754_init),
				(.series, "series", csqlite_sqlite3_auto_extension_series, csqlite_sqlite3_cancel_auto_extension_series, csqlite_sqlite3_extension_series_init),
				(.sha3, "sha3", csqlite_sqlite3_auto_extension_sha3, csqlite_sqlite3_cancel_auto_extension_sha3, csqlite_sqlite3_extension_sha3_init),
				(.uuid, "uuid", csqlite_sqlite3_auto_extension_uuid, csqlite_sqlite3_cancel_auto_extension_uuid, csqlite_sqlite3_extension_uuid_init),
			]
		}
	}

	/// Registers extensions for all database connections opened afterwards.
	///
	/// Registration applies to every database connection subsequently opened by the process.
	/// It doesn't affect database connections that are already open, and is cleared by ``shutdown()``.
	/// Registering an extension that is already registered does nothing.
	///
	/// ```swift
	/// try SQLite.registerExtensions([.uuid, .sha3])
	/// let db = try Database()
	/// let uuid: String = try db.prepare(sql: "SELECT uuid();").scalar()
	/// ```
	///
	/// - Parameter extensions: The extensions to register.
	///
	/// - Throws: An error if SQLite could not be initialized or an extension could not be registered.
	///
	/// - SeeAlso: [Automatically Load Statically Linked Extensions](https://sqlite.org/c3ref/auto_extension.html).
	public static func registerExtensions(_ extensions: Extensions) throws {
		// sqlite3_auto_extension() requires SQLite to be initialized
		try initialize()
		for registration in Extensions.registrations where extensions.contains(registration.option) {
			let rc = registration.register()
			guard rc == SQLITE_OK else {
				throw SQLiteError("Error registering \(registration.name) extension", code: rc)
			}
		}
	}

	/// Unregisters extensions registered by ``registerExtensions(_:)``.
	///
	/// Extensions remain available to database connections that are already open.
	/// Unregistering an extension that isn't registered does nothing.
	///
	/// - Parameter extensions: The extensions to unregister.
	///
	/// - Throws: An error if SQLite could not be initialized.
	public static func unregisterExtensions(_ extensions: Extensions) throws {
		// sqlite3_cancel_auto_extension() requires SQLite to be initialized
		try initialize()
		for registration in Extensions.registrations where extensions.contains(registration.option) {
			_ = registration.unregister()
		}
	}
}
