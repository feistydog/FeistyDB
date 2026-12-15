//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// A custom SQL function.
	///
	/// - Parameter values: The SQL function parameters.
	///
	/// - Throws: `Error`.
	///
	/// - Returns: The result of applying the function to `values`.
	public typealias SQLFunction = (_ values: [DatabaseValue]) throws -> DatabaseValue

	/// Custom SQL function flags.
	///
	/// - SeeAlso: [Function Flags](https://www.sqlite.org/c3ref/c_deterministic.html).
	public struct SQLFunctionFlags: OptionSet, Sendable {
		public let rawValue: Int

		public init(rawValue: Int) {
			self.rawValue = rawValue
		}

		/// The function gives the same output when the input parameters are the same.
		public static let deterministic = SQLFunctionFlags(rawValue: 1 << 0)
		/// The function may only be invoked from top-level SQL, and cannot be used in views or triggers
		/// nor in schema structures such as `CHECK` constraints, `DEFAULT` clauses, expression indexes, partial indexes, or generated columns.
		public static let directOnly = SQLFunctionFlags(rawValue: 1 << 1)
		/// Indicates to SQLite that a function may call `sqlite3_value_subtype()` to inspect the sub-types of its arguments.
		public static let subtype = SQLFunctionFlags(rawValue: 1 << 2)
		/// The function is unlikely to cause problems even if misused.
		/// An innocuous function should have no side effects and should not depend on any values other than its input parameters.
		public static let innocuous = SQLFunctionFlags(rawValue: 1 << 3)
		/// Indicates to SQLite that a function may call `sqlite3_result_subtype()` to to cause a sub-type to be associated with its result.
		public static let resultSubtype = SQLFunctionFlags(rawValue: 1 << 4)
	}
}

extension Database.SQLFunctionFlags {
	/// Returns the value of `self` using SQLite's flag values.
	func asSQLiteFlags() -> Int32 {
		var flags: Int32 = 0

		if contains(.deterministic) {
			flags |= SQLITE_DETERMINISTIC
		}
		if contains(.directOnly) {
			flags |= SQLITE_DIRECTONLY
		}
		if contains(.subtype) {
			flags |= SQLITE_SUBTYPE
		}
		if contains(.innocuous) {
			flags |= SQLITE_INNOCUOUS
		}
		if contains(.resultSubtype) {
			flags |= SQLITE_RESULT_SUBTYPE
		}

		return flags
	}
}

/// A custom SQL aggregate function.
///
/// SQLite creates a new instance using ``init()`` for each use of the function in a query, such as
/// each group of a `GROUP BY` or each occurrence of the function in the result columns, and
/// discards it after calling ``final()``. An instance therefore only needs to hold the state of
/// a single aggregate.
public protocol SQLAggregateFunction {
	/// Creates an aggregate function with its initial state.
	init()

	/// Invokes the aggregate function for one or more values in a row.
	///
	/// - Parameter values: The SQL function parameters.
	///
	/// - Throws: `Error`.
	mutating func step(_ values: [DatabaseValue]) throws

	/// Returns the final value of the aggregate function.
	///
	/// This is called once, after which the instance is discarded. If no rows were aggregated,
	/// it is called on a newly created instance.
	///
	/// - Throws: `Error`.
	///
	/// - Returns: The final value of the aggregate function.
	func final() throws -> DatabaseValue
}

/// A custom SQL aggregate window function.
///
/// SQLite creates a new instance using ``SQLAggregateFunction/init()`` for each window function evaluation, such as
/// each partition, and discards it after calling ``SQLAggregateFunction/final()``. The same instance receives every
/// ``SQLAggregateFunction/step(_:)``, ``inverse(_:)``, and ``value()`` call for that evaluation, including ``value()`` calls
/// for frames that contain no rows.
public protocol SQLAggregateWindowFunction: SQLAggregateFunction {
	/// Invokes the inverse aggregate function for one or more values in a row.
	///
	/// - Parameter values: The SQL function parameters.
	///
	/// - Throws: `Error`.
	mutating func inverse(_ values: [DatabaseValue]) throws

	/// Returns the current value of the aggregate window function.
	///
	/// - Throws: `Error`.
	///
	/// - Returns: The current value of the aggregate window function.
	func value() throws -> DatabaseValue
}

extension Database {
	/// Adds a custom SQL scalar function.
	///
	/// For example, a localized uppercase scalar function could be implemented as:
	/// ```swift
	/// try db.addFunction("localizedUppercase", arity: 1) { values in
	///     let value = values.first.unsafelyUnwrapped
	///     switch value {
	///     case .text(let s):
	///         return .text(s.localizedUppercase())
	///     default:
	///         return value
	///     }
	/// }
	/// ```
	///
	/// - Parameter name: The name of the function.
	/// - Parameter arity: The number of arguments the function accepts.
	/// - Parameter flags: Flags affecting the function's use by SQLite.
	/// - Parameter block: A closure that returns the result of applying the function to the supplied arguments.
	///
	/// - Important: SQLite keeps the function until it is removed or the database connection is closed,
	///   so capturing the database strongly creates a reference cycle.
	///
	/// - Throws: An error if the SQL scalar function could not be added.
	///
	/// - SeeAlso: [Create Or Redefine SQL Functions](https://sqlite.org/c3ref/create_function.html).
	public func addFunction(_ name: String, arity: Int = -1, flags: SQLFunctionFlags = [.deterministic, .directOnly], _ block: @escaping SQLFunction) throws {
		guard let nArg = Int32(exactly: arity) else {
			throw DatabaseError("Function arity \(arity) out of range")
		}
		let function_ptr = UnsafeMutablePointer<SQLFunction>.allocate(capacity: 1)
		function_ptr.initialize(to: block)

		let function_flags = SQLITE_UTF8 | flags.asSQLiteFlags()
		guard sqlite3_create_function_v2(db, name, nArg, function_flags, function_ptr, { sqlite_context, argc, argv in
			let context = sqlite3_user_data(sqlite_context)
			let function_ptr = context.unsafelyUnwrapped.assumingMemoryBound(to: SQLFunction.self)

			let args = UnsafeBufferPointer(start: argv, count: Int(argc))
			let arguments = args.map { DatabaseValue($0.unsafelyUnwrapped) }

			do {
				set_sqlite3_result(sqlite_context, value: try function_ptr.pointee(arguments))
			} catch {
				sqlite3_result_error(sqlite_context, "\(error)", -1)
			}
		}, nil, nil, { context in
			let function_ptr = context.unsafelyUnwrapped.assumingMemoryBound(to: SQLFunction.self)
			function_ptr.deinitialize(count: 1)
			function_ptr.deallocate()
		}) == SQLITE_OK else {
			throw SQLiteError("Error adding SQL scalar function \"\(name)\"", takingDescriptionFromDatabase: db)
		}
	}

	/// Adds a custom SQL aggregate function.
	///
	/// For example, an integer sum aggregate function could be implemented as:
	/// ```swift
	/// struct IntegerSum: SQLAggregateFunction {
	///     var sum: Int64 = 0
	///
	///     mutating func step(_ values: [DatabaseValue]) throws {
	///         guard case .integer(let i) = values.first.unsafelyUnwrapped else {
	///             throw DatabaseError("Only integer values supported")
	///         }
	///         sum += i
	///     }
	///
	///     func final() throws -> DatabaseValue {
	///         .integer(sum)
	///     }
	/// }
	///
	/// try db.addAggregateFunction("integer_sum", arity: 1, type: IntegerSum.self)
	/// ```
	///
	/// A new instance of `type` is created for each aggregate, so the function may be used more than
	/// once in a query.
	///
	/// - Parameter name: The name of the aggregate function.
	/// - Parameter arity: The number of arguments the function accepts.
	/// - Parameter flags: Flags affecting the function's use by SQLite.
	/// - Parameter type: The type implementing the aggregate function.
	///
	/// - Throws: An error if the SQL aggregate function cannot be added.
	///
	/// - SeeAlso: [Create Or Redefine SQL Functions](https://sqlite.org/c3ref/create_function.html).
	public func addAggregateFunction<T: SQLAggregateFunction>(_ name: String, arity: Int = -1, flags: SQLFunctionFlags = [.deterministic, .directOnly], type: T.Type) throws {
		guard let nArg = Int32(exactly: arity) else {
			throw DatabaseError("Function arity \(arity) out of range")
		}
		// The type must live until the xDestroy function is invoked
		let type_ptr = UnsafeMutablePointer<any SQLAggregateFunction.Type>.allocate(capacity: 1)
		type_ptr.initialize(to: type)

		let function_flags = SQLITE_UTF8 | flags.asSQLiteFlags()
		guard sqlite3_create_function_v2(db, name, nArg, function_flags, type_ptr, nil, { sqlite_context, argc, argv in
			let type = sqlite3_user_data(sqlite_context).unsafelyUnwrapped.assumingMemoryBound(to: (any SQLAggregateFunction.Type).self).pointee
			guard let function = aggregateFunction(sqlite_context, create: true, { type.init() }) else {
				sqlite3_result_error_nomem(sqlite_context)
				return
			}

			let args = UnsafeBufferPointer(start: argv, count: Int(argc))
			let arguments = args.map { DatabaseValue($0.unsafelyUnwrapped) }

			do {
				try function.pointee.step(arguments)
			} catch {
				sqlite3_result_error(sqlite_context, "\(error)", -1)
			}
		}, { sqlite_context in
			let type = sqlite3_user_data(sqlite_context).unsafelyUnwrapped.assumingMemoryBound(to: (any SQLAggregateFunction.Type).self).pointee
			defer {
				releaseAggregateFunction(sqlite_context, (any SQLAggregateFunction).self)
			}

			do {
				// The function has no instance if no rows were aggregated
				let function = aggregateFunction(sqlite_context, create: false, { type.init() })?.pointee ?? type.init()
				set_sqlite3_result(sqlite_context, value: try function.final())
			} catch {
				sqlite3_result_error(sqlite_context, "\(error)", -1)
			}
		}, { context in
			let type_ptr = context.unsafelyUnwrapped.assumingMemoryBound(to: (any SQLAggregateFunction.Type).self)
			type_ptr.deinitialize(count: 1)
			type_ptr.deallocate()
		}) == SQLITE_OK else {
			throw SQLiteError("Error adding SQL aggregate function \"\(name)\"", takingDescriptionFromDatabase: db)
		}
	}

	/// Adds a custom SQL aggregate window function.
	///
	/// For example, an integer sum aggregate window function could be implemented as:
	/// ```swift
	/// struct IntegerSum: SQLAggregateWindowFunction {
	///     var sum: Int64 = 0
	///
	///     mutating func step(_ values: [DatabaseValue]) throws {
	///         guard case .integer(let i) = values.first.unsafelyUnwrapped else {
	///             throw DatabaseError("Only integer values supported")
	///         }
	///         sum += i
	///     }
	///
	///     mutating func inverse(_ values: [DatabaseValue]) throws {
	///         guard case .integer(let i) = values.first.unsafelyUnwrapped else {
	///             throw DatabaseError("Only integer values supported")
	///         }
	///         sum -= i
	///     }
	///
	///     func value() throws -> DatabaseValue {
	///         .integer(sum)
	///     }
	///
	///     func final() throws -> DatabaseValue {
	///         .integer(sum)
	///     }
	/// }
	///
	/// try db.addAggregateWindowFunction("integer_sum", arity: 1, type: IntegerSum.self)
	/// ```
	///
	/// A new instance of `type` is created for each window function evaluation, so the function
	/// may be used more than once in a query.
	///
	/// - Parameter name: The name of the aggregate window function.
	/// - Parameter arity: The number of arguments the function accepts.
	/// - Parameter flags: Flags affecting the function's use by SQLite.
	/// - Parameter type: The type implementing the aggregate window function.
	///
	/// - Throws: An error if the SQL aggregate window function cannot be added.
	///
	/// - SeeAlso: [User-Defined Aggregate Window Functions](https://sqlite.org/windowfunctions.html#udfwinfunc).
	public func addAggregateWindowFunction<T: SQLAggregateWindowFunction>(_ name: String, arity: Int = -1, flags: SQLFunctionFlags = [.deterministic, .directOnly], type: T.Type) throws {
		guard let nArg = Int32(exactly: arity) else {
			throw DatabaseError("Function arity \(arity) out of range")
		}
		// The type must live until the xDestroy function is invoked
		let type_ptr = UnsafeMutablePointer<any SQLAggregateWindowFunction.Type>.allocate(capacity: 1)
		type_ptr.initialize(to: type)

		let function_flags = SQLITE_UTF8 | flags.asSQLiteFlags()
		guard sqlite3_create_window_function(db, name, nArg, function_flags, type_ptr, { sqlite_context, argc, argv in
			let type = sqlite3_user_data(sqlite_context).unsafelyUnwrapped.assumingMemoryBound(to: (any SQLAggregateWindowFunction.Type).self).pointee
			guard let function = aggregateFunction(sqlite_context, create: true, { type.init() }) else {
				sqlite3_result_error_nomem(sqlite_context)
				return
			}

			let args = UnsafeBufferPointer(start: argv, count: Int(argc))
			let arguments = args.map { DatabaseValue($0.unsafelyUnwrapped) }

			do {
				try function.pointee.step(arguments)
			} catch {
				sqlite3_result_error(sqlite_context, "\(error)", -1)
			}
		}, { sqlite_context in
			let type = sqlite3_user_data(sqlite_context).unsafelyUnwrapped.assumingMemoryBound(to: (any SQLAggregateWindowFunction.Type).self).pointee
			defer {
				releaseAggregateFunction(sqlite_context, (any SQLAggregateWindowFunction).self)
			}

			do {
				// The function has no instance if no rows were aggregated
				let function = aggregateFunction(sqlite_context, create: false, { type.init() })?.pointee ?? type.init()
				set_sqlite3_result(sqlite_context, value: try function.final())
			} catch {
				sqlite3_result_error(sqlite_context, "\(error)", -1)
			}
		}, { sqlite_context in
			let type = sqlite3_user_data(sqlite_context).unsafelyUnwrapped.assumingMemoryBound(to: (any SQLAggregateWindowFunction.Type).self).pointee

			// The window may not have included any rows yet; the instance created then is used for later callbacks
			guard let function = aggregateFunction(sqlite_context, create: true, { type.init() }) else {
				sqlite3_result_error_nomem(sqlite_context)
				return
			}

			do {
				set_sqlite3_result(sqlite_context, value: try function.pointee.value())
			} catch {
				sqlite3_result_error(sqlite_context, "\(error)", -1)
			}
		}, { sqlite_context, argc, argv in
			let type = sqlite3_user_data(sqlite_context).unsafelyUnwrapped.assumingMemoryBound(to: (any SQLAggregateWindowFunction.Type).self).pointee
			guard let function = aggregateFunction(sqlite_context, create: true, { type.init() }) else {
				sqlite3_result_error_nomem(sqlite_context)
				return
			}

			let args = UnsafeBufferPointer(start: argv, count: Int(argc))
			let arguments = args.map { DatabaseValue($0.unsafelyUnwrapped) }

			do {
				try function.pointee.inverse(arguments)
			} catch {
				sqlite3_result_error(sqlite_context, "\(error)", -1)
			}
		}, { context in
			let type_ptr = context.unsafelyUnwrapped.assumingMemoryBound(to: (any SQLAggregateWindowFunction.Type).self)
			type_ptr.deinitialize(count: 1)
			type_ptr.deallocate()
		}) == SQLITE_OK else {
			throw SQLiteError("Error adding SQL aggregate window function \"\(name)\"", takingDescriptionFromDatabase: db)
		}
	}

	/// Removes a custom SQL scalar, aggregate, or window function.
	///
	/// - Parameter name: The name of the custom SQL function.
	/// - Parameter arity: The number of arguments the custom SQL function accepts.
	///
	/// - Throws: An error if the SQL function could not be removed.
	public func removeFunction(_ name: String, arity: Int = -1) throws {
		guard let nArg = Int32(exactly: arity) else {
			throw DatabaseError("Function arity \(arity) out of range")
		}
		guard sqlite3_create_function_v2(db, name, nArg, SQLITE_UTF8, nil, nil, nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error removing SQL function \"\(name)\"", takingDescriptionFromDatabase: db)
		}
	}
}

/// Passes `value` to the appropriate `sqlite3_result` function.
///
/// - Parameter sqlite_context: An `sqlite3_context *` object.
/// - Parameter value: The value to pass.
func set_sqlite3_result(_ sqlite_context: OpaquePointer!, value: DatabaseValue) {
	switch value {
	case .integer(let i):
		sqlite3_result_int64(sqlite_context, i)
	case .float(let f):
		sqlite3_result_double(sqlite_context, f)
	case .text(let t):
		// Pass an explicit length so embedded null characters are preserved
		sqlite3_result_text64(sqlite_context, t, UInt64(t.utf8.count), SQLITE_TRANSIENT, UInt8(SQLITE_UTF8))
	case .blob(let b):
		if b.count > 0 {
			b.withUnsafeBytes { bytes in
				sqlite3_result_blob64(sqlite_context, bytes.baseAddress, UInt64(b.count), SQLITE_TRANSIENT)
			}
		} else {
			sqlite3_result_zeroblob(sqlite_context, 0)
		}
	case .null:
		sqlite3_result_null(sqlite_context)
	}
}

/// Returns the aggregate function instance stored in the aggregate context of `sqlite_context`.
///
/// SQLite provides a separate, zero-initialized aggregate context for each aggregate, which holds
/// a pointer to that aggregate's instance.
///
/// - Parameter sqlite_context: An `sqlite3_context *` object.
/// - Parameter create: Whether to create the instance using `make` if it doesn't exist.
/// - Parameter make: A closure creating a new instance.
///
/// - Returns: The instance, or `nil` if it doesn't exist and `create` is `false`, or memory could not be allocated.
private func aggregateFunction<F>(_ sqlite_context: OpaquePointer!, create: Bool, _ make: () -> F) -> UnsafeMutablePointer<F>? {
	// Passing 0 returns the existing context without allocating one
	let byteCount = create ? Int32(MemoryLayout<UnsafeMutablePointer<F>?>.size) : 0
	guard let slot = sqlite3_aggregate_context(sqlite_context, byteCount)?.assumingMemoryBound(to: UnsafeMutablePointer<F>?.self) else {
		return nil
	}
	if let function = slot.pointee {
		return function
	}
	guard create else {
		return nil
	}
	let function = UnsafeMutablePointer<F>.allocate(capacity: 1)
	function.initialize(to: make())
	slot.pointee = function
	return function
}

/// Destroys the aggregate function instance stored in the aggregate context of `sqlite_context`, if any.
///
/// - Parameter sqlite_context: An `sqlite3_context *` object.
/// - Parameter type: The type of the stored instance.
private func releaseAggregateFunction<F>(_ sqlite_context: OpaquePointer!, _ type: F.Type) {
	guard let slot = sqlite3_aggregate_context(sqlite_context, 0)?.assumingMemoryBound(to: UnsafeMutablePointer<F>?.self), let function = slot.pointee else {
		return
	}
	function.deinitialize(count: 1)
	function.deallocate()
	slot.pointee = nil
}
