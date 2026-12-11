//
// SPDX-FileCopyrightText: 2019 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

// MARK: Int32
extension Statement {
	/// Binds the values in `array` to the SQL parameter at `index` using the sqlite3 Carray extension.
	///
	/// ```
	/// let primes = [ 3, 5, 7 ]
	/// let statement = try db.prepare(sql: "SELECT * FROM numbers WHERE value IN carray(?1);")
	/// try statement.bind(array: primes, toParameter: 1)
	/// ```
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index <= parameterCount`.
	///
	/// - Parameter array: An array of values to bind to the SQL parameter.
	/// - Parameter index: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `array` could not be bound.
	///
	/// - SeeAlso: [The Carray() Table-Valued Function](https://www.sqlite.org/carray.html).
	public func bind<S: Collection>(array: S, toParameter index: Int) throws where S.Element == Int32 {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Parameter index \(index) out of range")
		}
		guard let elementCount = Int32(exactly: array.count) else {
			throw DatabaseError("Array of \(array.count) elements exceeds the maximum carray size")
		}

		let mem = UnsafeMutableBufferPointer<Int32>.allocate(capacity: array.count)
		_ = mem.initialize(from: array)

		guard sqlite3_carray_bind(stmt, idx, mem.baseAddress, elementCount, CARRAY_INT32, {
			$0?.deallocate()
		}) == SQLITE_OK else {
			throw SQLiteError("Error binding carray (CARRAY_INT32) to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}

	/// Binds the values in `array` to SQL parameter `name` using the sqlite3 Carray extension.
	///
	/// ```
	/// let primes = [ 3, 5, 7 ]
	/// let statement = try db.prepare(sql: "SELECT * FROM numbers WHERE value IN carray(:primes);")
	/// try statement.bind(array: primes, toParameter: ":primes")
	/// ```
	///
	/// - Parameter array: An array of values to bind to the SQL parameter.
	/// - Parameter name: The name of the SQL parameter to bind.
	///
	/// - Throws: An error if the SQL parameter `name` does not exist or `array` could not be bound.
	///
	/// - SeeAlso: [The Carray() Table-Valued Function](https://www.sqlite.org/carray.html).
	public func bind<S: Collection>(array: S, toParameter name: String) throws where S.Element == Int32 {
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}

		try bind(array: array, toParameter: Int(idx))
	}
}

// MARK: - Int64
extension Statement {
	/// Binds the values in `array` to the SQL parameter at `index` using the sqlite3 Carray extension.
	///
	/// ```
	/// let primes = [ 87178291199, 99194853094755497 ]
	/// let statement = try db.prepare(sql: "SELECT * FROM numbers WHERE value IN carray(?1);")
	/// try statement.bind(array: primes, toParameter: 1)
	/// ```
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index <= parameterCount`.
	///
	/// - Parameter array: An array of values to bind to the SQL parameter.
	/// - Parameter index: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `array` could not be bound.
	///
	/// - SeeAlso: [The Carray() Table-Valued Function](https://www.sqlite.org/carray.html).
	public func bind<S: Collection>(array: S, toParameter index: Int) throws where S.Element == Int64 {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Parameter index \(index) out of range")
		}
		guard let elementCount = Int32(exactly: array.count) else {
			throw DatabaseError("Array of \(array.count) elements exceeds the maximum carray size")
		}

		let mem = UnsafeMutableBufferPointer<Int64>.allocate(capacity: array.count)
		_ = mem.initialize(from: array)

		guard sqlite3_carray_bind(stmt, idx, mem.baseAddress, elementCount, CARRAY_INT64, {
			$0?.deallocate()
		}) == SQLITE_OK else {
			throw SQLiteError("Error binding carray (CARRAY_INT64) to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}

	/// Binds the values in `array` to SQL parameter `name` using the sqlite3 Carray extension.
	///
	/// ```
	/// let primes = [ 87178291199, 99194853094755497 ]
	/// let statement = try db.prepare(sql: "SELECT * FROM numbers WHERE value IN carray(:primes);")
	/// try statement.bind(array: primes, toParameter: ":primes")
	/// ```
	///
	/// - Parameter array: An array of values to bind to the SQL parameter.
	/// - Parameter name: The name of the SQL parameter to bind.
	///
	/// - Throws: An error if the SQL parameter `name` does not exist or `array` could not be bound.
	///
	/// - SeeAlso: [The Carray() Table-Valued Function](https://www.sqlite.org/carray.html).
	public func bind<S: Collection>(array: S, toParameter name: String) throws where S.Element == Int64 {
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}

		try bind(array: array, toParameter: Int(idx))
	}
}

// MARK: - Double
extension Statement {
	/// Binds the values in `array` to the SQL parameter at `index` using the sqlite3 Carray extension.
	///
	/// ```
	/// let specials = [ Double.pi, Double.nan, Double.infinity ]
	/// let statement = try db.prepare(sql: "SELECT * FROM numbers WHERE value IN carray(?1);")
	/// try statement.bind(array: specials, toParameter: 1)
	/// ```
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index <= parameterCount`.
	///
	/// - Parameter array: An array of values to bind to the SQL parameter.
	/// - Parameter index: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `array` could not be bound.
	///
	/// - SeeAlso: [The Carray() Table-Valued Function](https://www.sqlite.org/carray.html).
	public func bind<S: Collection>(array: S, toParameter index: Int) throws where S.Element == Double {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Parameter index \(index) out of range")
		}
		guard let elementCount = Int32(exactly: array.count) else {
			throw DatabaseError("Array of \(array.count) elements exceeds the maximum carray size")
		}

		let mem = UnsafeMutableBufferPointer<Double>.allocate(capacity: array.count)
		_ = mem.initialize(from: array)

		guard sqlite3_carray_bind(stmt, idx, mem.baseAddress, elementCount, CARRAY_DOUBLE, {
			$0?.deallocate()
		}) == SQLITE_OK else {
			throw SQLiteError("Error binding carray (CARRAY_DOUBLE) to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}

	/// Binds the values in `array` to SQL parameter `name` using the sqlite3 Carray extension.
	///
	/// ```
	/// let specials = [ Double.pi, Double.nan, Double.infinity ]
	/// let statement = try db.prepare(sql: "SELECT * FROM numbers WHERE value IN carray(:specials);")
	/// try statement.bind(array: specials, toParameter: ":specials")
	/// ```
	///
	/// - Parameter array: An array of values to bind to the SQL parameter.
	/// - Parameter name: The name of the SQL parameter to bind.
	///
	/// - Throws: An error if the SQL parameter `name` does not exist or `array` could not be bound.
	///
	/// - SeeAlso: [The Carray() Table-Valued Function](https://www.sqlite.org/carray.html).
	public func bind<S: Collection>(array: S, toParameter name: String) throws where S.Element == Double {
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}

		try bind(array: array, toParameter: Int(idx))
	}
}

// MARK: - String
extension Statement {
	/// Binds the values in `array` to the SQL parameter at `index` using the sqlite3 Carray extension.
	///
	/// ```
	/// let pets = [ "dog", "dragon", "hedgehog" ]
	/// let statement = try db.prepare(sql: "SELECT * FROM animals WHERE kind IN carray(?1);")
	/// try statement.bind(array: pets, toParameter: 1)
	/// ```
	///
	/// - Note: Parameter indexes are 1-based. The leftmost parameter in a statement has index 1.
	///
	/// - Requires: `index > 0`.
	/// - Requires: `index <= parameterCount`.
	///
	/// - Parameter array: An array of values to bind to the SQL parameter.
	/// - Parameter index: The index of the SQL parameter to bind.
	///
	/// - Throws: An error if `array` could not be bound.
	///
	/// - SeeAlso: [The Carray() Table-Valued Function](https://www.sqlite.org/carray.html).
	public func bind<S: Collection>(array: S, toParameter index: Int) throws where S.Element == String {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Parameter index \(index) out of range")
		}
		guard let elementCount = Int32(exactly: array.count) else {
			throw DatabaseError("Array of \(array.count) elements exceeds the maximum carray size")
		}

		let count = array.count

		let utf8_character_counts = array.map { $0.utf8.count + 1 }
		let utf8_offsets = [ 0 ] + scan(utf8_character_counts, 0, +)
		let utf8_buf_size = utf8_offsets.last!

		let ptr_size = MemoryLayout<UnsafePointer<CChar>>.stride * count
		let alloc_size = ptr_size + utf8_buf_size

		let mem = UnsafeMutableRawPointer.allocate(byteCount: alloc_size, alignment: MemoryLayout<UnsafePointer<CChar>>.alignment)

		let ptrs = mem.bindMemory(to: UnsafeMutablePointer<CChar>.self, capacity: count)
		let utf8 = (mem + ptr_size).bindMemory(to: CChar.self, capacity: utf8_buf_size)

		for (i, s) in array.enumerated() {
			let pos = utf8 + utf8_offsets[i]
			ptrs[i] = pos
			memcpy(pos, s, utf8_offsets[i + 1] - utf8_offsets[i])
		}

		guard sqlite3_carray_bind(stmt, idx, mem, elementCount, CARRAY_TEXT, {
			$0?.deallocate()
		}) == SQLITE_OK else {
			throw SQLiteError("Error binding carray (CARRAY_TEXT) to \(parameterDescription(stmt, idx))", takingDescriptionFromStatement: stmt)
		}
	}

	/// Binds the values in `array` to SQL parameter `name` using the sqlite3 Carray extension.
	///
	/// ```
	/// let pets = [ "dog", "dragon", "hedgehog" ]
	/// let statement = try db.prepare(sql: "SELECT * FROM animals WHERE kind IN carray(:pets);")
	/// try statement.bind(array: pets, toParameter: ":pets")
	/// ```
	///
	/// - Parameter array: An array of values to bind to the SQL parameter.
	/// - Parameter name: The name of the SQL parameter to bind.
	///
	/// - Throws: An error if the SQL parameter `name` does not exist or `array` could not be bound.
	///
	/// - SeeAlso: [The Carray() Table-Valued Function](https://www.sqlite.org/carray.html).
	public func bind<S: Collection>(array: S, toParameter name: String) throws where S.Element == String {
		let idx = sqlite3_bind_parameter_index(stmt, name)
		guard idx > 0 else {
			throw DatabaseError("Unknown parameter \"\(name)\"")
		}

		try bind(array: array, toParameter: Int(idx))
	}
}

// MARK: - Internals

/// Computes the accumulated result of `seq`.
private func accumulate<S: Sequence, U>(_ seq: S, _ initial: U, _ combine: (U, S.Element) -> U) -> [U] {
	var result: [U] = []
	result.reserveCapacity(seq.underestimatedCount)
	var runningResult = initial
	for element in seq {
		runningResult = combine(runningResult, element)
		result.append(runningResult)
	}
	return result
}

/// Computes the prefix sum of `seq`.
private func scan<S: Sequence, U>(_ seq: S, _ initial: U, _ combine: (U, S.Element) -> U) -> [U] {
	var result: [U] = []
	result.reserveCapacity(seq.underestimatedCount)
	var runningResult = initial
	for element in seq {
		runningResult = combine(runningResult, element)
		result.append(runningResult)
	}
	return result
}
