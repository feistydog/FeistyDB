//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// Begins a long-running read transaction on the database.
	///
	/// This is equivalent to the SQL `BEGIN DEFERRED TRANSACTION;`.
	///
	/// - Throws: An error if the transaction could not be started.
	public func beginReadTransaction() throws {
		try begin(type: .deferred)
	}

	/// Ends a long-running read transaction on the database.
	///
	/// This is equivalent to the SQL `ROLLBACK;`.
	///
	/// - Throws: An error if the transaction could not be rolled back.
	public func endReadTransaction() throws {
		try rollback()
	}

	/// Updates a long-running read transaction to make the latest database changes visible.
	///
	/// If there is an active read transaction it is ended before beginning a new read transaction.
	///
	/// - Throws: An error if the transaction could not be started.
	public func updateReadTransaction() throws {
		if !isInAutocommitMode {
			try rollback()
		}
		try beginReadTransaction()
	}

	/// A series of database read actions grouped into a read transaction.
	///
	/// - Parameter database: A `Database` used for database access within the block.
	///
	/// - Returns: The value to return from the transaction.
	public typealias ReadTransactionBlock<T> = (_ database: Database) throws -> T

	/// Performs a read transaction on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the transaction could not be started or rolled back.
	///
	/// - Returns: The value returned by `block`.
	///
	/// - Important: The transaction is rolled back after `block` returns, so any changes made in `block` are discarded.
	/// - Note: If `block` throws an error the transaction is rolled back and the error is re-thrown.
	public func readTransaction<T>(_ block: ReadTransactionBlock<T>) throws -> T {
		try begin(type: .deferred)
		do {
			let result = try block(self)
			try rollback()
			return result
		} catch let error {
			if !isInAutocommitMode {
				try? rollback()
			}
			throw error
		}
	}
}
