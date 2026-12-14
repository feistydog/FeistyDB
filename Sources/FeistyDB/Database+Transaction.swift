//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// Possible transaction states for a database.
	public enum TransactionState: Sendable {
		/// No transaction is currently pending.
		case none
		/// The database is currently in a read transaction.
		case read
		/// The database is currently in a write transaction.
		case write
	}

	/// Determines the transaction state of a database.
	///
	/// - Note: If `schema` is `nil` the highest transaction state of any schema is returned.
	///
	/// - Parameter schema: The name of the database schema to query or `nil`.
	///
	/// - Throws: An error if `schema` is not the name of a known schema.
	public func transactionState(schema: String? = nil) throws -> TransactionState {
		switch sqlite3_txn_state(db, schema) {
		case SQLITE_TXN_NONE:
			return .none
		case SQLITE_TXN_READ:
			return .read
		case SQLITE_TXN_WRITE:
			return .write
		default:
			throw SQLiteError("Error getting transaction state for schema \(schema ?? "")", takingDescriptionFromDatabase: db)
		}
	}

	/// `true` if this database is in autocommit mode, `false` otherwise.
	///
	/// - SeeAlso: [Test For Auto-Commit Mode](https://www.sqlite.org/c3ref/get_autocommit.html).
	public var isInAutocommitMode: Bool {
		return sqlite3_get_autocommit(db) != 0
	}
}

extension Database {
	/// Possible database transaction types.
	///
	/// - SeeAlso: [Transactions in SQLite](https://sqlite.org/lang_transaction.html).
	public enum TransactionType: Sendable {
		/// A deferred transaction.
		case deferred
		/// An immediate transaction.
		case immediate
		/// An exclusive transaction.
		case exclusive
	}

	/// Begins a database transaction.
	///
	/// - Note: Database transactions may not be nested.
	///
	/// - Parameter type: The type of transaction to initiate.
	///
	/// - Throws: An error if the transaction could not be started.
	///
	/// - SeeAlso: [BEGIN TRANSACTION](https://sqlite.org/lang_transaction.html).
	public func begin(type: TransactionType = .deferred) throws {
		let sql: String
		switch type {
		case .deferred:		sql = "BEGIN DEFERRED TRANSACTION;"
		case .immediate:	sql = "BEGIN IMMEDIATE TRANSACTION;"
		case .exclusive:	sql = "BEGIN EXCLUSIVE TRANSACTION;"
		}

		guard sqlite3_exec(db, sql, nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error beginning transaction", takingDescriptionFromDatabase: db)
		}
	}

	/// Rolls back the active database transaction.
	///
	/// - Throws: An error if the transaction could not be rolled back or there is no active transaction.
	public func rollback() throws {
		guard sqlite3_exec(db, "ROLLBACK;", nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error rolling back", takingDescriptionFromDatabase: db)
		}
	}

	/// Commits the active database transaction.
	///
	/// - Throws: An error if the transaction could not be committed or there is no active transaction.
	public func commit() throws {
		guard sqlite3_exec(db, "COMMIT;", nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error committing", takingDescriptionFromDatabase: db)
		}
	}

	/// The action taken to end a transaction when its block returns.
	public enum TransactionAction: Sendable {
		/// Commit the transaction when the block returns (the default).
		case commit
		/// Roll back the transaction when the block returns.
		case rollback
	}

	/// A series of database actions grouped into a transaction.
	///
	/// - Parameter database: A ``Database`` used for database access within the block.
	/// - Parameter action: Set to ``Database/TransactionAction/rollback`` to roll the transaction back; defaults to ``Database/TransactionAction/commit``.
	///
	/// - Returns: The value to return from the transaction.
	public typealias TransactionBlock<T> = (_ database: Database, _ action: inout TransactionAction) throws -> T

	/// Performs a transaction on the database.
	///
	/// - Parameter type: The type of transaction to perform.
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the transaction could not be started, rolled back, or committed.
	///
	/// - Returns: The value returned by `block`.
	///
	/// - Important: The transaction commits unless `action` is set to ``Database/TransactionAction/rollback`` or `block` throws an error.
	///   If `block` throws an error the transaction is rolled back and the error is re-thrown.
	/// - Note: If an error occurs committing the transaction a rollback is attempted and the error is re-thrown.
	public func transaction<T>(type: Database.TransactionType = .deferred, _ block: TransactionBlock<T>) throws -> T {
		try begin(type: type)
		do {
			var action = TransactionAction.commit
			let result = try block(self, &action)
			switch action {
			case .commit:
				try commit()
			case .rollback:
				try rollback()
			}
			return result
		} catch {
			if !isInAutocommitMode {
				try? rollback()
			}
			throw error
		}
	}
}
