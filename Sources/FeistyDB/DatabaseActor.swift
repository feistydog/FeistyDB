//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

#if ENABLE_DATABASE_CONCURRENCY

/// An actor providing serialized, asynchronous access to a database.
///
/// The database is isolated to the actor, so the compiler checks that it is only
/// used by one task at a time. Database code may be written as extensions on
/// ``DatabaseActor``, which have synchronous access to ``database``:
///
/// ```swift
/// extension DatabaseActor {
///     func insertItem(named name: String) throws {
///         try database.execute(sql: "INSERT INTO items(name) VALUES (?);", parameterValues: [name])
///     }
/// }
///
/// try await dbActor.insertItem(named: "Alpha")
/// ```
///
/// - Important: Database work should never suspend. An `await` inside actor-isolated
/// code allows other tasks to use the connection, and SQLite will treat their
/// statements as part of any transaction that is open at that point. The
/// transaction and savepoint methods take synchronous blocks for this reason.
@available(macOS 10.15.0, iOS 13.0.0, tvOS 13.0.0, watchOS 6.0.0, *)
public actor DatabaseActor {
	/// The database.
	public let database: Database

	/// Creates an actor for serialized access to an in-memory database.
	///
	/// - Throws: An error if the database could not be created.
	public init() throws {
#if DEBUG
		precondition(sqlite3_threadsafe() != 0)
#endif
		self.database = try Database()
	}

	/// Creates an actor for serialized access to a database from a file.
	///
	/// - Parameter url: The location of the SQLite database.
	///
	/// - Throws: An error if the database could not be opened.
	public init(url: URL) throws {
#if DEBUG
		precondition(sqlite3_threadsafe() != 0)
#endif
		self.database = try Database(url: url)
	}

	/// Creates an actor for serialized access to an existing database.
	///
	/// - Attention: The actor takes ownership of `database`. The result of further use of `database` is undefined.
	///
	/// - Parameter database: The database to be serialized.
	public init(database: sending Database) {
#if DEBUG
		precondition(sqlite3_threadsafe() != 0)
#endif
		self.database = database
	}

	/// A block called with the actor's database.
	///
	/// - Parameter database: A ``Database`` used for database access within the block.
	public typealias DatabaseBlock<T> = @Sendable (_ database: Database) throws -> sending T

	/// Performs an operation on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block`.
	///
	/// - Returns: The value returned by `block`.
	public func perform<T>(_ block: DatabaseBlock<T>) rethrows -> sending T {
		try block(database)
	}

	/// A series of database actions grouped into a transaction.
	///
	/// - Parameter database: A ``Database`` used for database access within the block.
	/// - Parameter action: Set to ``Database/TransactionAction/rollback`` to roll the transaction back; defaults to ``Database/TransactionAction/commit``.
	///
	/// - Returns: The value to return from the transaction.
	public typealias TransactionBlock<T> = @Sendable (_ database: Database, _ action: inout Database.TransactionAction) throws -> sending T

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
	public func transaction<T>(type: Database.TransactionType = .deferred, _ block: TransactionBlock<T>) throws -> sending T {
		try database.transaction(type: type, block)
	}

	/// A series of database reads grouped into a read transaction.
	///
	/// - Parameter database: A ``Database`` used for database access within the block.
	///
	/// - Returns: The value to return from the transaction.
	public typealias ReadTransactionBlock<T> = @Sendable (_ database: Database) throws -> sending T

	/// Performs a read transaction on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the transaction could not be started or rolled back.
	///
	/// - Returns: The value returned by `block`.
	///
	/// - Note: If `block` throws an error the transaction is rolled back and the error is re-thrown.
	public func readTransaction<T>(_ block: ReadTransactionBlock<T>) throws -> sending T {
		try database.readTransaction(block)
	}

	/// A series of database actions grouped into a savepoint.
	///
	/// - Parameter database: A ``Database`` used for database access within the block.
	/// - Parameter action: Set to ``Database/SavepointAction/rollback`` to roll the savepoint back; defaults to ``Database/SavepointAction/release``.
	///
	/// - Returns: The value to return from the savepoint.
	public typealias SavepointBlock<T> = @Sendable (_ database: Database, _ action: inout Database.SavepointAction) throws -> sending T

	/// Performs a savepoint on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the savepoint could not be started, rolled back, or released.
	///
	/// - Returns: The value returned by `block`.
	///
	/// - Important: The savepoint releases unless `action` is set to ``Database/SavepointAction/rollback`` or `block` throws an error.
	///   If `block` throws an error the savepoint's changes are rolled back and the error is re-thrown.
	/// - Note: If an error occurs releasing the savepoint a rollback is attempted and the error is re-thrown.
	public func savepoint<T>(_ block: SavepointBlock<T>) throws -> sending T {
		try database.savepoint(block)
	}
}

#endif
