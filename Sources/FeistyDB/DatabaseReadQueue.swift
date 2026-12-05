//
// SPDX-FileCopyrightText: 2018 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Dispatch
import Foundation
import CSQLite

/// A queue providing serialized execution of read operations on a database.
///
/// Normally read queues are used for concurrent read access to databases using WAL mode.
///
/// A database read queue manages the execution of read-only database operations to
/// ensure they occur one at a time in FIFO order. This provides thread-safe
/// database access.
///
/// Database read operations may be submitted for synchronous or asynchronous execution.
///
/// It is possible to maintain a consistent snapshot of a database using read
/// transactions. Changes committed to a database are not visible within a read transaction
/// until the transaction is updated or restarted.
///
/// The interface is similar to `DispatchQueue` and a dispatch queue is used
/// internally for work item management.
public final class DatabaseReadQueue: @unchecked Sendable {
	/// The underlying database.
	let database: Database
	/// The dispatch queue used to serialize access to the underlying database connection.
	public let queue: DispatchQueue

	/// Creates a database read queue for serialized read access to a database from a file.
	///
	/// - Parameter url: The location of the SQLite database.
	/// - Parameter label: The label to attach to the queue.
	/// - Parameter qos: The quality of service class for the work performed by the database queue.
	/// - Parameter target: The target dispatch queue on which to execute blocks.
	///
	/// - Throws: An error if the database could not be opened.
	public init(url: URL, label: String, qos: DispatchQoS = .default, target: DispatchQueue? = nil) throws {
		self.database = try Database(readingFrom: url)
		self.queue = DispatchQueue(label: label, qos: qos, target: target)
	}

	/// Creates a database read queue for serialized read access to an existing database.
	///
	/// - Attention: The database queue takes ownership of `database`. The result of further use of `database` is undefined.
	///
	/// - Parameter database: The database to be serialized.
	/// - Parameter label: The label to attach to the queue.
	/// - Parameter qos: The quality of service class for the work performed by the database queue.
	/// - Parameter target: The target dispatch queue on which to execute blocks.
	public init(database: sending Database, label: String, qos: DispatchQoS = .default, target: DispatchQueue? = nil) {
		self.database = database
		self.queue = DispatchQueue(label: label, qos: qos, target: target)
	}

	/// Begins a long-running read transaction on the database.
	///
	/// - Throws: An error if the transaction could not be started.
	public func beginReadTransaction() throws {
		try sync { db in
			try db.beginReadTransaction()
		}
	}

	/// Ends a long-running read transaction on the database.
	///
	/// - Throws: An error if the transaction could not be rolled back.
	public func endReadTransaction() throws {
		try sync { db in
			try db.endReadTransaction()
		}
	}

	/// Updates a long-running read transaction to make the latest database changes visible.
	///
	/// If there is an active read transaction it is ended before beginning a new read transaction.
	///
	/// - Throws: An error if the transaction could not be rolled back or started.
	public func updateReadTransaction() throws {
		try sync { db in
			try db.updateReadTransaction()
		}
	}

	/// A block called with a database instance.
	///
	/// - Parameter database: A `Database` used for database access within the block.
	public typealias DatabaseBlock<T> = @Sendable (_ database: Database) throws -> sending T

	/// Performs a synchronous read operation on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	/// - Parameter database: A `Database` used for database access within `block`.
	///
	/// - Throws: Any error thrown in `block`.
	///
	/// - Returns: The value returned by `block`.
	public func sync<T>(block: DatabaseBlock<T>) rethrows -> sending T {
		try queue.sync {
			try block(self.database)
		}
	}

	/// A block called with the result of an asynchronous database operation.
	///
	/// - Parameter result: A `Result` object containing the result of the operation.
	public typealias CompletionHandler<T> = @Sendable (_ result: Result<T, Error>) -> Void

	/// Submits an asynchronous read operation to the database queue.
	///
	/// - Parameter group: An optional `DispatchGroup` with which to associate `block`.
	/// - Parameter qos: The quality of service for `block`.
	/// - Parameter block: A closure performing the database operation.
	/// - Parameter database: A `Database` used for database access within `block`.
	/// - Parameter completion: A closure called with the result of the operation.
	public func async<T>(group: DispatchGroup? = nil, qos: DispatchQoS = .default, block: @escaping DatabaseBlock<T>, completion: @escaping CompletionHandler<T>) {
		queue.async(group: group, qos: qos) {
			do {
				let result = try block(self.database)
				completion(.success(result))
			} catch let error {
				completion(.failure(error))
			}
		}
	}

	/// Performs a synchronous read operation on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	/// - Parameter database: A `Database` used for database access within `block`.
	///
	/// - Throws: Any error thrown in `block`.
	///
	/// - Returns: The value returned by `block`.
	@available(macOS 10.14, iOS 12.0, tvOS 12.0, watchOS 5.0, *)
	public func asyncAndWait<T>(block: DatabaseBlock<T>) rethrows -> sending T {
		try queue.asyncAndWait {
			try block(self.database)
		}
	}

	/// A series of database read actions grouped into a transaction.
	///
	/// - Parameter database: A `Database` used for database access within the block.
	///
	/// - Returns: The value to return from the transaction.
	public typealias ReadTransactionBlock<T> = @Sendable (_ database: Database) throws -> sending T

	/// Performs a synchronous read transaction on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the transaction could not be started or rolled back.
	///
	/// - Returns: The result of the transaction.
	///
	/// - Note: If `block` throws an error the transaction is rolled back and the error is re-thrown.
	public func readTransaction<T>(_ block: ReadTransactionBlock<T>) throws -> sending T {
		try queue.sync { try runReadTransaction(block) }
	}

	/// Submits an asynchronous read transaction to the database queue.
	///
	/// - Parameter group: An optional `DispatchGroup` with which to associate `block`.
	/// - Parameter qos: The quality of service for `block`.
	/// - Parameter block: A closure performing the database operation.
	/// - Parameter completion: A closure called with the result of the transaction.
	public func asyncReadTransaction<T>(group: DispatchGroup? = nil, qos: DispatchQoS = .default, _ block: @escaping ReadTransactionBlock<T>, completion: @escaping CompletionHandler<T>) {
		queue.async(group: group, qos: qos) {
			do {
				let result = try self.runReadTransaction(block)
				completion(.success(result))
			} catch let error {
				completion(.failure(error))
			}
		}
	}

	/// Runs a read transaction.
	/// - Important: Must be called on ``queue``.
	private func runReadTransaction<T>(_ block: ReadTransactionBlock<T>) throws -> sending T {
#if DEBUG
		dispatchPrecondition(condition: .onQueue(queue))
#endif
		try database.begin(type: .deferred)
		do {
			let result = try block(database)
			try database.rollback()
			return result
		} catch let error {
			if !database.isInAutocommitMode {
				try? database.rollback()
			}
			throw error
		}
	}
}

extension DatabaseReadQueue {
	/// Creates a database read queue for serialized read access to a database from the file corresponding to the database *main* on a write queue.
	///
	/// - Note: The QoS for the database queue is set to the QoS of `writeQueue`.
	///
	/// - Parameter writeQueue: A database queue for the SQLite database.
	/// - Parameter label: The label to attach to the queue.
	///
	/// - Throws: An error if the database could not be opened.
	public convenience init(writeQueue: DatabaseQueue, label: String) throws {
		try self.init(writeQueue: writeQueue, label: label, qos: writeQueue.queue.qos)
	}

	/// Creates a database read queue for serialized read access to a database from the file corresponding to the database *main* on a write queue.
	///
	/// - Parameter writeQueue: A database queue for the SQLite database.
	/// - Parameter label: The label to attach to the queue.
	/// - Parameter qos: The quality of service class for the work performed by the database queue.
	/// - Parameter target: The target dispatch queue on which to execute blocks.
	///
	/// - Throws: An error if the database could not be opened.
	public convenience init(writeQueue: DatabaseQueue, label: String, qos: DispatchQoS, target: DispatchQueue? = nil) throws {
		let url = try writeQueue.sync { db in
			return try db.url(forDatabase: "main")
		}
		try self.init(url: url, label: label, qos: qos, target: target)
	}
}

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
	/// - Returns: The result of the transaction.
	///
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

@available(macOS 10.15.0, iOS 13.0.0, tvOS 13.0.0, watchOS 6.0.0, *)
extension DatabaseReadQueue {
	/// Performs an asynchronous database operation.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block`.
	///
	/// - Returns: The value returned by `block`.
	public func perform<T>(block: @escaping DatabaseBlock<T>) async throws -> sending T {
		try await withCheckedThrowingContinuation { continuation in
			queue.async(qos: Task.currentPriority.dispatchQoS) {
				do {
					continuation.resume(returning: try block(self.database))
				} catch {
					continuation.resume(throwing: error)
				}
			}
		}
	}

	/// Performs an asynchronous read transaction on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the transaction could not be started or rolled back.
	///
	/// - Returns: The result of the transaction.
	public func performReadTransaction<T>(block: @escaping ReadTransactionBlock<T>) async throws -> sending T {
		try await perform { _ in try self.runReadTransaction(block) }
	}
}
