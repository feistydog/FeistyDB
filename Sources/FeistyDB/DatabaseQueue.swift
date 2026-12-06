//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Dispatch
import Foundation
import CSQLite

#if ENABLE_DATABASE_QUEUES

/// A queue providing serialized execution of work items on a database.
///
/// A database queue manages the execution of database operations to ensure they
/// occur one at a time in FIFO order. This provides thread-safe database access.
///
/// Database operations may be submitted for synchronous or asynchronous execution.
///
/// The interface is similar to `DispatchQueue` and a dispatch queue is used
/// internally for work item management.
///
/// ```swift
/// let dbQueue = try DatabaseQueue()
/// try dbQueue.sync { db in
///     // Do something with `db`
/// }
/// ```
///
/// A database queue also supports transactions and savepoints:
///
/// ```swift
/// let result = dbQueue.transaction { db in
///     // All database operations here are contained within a transaction
///     return .commit
/// }
/// ```
public final class DatabaseQueue: @unchecked Sendable {
	/// The underlying database.
	let database: Database
	/// The dispatch queue used to serialize access to the underlying database connection.
	public let queue: DispatchQueue

	/// Creates a database queue for serialized access to an in-memory database.
	///
	/// - Parameter label: The label to attach to the queue.
	/// - Parameter qos: The quality of service class for the work performed by the database queue.
	/// - Parameter target: The target dispatch queue on which to execute blocks.
	///
	/// - Throws: An error if the database could not be created.
	public init(label: String, qos: DispatchQoS = .default, target: DispatchQueue? = nil) throws {
#if DEBUG
		precondition(sqlite3_threadsafe() != 0)
#endif
		self.database = try Database()
		self.queue = DispatchQueue(label: label, qos: qos, target: target)
	}

	/// Creates a database queue for serialized access to a database from a file.
	///
	/// - Parameter url: The location of the SQLite database.
	/// - Parameter label: The label to attach to the queue.
	/// - Parameter qos: The quality of service class for the work performed by the database queue.
	/// - Parameter target: The target dispatch queue on which to execute blocks.
	///
	/// - Throws: An error if the database could not be opened.
	public init(url: URL, label: String, qos: DispatchQoS = .default, target: DispatchQueue? = nil) throws {
#if DEBUG
		precondition(sqlite3_threadsafe() != 0)
#endif
		self.database = try Database(url: url)
		self.queue = DispatchQueue(label: label, qos: qos, target: target)
	}

	/// Creates a database queue for serialized access to an existing database.
	///
	/// - Attention: The database queue takes ownership of `database`. The result of further use of `database` is undefined.
	///
	/// - Parameter database: The database to be serialized.
	/// - Parameter label: The label to attach to the queue.
	/// - Parameter qos: The quality of service class for the work performed by the database queue.
	/// - Parameter target: The target dispatch queue on which to execute blocks.
	public init(database: sending Database, label: String, qos: DispatchQoS = .default, target: DispatchQueue? = nil) {
#if DEBUG
		precondition(sqlite3_threadsafe() != 0)
#endif
		self.database = database
		self.queue = DispatchQueue(label: label, qos: qos, target: target)
	}

	/// A block called with a database instance.
	///
	/// - Parameter database: A `Database` used for database access within the block.
	public typealias DatabaseBlock<T> = @Sendable (_ database: Database) throws -> sending T

	/// Performs a synchronous operation on the database.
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

	/// Submits an asynchronous operation to the database queue.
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

	/// Performs a synchronous operation on the database.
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

	/// A series of database actions grouped into a transaction.
	///
	/// - Parameter database: A `Database` used for database access within the block.
	/// - Parameter action: Set to `.rollback` to roll the transaction back; defaults to `.commit`.
	///
	/// - Returns: The value to return from the transaction.
	public typealias TransactionBlock<T> = @Sendable (_ database: Database, _ action: inout Database.TransactionAction) throws -> sending T

	/// Performs a synchronous transaction on the database.
	///
	/// - Parameter type: The type of transaction to perform.
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the transaction could not be started, rolled back, or committed.
	///
	/// - Returns: The result of the transaction.
	///
	/// - Important: The transaction commits unless `action` is set to `.rollback` or `block` throws an error.
	///   If `block` throws an error the transaction is rolled back and the error is re-thrown.
	/// - Note: If an error occurs committing the transaction a rollback is attempted and the error is re-thrown.
	@discardableResult public func transaction<T>(type: Database.TransactionType = .deferred, _ block: TransactionBlock<T>) throws -> sending T {
		try queue.sync { try runTransaction(type: type, block) }
	}

	/// Submits an asynchronous transaction to the database queue.
	///
	/// - Parameter type: The type of transaction to perform.
	/// - Parameter group: An optional `DispatchGroup` with which to associate `block`.
	/// - Parameter qos: The quality of service for `block`.
	/// - Parameter block: A closure performing the database operation.
	/// - Parameter completion: A closure called with the result of the transaction.
	///
	/// - Important: The transaction commits unless `action` is set to `.rollback` or `block` throws an error.
	///   If `block` throws an error the transaction is rolled back and the error is passed to `completion` as `.failure`.
	/// - Note: If an error occurs committing the transaction a rollback is attempted and the error is passed to `completion` as `.failure`.
	public func asyncTransaction<T>(type: Database.TransactionType = .deferred, group: DispatchGroup? = nil, qos: DispatchQoS = .default, _ block: @escaping TransactionBlock<T>, completion: @escaping CompletionHandler<T>) {
		queue.async(group: group, qos: qos) {
			do {
				let result = try self.runTransaction(type: type, block)
				completion(.success(result))
			} catch let error {
				completion(.failure(error))
			}
		}
	}

	/// Runs a transaction.
	/// - Important: Must be called on ``queue``.
	private func runTransaction<T>(type: Database.TransactionType, _ block: TransactionBlock<T>) throws -> sending T {
#if DEBUG
		dispatchPrecondition(condition: .onQueue(queue))
#endif
		try database.begin(type: type)
		do {
			var action = Database.TransactionAction.commit
			let result = try block(database, &action)
			switch action {
			case .commit:
				try database.commit()
			case .rollback:
				try database.rollback()
			}
			return result
		} catch let error {
			if !database.isInAutocommitMode {
				try? database.rollback()
			}
			throw error
		}
	}

	/// A series of database actions grouped into a savepoint.
	///
	/// - Parameter database: A `Database` used for database access within the block.
	/// - Parameter action: Set to `.rollback` to roll the savepoint back; defaults to `.release`.
	///
	/// - Returns: The value to return from the savepoint.
	public typealias SavepointBlock<T> = @Sendable (_ database: Database, _ action: inout Database.SavepointAction) throws -> sending T

	/// Performs a synchronous savepoint on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the savepoint could not be started, rolled back, or released.
	///
	/// - Returns: The result of the savepoint.
	///
	/// - Important: The savepoint releases unless `action` is set to `.rollback` or `block` throws an error.
	///   If `block` throws an error the savepoint's changes are rolled back and the error is re-thrown.
	/// - Note: If an error occurs releasing the savepoint a rollback is attempted and the error is re-thrown.
	@discardableResult public func savepoint<T>(block: SavepointBlock<T>) throws -> sending T {
		try queue.sync { try runSavepoint(block: block) }
	}

	/// Submits an asynchronous savepoint to the database queue.
	///
	/// - Parameter group: An optional `DispatchGroup` with which to associate `block`.
	/// - Parameter qos: The quality of service for `block`.
	/// - Parameter block: A closure performing the database operation.
	/// - Parameter completion: A closure called with the result of the savepoint.
	///
	/// - Important: The savepoint releases unless `action` is set to `.rollback` or `block` throws an error.
	///   If `block` throws an error the savepoint's changes are rolled back and the error is passed to `completion` as `.failure`.
	/// - Note: If an error occurs releasing the savepoint a rollback is attempted and the error is passed to `completion` as `.failure`.
	public func asyncSavepoint<T>(group: DispatchGroup? = nil, qos: DispatchQoS = .default, block: @escaping SavepointBlock<T>, completion: @escaping CompletionHandler<T>) {
		queue.async(group: group, qos: qos) {
			do {
				let result = try self.runSavepoint(block: block)
				completion(.success(result))
			} catch let error {
				completion(.failure(error))
			}
		}
	}

	/// Runs a savepoint.
	/// - Important: Must be called on ``queue``.
	private func runSavepoint<T>(block: SavepointBlock<T>) throws -> sending T {
#if DEBUG
		dispatchPrecondition(condition: .onQueue(queue))
#endif
		let savepointUUID = UUID().uuidString
		let startedTransaction = database.isInAutocommitMode
		try database.begin(savepoint: savepointUUID)
		do {
			var action = Database.SavepointAction.release
			let result = try block(database, &action)
			switch action {
			case .release:
				try database.release(savepoint: savepointUUID)
			case .rollback:
				try database.rollbackSavepoint(savepointUUID, startedTransaction: startedTransaction)
			}
			return result
		} catch let error {
			try? database.rollbackSavepoint(savepointUUID, startedTransaction: startedTransaction)
			throw error
		}
	}

	/// Performs an unsafe database operation.
	///
	/// - Warning: To ensure thread safety all access to `database` within `block` **must** use `queue`.
	/// - Attention: Use of this function should be avoided whenever possible.
	///
	/// - Parameter block: A closure performing the database operation.
	/// - Parameter database: The `Database` object.
	///
	/// - Throws: Any error thrown in `block`.
	///
	/// - Returns: The value returned by `block`.
	public func withUnsafeDatabase<T>(block: (_ database: Database) throws -> (T)) rethrows -> T {
		try block(database)
	}
}

@available(macOS 10.15.0, iOS 13.0.0, tvOS 13.0.0, watchOS 6.0.0, *)
extension TaskPriority {
	/// Returns the approximate equivalent dispatch quality-of-service for `self`.
	var dispatchQoS: DispatchQoS {
		switch self {
		case .high:
			return .userInitiated
		case .medium:
			return .default
		case .low:
			return .utility
		case .background:
			return .background
		default:
			return .default
		}
	}
}

@available(macOS 10.15.0, iOS 13.0.0, tvOS 13.0.0, watchOS 6.0.0, *)
extension DatabaseQueue {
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

	/// Performs an asynchronous transaction on the database.
	///
	/// - Parameter type: The type of transaction to perform.
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the transaction could not be started, rolled back, or committed.
	///
	/// - Returns: The result of the transaction.
	///
	/// - Important: The transaction commits unless `action` is set to `.rollback` or `block` throws an error.
	///   If `block` throws an error the transaction is rolled back and the error is re-thrown.
	/// - Note: If an error occurs committing the transaction a rollback is attempted and the error is re-thrown.
	@discardableResult public func performTransaction<T>(type: Database.TransactionType = .deferred, _ block: @escaping TransactionBlock<T>) async throws -> sending T {
		try await perform { _ in try self.runTransaction(type: type, block) }
	}

	/// Performs an asynchronous savepoint on the database.
	///
	/// - Parameter block: A closure performing the database operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the savepoint could not be started, rolled back, or released.
	///
	/// - Returns: The result of the savepoint.
	///
	/// - Important: The savepoint releases unless `action` is set to `.rollback` or `block` throws an error.
	///   If `block` throws an error the savepoint's changes are rolled back and the error is re-thrown.
	/// - Note: If an error occurs releasing the savepoint a rollback is attempted and the error is re-thrown.
	@discardableResult public func performSavepoint<T>(block: @escaping SavepointBlock<T>) async throws -> sending T {
		try await perform { _ in try self.runSavepoint(block: block) }
	}
}

#endif
