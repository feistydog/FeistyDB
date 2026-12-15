//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// Begins a database savepoint.
	///
	/// - Note: Savepoints may be nested.
	///
	/// - Parameter name: The name of the savepoint.
	///
	/// - Throws: An error if `name` contains a null character or the savepoint could not be started.
	///
	/// - SeeAlso: [SAVEPOINT](https://sqlite.org/lang_savepoint.html).
	public func begin(savepoint name: String) throws {
		let identifier = try savepointIdentifier(name)
		guard sqlite3_exec(db, "SAVEPOINT \(identifier);", nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error creating savepoint", takingDescriptionFromDatabase: db)
		}
	}

	/// Rolls back a database savepoint.
	///
	/// - Parameter name: The name of the savepoint.
	///
	/// - Throws: An error if `name` contains a null character or the savepoint could not be rolled back or does not exist.
	public func rollback(toSavepoint name: String) throws {
		let identifier = try savepointIdentifier(name)
		guard sqlite3_exec(db, "ROLLBACK TO \(identifier);", nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error rolling back savepoint", takingDescriptionFromDatabase: db)
		}
	}

	/// Releases (commits) a database savepoint.
	///
	/// - Note: Changes are not saved until the outermost transaction is released or committed.
	///
	/// - Parameter name: The name of the savepoint.
	///
	/// - Throws: An error if `name` contains a null character or the savepoint could not be released or does not exist.
	public func release(savepoint name: String) throws {
		let identifier = try savepointIdentifier(name)
		guard sqlite3_exec(db, "RELEASE \(identifier);", nil, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error releasing savepoint", takingDescriptionFromDatabase: db)
		}
	}

	/// The action taken to end a savepoint when its block returns.
	public enum SavepointAction: Sendable {
		/// Release the savepoint when the block returns (the default).
		case release
		/// Roll back the savepoint when the block returns.
		case rollback
	}

	/// A series of database actions grouped into a savepoint.
	///
	/// - Parameter database: A ``Database`` used for database access within the block.
	/// - Parameter action: Set to ``Database/SavepointAction/rollback`` to roll the savepoint back; defaults to ``Database/SavepointAction/release``.
	///
	/// - Returns: The value to return from the savepoint.
	public typealias SavepointBlock<T> = (_ database: Database, _ action: inout SavepointAction) throws -> T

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
	public func savepoint<T>(_ block: SavepointBlock<T>) throws -> T {
		let savepointUUID = UUID().uuidString
		let startedTransaction = isInAutocommitMode
		try begin(savepoint: savepointUUID)
		do {
			var action = SavepointAction.release
			let result = try block(self, &action)
			switch action {
			case .release:
				try release(savepoint: savepointUUID)
			case .rollback:
				try rollbackSavepoint(savepointUUID, startedTransaction: startedTransaction)
			}
			return result
		} catch {
			try? rollbackSavepoint(savepointUUID, startedTransaction: startedTransaction)
			throw error
		}
	}

	/// Rolls back a savepoint's changes and removes the savepoint.
	///
	/// - Parameter name: The name of the savepoint.
	/// - Parameter startedTransaction: `true` if the savepoint began the current transaction.
	private func rollbackSavepoint(_ name: String, startedTransaction: Bool) throws {
		if startedTransaction {
			// The transaction may already have ended, e.g. if SQLite rolled it back automatically after an error
			if !isInAutocommitMode {
				try rollback()
			}
		} else {
			try rollback(toSavepoint: name)
			try release(savepoint: name)
		}
	}
}

/// Returns `name` as a quoted SQL identifier for use as a savepoint name.
///
/// The name is enclosed in double quotes with any double quotes it contains doubled, so it
/// can't end the identifier and add SQL of its own.
///
/// - Parameter name: The savepoint name.
///
/// - Throws: An error if `name` contains a null character.
private func savepointIdentifier(_ name: String) throws -> String {
	guard !name.utf8.contains(0) else {
		throw DatabaseError("Savepoint name contains a null character")
	}
	return "\"" + name.replacingOccurrences(of: "\"", with: "\"\"") + "\""
}
