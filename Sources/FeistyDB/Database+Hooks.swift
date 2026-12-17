//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// Holds a hook closure for use as the context of a C callback.
///
/// `Database` keeps a strong reference to each installed hook's context and passes
/// SQLite an unretained pointer to it, so a context is released when its hook is
/// replaced or removed, or when the database is deallocated.
final class HookContext<Hook> {
	/// The hook.
	let block: Hook

	init(_ block: Hook) {
		self.block = block
	}
}

extension Database {
	/// A hook called when a database transaction is committed.
	///
	/// - Returns: `true` if the commit operation is allowed to proceed, `false` otherwise.
	///
	/// - SeeAlso: [Commit And Rollback Notification Callbacks](https://www.sqlite.org/c3ref/commit_hook.html).
	public typealias CommitHook = () -> Bool

	/// Sets the hook called when a database transaction is committed.
	///
	/// - Parameter block: A closure called when a transaction is committed.
	///
	/// - Important: The hook must not modify the database connection, for example by preparing or
	///   executing statements. The hook is retained by the database, so capturing the database
	///   strongly creates a reference cycle.
	///
	/// - SeeAlso: [Commit And Rollback Notification Callbacks](https://sqlite.org/c3ref/commit_hook.html).
	public func setCommitHook(_ block: @escaping CommitHook) {
		let context = HookContext(block)
		_ = sqlite3_commit_hook(db, { context in
			Unmanaged<HookContext<CommitHook>>.fromOpaque(context.unsafelyUnwrapped).takeUnretainedValue().block() ? 0 : 1
		}, Unmanaged.passUnretained(context).toOpaque())
		commitHook = context
	}

	/// Removes the commit hook.
	public func removeCommitHook() {
		_ = sqlite3_commit_hook(db, nil, nil)
		commitHook = nil
	}

	/// A hook called when a database transaction is rolled back.
	///
	/// - SeeAlso: [Commit And Rollback Notification Callbacks](https://www.sqlite.org/c3ref/commit_hook.html).
	public typealias RollbackHook = () -> Void

	/// Sets the hook called when a database transaction is rolled back.
	///
	/// - Parameter block: A closure called when a transaction is rolled back.
	///
	/// - Important: The hook must not modify the database connection, for example by preparing or
	///   executing statements. The hook is retained by the database, so capturing the database
	///   strongly creates a reference cycle.
	///
	/// - SeeAlso: [Commit And Rollback Notification Callbacks](https://sqlite.org/c3ref/commit_hook.html).
	public func setRollbackHook(_ block: @escaping RollbackHook) {
		let context = HookContext(block)
		_ = sqlite3_rollback_hook(db, { context in
			Unmanaged<HookContext<RollbackHook>>.fromOpaque(context.unsafelyUnwrapped).takeUnretainedValue().block()
		}, Unmanaged.passUnretained(context).toOpaque())
		rollbackHook = context
	}

	/// Removes the rollback hook.
	public func removeRollbackHook() {
		_ = sqlite3_rollback_hook(db, nil, nil)
		rollbackHook = nil
	}
}

extension Database {
	/// A hook called when a database transaction is committed in write-ahead log mode.
	///
	/// The hook is called after the commit completes and may use the database, for example
	/// to run a checkpoint.
	///
	/// If the hook throws, the statement that committed the transaction reports an error, although the
	/// commit has already taken place. SQLite reports a generic error from the step that committed;
	/// the hook's result code is reported when the statement is next reset. That code is the code of a
	/// thrown ``SQLiteError``, or `SQLITE_ERROR` for other errors and for an ``SQLiteError`` whose code
	/// is not an error, such as `SQLITE_OK`, `SQLITE_ROW`, or `SQLITE_DONE`.
	///
	/// - Parameter database: The database connection that committed the transaction.
	/// - Parameter schema: The name of the database that was written to, such as `main`.
	/// - Parameter pageCount: The number of pages in the write-ahead log file.
	///
	/// - Throws: Any error, which causes the committing statement to report an error.
	///
	/// - SeeAlso: [Write-Ahead Log Commit Hook](https://www.sqlite.org/c3ref/wal_hook.html).
	public typealias WALCommitHook = (_ database: Database, _ schema: String, _ pageCount: Int) throws -> Void

	/// Sets the hook called when a database transaction is committed in write-ahead log mode.
	///
	/// Setting a write-ahead log commit hook disables SQLite's automatic checkpoints. To preserve the default behavior,
	/// call ``walCheckpoint(type:schema:)`` from the hook directly:
	/// ```swift
	/// db.setWALCommitHook { database, schema, pageCount in
	/// 	if pageCount >= 1_000 {
	/// 		try database.walCheckpoint(schema: schema)
	/// 	}
	/// }
	/// ```
	///
	/// The hook receives the database as a parameter, so it doesn't need to capture it.
	/// Capturing the database strongly would create a reference cycle.
	///
	/// - Parameter block: A closure called when a transaction is committed.
	///
	/// - Important: Calling ``setWALAutocheckpoint(pageCount:)`` or setting `PRAGMA wal_autocheckpoint`
	///   replaces this hook.
	///
	/// - SeeAlso: [Configure an auto-checkpoint](https://www.sqlite.org/c3ref/wal_autocheckpoint.html).
	public func setWALCommitHook(_ block: @escaping WALCommitHook) {
		walCommitHook = HookContext(block)
		// The database is passed unretained as the context so the hook can receive it.
		// The hook is unregistered before the database is deallocated.
		// The returned context may belong to SQLite's automatic checkpointing.
		_ = sqlite3_wal_hook(db, { context, _, db_name, pageCount in
			let database = Unmanaged<Database>.fromOpaque(context.unsafelyUnwrapped).takeUnretainedValue()
			guard let walCommitHook = database.walCommitHook else {
				return SQLITE_OK
			}
			let schema = String(cString: db_name.unsafelyUnwrapped)
			do {
				try walCommitHook.block(database, schema, Int(pageCount))
				return SQLITE_OK
			} catch let error as SQLiteError {
				// An error code is required; a result code that isn't an error would hide the failure
				switch error.code {
				case .ok, .row, .done:
					return SQLITE_ERROR
				default:
					return error.code.code
				}
			} catch {
				return SQLITE_ERROR
			}
		}, Unmanaged.passUnretained(self).toOpaque())
	}

	/// Removes the write-ahead log commit hook.
	///
	/// - Important: Automatic checkpoints remain disabled after the hook is removed. Call
	///   ``setWALAutocheckpoint(pageCount:)`` to enable them again.
	public func removeWALCommitHook() {
		_ = sqlite3_wal_hook(db, nil, nil)
		walCommitHook = nil
	}
}

extension Database {
	/// Possible types of database row changes.
	public enum RowChangeType: Sendable {
		/// A row was inserted.
		case insert
		/// A row was deleted.
		case delete
		/// A row was updated.
		case update
	}

	/// A hook called when a row is inserted, deleted, or updated in a rowid table.
	///
	/// - Parameter change: The type of change triggering the hook.
	/// - Parameter schema: The name of the database containing the affected row, such as `main`.
	/// - Parameter table: The name of the table containing the affected row.
	/// - Parameter rowid: The `rowid` of the affected row.
	///
	/// - SeeAlso: [Commit And Rollback Notification Callbacks](https://www.sqlite.org/c3ref/commit_hook.html).
	/// - SeeAlso: [Rowid Tables](https://www.sqlite.org/rowidtable.html).
	public typealias UpdateHook = (_ change: RowChangeType, _ schema: String, _ table: String, _ rowid: Int64) -> Void

	/// Sets the hook called when a row is inserted, deleted, or updated in a rowid table.
	///
	/// - Parameter block: A closure called when a row is inserted, deleted, or updated.
	///
	/// - Important: The hook must not modify the database connection, for example by preparing or
	///   executing statements. The hook is retained by the database, so capturing the database
	///   strongly creates a reference cycle.
	///
	/// - SeeAlso: [Data Change Notification Callbacks](https://sqlite.org/c3ref/update_hook.html).
	public func setUpdateHook(_ block: @escaping UpdateHook) {
		let context = HookContext(block)
		_ = sqlite3_update_hook(db, { context, op, db_name, table_name, rowid in
			let context = Unmanaged<HookContext<UpdateHook>>.fromOpaque(context.unsafelyUnwrapped).takeUnretainedValue()

			let changeType = RowChangeType(op)
			let schema = String(cString: db_name.unsafelyUnwrapped)
			let table = String(cString: table_name.unsafelyUnwrapped)

			context.block(changeType, schema, table, rowid)
		}, Unmanaged.passUnretained(context).toOpaque())
		updateHook = context
	}

	/// Removes the update hook.
	public func removeUpdateHook() {
		_ = sqlite3_update_hook(db, nil, nil)
		updateHook = nil
	}
}

extension Database.RowChangeType {
	/// Convenience initializer for conversion of `SQLITE_` values.
	///
	/// - Parameter op: The second argument to the callback function passed to `sqlite3_update_hook()`.
	init(_ op: Int32) {
		switch op {
		case SQLITE_INSERT: 	self = .insert
		case SQLITE_DELETE: 	self = .delete
		case SQLITE_UPDATE: 	self = .update
		default:				fatalError("Unexpected row change type \(op)")
		}
	}
}

extension Database {
	/// The action a busy handler requests.
	public enum BusyHandlerResult: Sendable {
		/// Try again to access the database.
		case retry
		/// Stop trying, so the operation fails with `SQLITE_BUSY`.
		case fail
	}

	/// A hook that may be called when an attempt is made to access a locked database table.
	///
	/// For example, to try up to five more times before failing:
	/// ```swift
	/// try db.setBusyHandler { attempts in
	///     attempts < 5 ? .retry : .fail
	/// }
	/// ```
	///
	/// - Parameter attempts: The number of times the busy handler has previously been called for the same event.
	///
	/// - Returns: ``BusyHandlerResult/retry`` to try again to access the database, or ``BusyHandlerResult/fail`` to stop.
	///
	/// - SeeAlso: [Register A Callback To Handle SQLITE_BUSY Errors](https://www.sqlite.org/c3ref/busy_handler.html).
	public typealias BusyHandler = (_ attempts: Int) -> BusyHandlerResult

	/// Sets a callback that may be invoked when an attempt is made to access a locked database table.
	///
	/// - Parameter block: A closure called when an attempt is made to access a locked database table.
	///
	/// - Important: The handler must not modify the database connection, for example by preparing or
	///   executing statements. The handler is retained by the database, so capturing the database
	///   strongly creates a reference cycle.
	///
	/// - Throws: An error if the busy handler could not be set.
	public func setBusyHandler(_ block: @escaping BusyHandler) throws {
		let context = HookContext(block)
		guard sqlite3_busy_handler(db, { context, count in
			// A nonzero return tells SQLite to retry
			switch Unmanaged<HookContext<BusyHandler>>.fromOpaque(context.unsafelyUnwrapped).takeUnretainedValue().block(Int(count)) {
			case .retry:
				return 1
			case .fail:
				return 0
			}
		}, Unmanaged.passUnretained(context).toOpaque()) == SQLITE_OK else {
			throw DatabaseError("Error setting busy handler")
		}
		busyHandler = context
	}

	/// Removes the busy handler.
	///
	/// - Throws: An error if the busy handler could not be removed.
	public func removeBusyHandler() throws {
		guard sqlite3_busy_handler(db, nil, nil) == SQLITE_OK else {
			throw DatabaseError("Error removing busy handler")
		}
		busyHandler = nil
	}

	/// Sets a busy handler that sleeps when an attempt is made to access a locked database table.
	///
	/// - Parameter milliseconds: The minimum time in milliseconds to sleep. A value of zero or less removes the busy handler.
	///
	/// - Throws: An error if the busy timeout could not be set.
	///
	/// - SeeAlso: [Set A Busy Timeout](https://www.sqlite.org/c3ref/busy_timeout.html).
	public func setBusyTimeout(milliseconds: Int) throws {
		// Values beyond Int32.max ms (about 24.8 days) mean "as long as possible"
		guard sqlite3_busy_timeout(db, Int32(clamping: milliseconds)) == SQLITE_OK else {
			throw DatabaseError("Error setting busy timeout")
		}
		// sqlite3_busy_timeout() replaces any custom busy handler
		busyHandler = nil
	}
}

// The pre-update hook is not compiled into FeistyDB by default
// because it is not one of the recommended SQLite compile-time
// options: https://www.sqlite.org/compile.html
// To enable it enable the ENABLE_PREUPDATE_HOOK package trait
#if ENABLE_PREUPDATE_HOOK

extension Database {
	/// Information on an insert, update, or delete operation in a pre-update context.
	///
	/// - SeeAlso: [The pre-update hook](https://sqlite.org/c3ref/preupdate_count.html).
	public struct PreUpdateChange {
		/// Possible types of pre-update changes with associated rowids.
		///
		/// - SeeAlso: [The pre-update hook](https://sqlite.org/c3ref/preupdate_count.html).
		public enum ChangeType: Sendable {
			/// A row was inserted.
			case insert(Int64)
			/// A row was deleted.
			case delete(Int64)
			/// A row was updated.
			case update(Int64, Int64)
		}

		/// The underlying `sqlite3 *` database.
		let db: SQLiteDatabaseConnection

		/// The type of pre-update change.
		public let changeType: ChangeType
		/// The name of the database being changed, such as `main`.
		public let schema: String
		/// The name of the table being changed.
		public let table: String

		/// The number of columns in the row that is being inserted, updated, or deleted.
		public var columnCount: Int {
			Int(sqlite3_preupdate_count(db))
		}

		/// Returns 0 if the pre-update callback was invoked as a result of a direct insert, update, or delete operation; or 1 for inserts, updates, or deletes invoked by top-level triggers; or 2 for changes resulting from triggers called by top-level triggers; and so forth.
		public var depth: Int {
			Int(sqlite3_preupdate_depth(db))
		}

		/// Returns the value for the column at `index` of the table row before it is updated.
		///
		/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
		///
		/// - Requires: `index >= 0`.
		/// - Requires: `index < self.columnCount`.
		///
		/// - Note: This is only valid for ``Database/PreUpdateChange/ChangeType/update(_:_:)`` and ``Database/PreUpdateChange/ChangeType/delete(_:)`` row change types.
		///
		/// - Parameter index: The index of the desired column.
		///
		/// - Throws: An error if `index` is out of bounds or another error occurs.
		public func oldValue(at index: Int) throws -> DatabaseValue {
			if case .insert(_) = changeType {
				throw DatabaseError("sqlite3_preupdate_old() is undefined for insertions")
			}
			guard let idx = Int32(exactly: index) else {
				throw DatabaseError("Column index \(index) out of range")
			}
			var value: SQLiteValue?
			guard sqlite3_preupdate_old(db, idx, &value) == SQLITE_OK else {
				throw SQLiteError("Unable to retrieve old value in pre-update hook", takingDescriptionFromDatabase: db)
			}
			return DatabaseValue(value.unsafelyUnwrapped)
		}

		/// Returns the value for the column at `index` of the table row after it is updated.
		///
		/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
		///
		/// - Requires: `index >= 0`.
		/// - Requires: `index < self.columnCount`.
		///
		/// - Note: This is only valid for ``Database/PreUpdateChange/ChangeType/update(_:_:)`` and ``Database/PreUpdateChange/ChangeType/insert(_:)`` row change types.
		///
		/// - Parameter index: The index of the desired column.
		///
		/// - Throws: An error if `index` is out of bounds or another error occurs.
		public func newValue(at index: Int) throws -> DatabaseValue {
			if case .delete(_) = changeType {
				throw DatabaseError("sqlite3_preupdate_new() is undefined for deletions")
			}
			guard let idx = Int32(exactly: index) else {
				throw DatabaseError("Column index \(index) out of range")
			}
			var value: SQLiteValue?
			guard sqlite3_preupdate_new(db, idx, &value) == SQLITE_OK else {
				throw SQLiteError("Unable to retrieve new value in pre-update hook", takingDescriptionFromDatabase: db)
			}
			return DatabaseValue(value.unsafelyUnwrapped)
		}
	}

	/// A hook called before a row is inserted, deleted, or updated.
	///
	/// - Parameter change: The change triggering the pre-update hook.
	///
	/// - SeeAlso: [The pre-update hook](https://sqlite.org/c3ref/preupdate_count.html).
	public typealias PreUpdateHook = (_ context: PreUpdateChange) -> Void

	/// Sets the hook called before a row is inserted, deleted, or updated.
	///
	/// - Parameter block: A closure called before a row is inserted, deleted, or updated.
	///
	/// - Important: The hook is retained by the database, so capturing the database strongly
	///   creates a reference cycle.
	///
	/// - SeeAlso: [The pre-update hook](https://sqlite.org/c3ref/preupdate_count.html).
	public func setPreUpdateHook(_ block: @escaping PreUpdateHook) {
		let context = HookContext(block)
		_ = sqlite3_preupdate_hook(db, { context, db, op, db_name, table_name, old_rowid, new_rowid in
			let context = Unmanaged<HookContext<PreUpdateHook>>.fromOpaque(context.unsafelyUnwrapped).takeUnretainedValue()

			let changeType = Database.PreUpdateChange.ChangeType(op, old_rowid, new_rowid)
			let schema = String(cString: db_name.unsafelyUnwrapped)
			let table = String(cString: table_name.unsafelyUnwrapped)

			let update = PreUpdateChange(db: db.unsafelyUnwrapped, changeType: changeType, schema: schema, table: table)
			context.block(update)
		}, Unmanaged.passUnretained(context).toOpaque())
		preUpdateHook = context
	}

	/// Removes the pre-update hook.
	public func removePreUpdateHook() {
		_ = sqlite3_preupdate_hook(db, nil, nil)
		preUpdateHook = nil
	}
}

extension Database.PreUpdateChange.ChangeType {
	/// Convenience initializer for conversion of `SQLITE_` values and associated rowids.
	///
	/// - Parameter op: The third argument to the callback function passed to `sqlite3_preupdate_hook()`.
	/// - Parameter iKey1: The sixth argument to the callback function passed to `sqlite3_preupdate_hook()`.
	/// - Parameter iKey2: The seventh argument to the callback function passed to `sqlite3_preupdate_hook()`.
	init(_ op: Int32, _ iKey1: Int64, _ iKey2: Int64) {
		switch op {
		case SQLITE_INSERT: 	self = .insert(iKey2)
		case SQLITE_DELETE: 	self = .delete(iKey1)
		case SQLITE_UPDATE: 	self = .update(iKey1, iKey2)
		default:				fatalError("Unexpected row change type \(op)")
		}
	}
}

#endif
