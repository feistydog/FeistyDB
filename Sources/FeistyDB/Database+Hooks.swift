//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// A hook called when a database transaction is committed.
	///
	/// - Returns: `true` if the commit operation is allowed to proceed, `false` otherwise.
	///
	/// - SeeAlso: [Commit And Rollback Notification Callbacks](https://www.sqlite.org/c3ref/commit_hook.html).
	public typealias CommitHook = () -> Bool

	/// Sets the hook called when a database transaction is committed.
	///
	/// - Parameter commitHook: A closure called when a transaction is committed.
	public func setCommitHook(_ block: @escaping CommitHook) {
		let context = UnsafeMutablePointer<CommitHook>.allocate(capacity: 1)
		context.initialize(to: block)

		if let old = sqlite3_commit_hook(db, { context in
			return context.unsafelyUnwrapped.assumingMemoryBound(to: CommitHook.self).pointee() ? 0 : 1
		}, context) {
			let oldContext = old.assumingMemoryBound(to: CommitHook.self)
			oldContext.deinitialize(count: 1)
			oldContext.deallocate()
		}
	}

	/// Removes the commit hook.
	public func removeCommitHook() {
		if let old = sqlite3_commit_hook(db, nil, nil) {
			let oldContext = old.assumingMemoryBound(to: CommitHook.self)
			oldContext.deinitialize(count: 1)
			oldContext.deallocate()
		}
	}

	/// A hook called when a database transaction is rolled back.
	///
	/// - SeeAlso: [Commit And Rollback Notification Callbacks](https://www.sqlite.org/c3ref/commit_hook.html).
	public typealias RollbackHook = () -> Void

	/// Sets the hook called when a database transaction is rolled back.
	///
	/// - Parameter rollbackHook: A closure called when a transaction is rolled back.
	public func setRollbackHook(_ block: @escaping RollbackHook) {
		let context = UnsafeMutablePointer<RollbackHook>.allocate(capacity: 1)
		context.initialize(to: block)

		if let old = sqlite3_rollback_hook(db, { context in
			context.unsafelyUnwrapped.assumingMemoryBound(to: RollbackHook.self).pointee()
		}, context) {
			let oldContext = old.assumingMemoryBound(to: RollbackHook.self)
			oldContext.deinitialize(count: 1)
			oldContext.deallocate()
		}
	}

	/// Removes the rollback hook.
	public func removeRollbackHook() {
		if let old = sqlite3_rollback_hook(db, nil, nil) {
			let oldContext = old.assumingMemoryBound(to: RollbackHook.self)
			oldContext.deinitialize(count: 1)
			oldContext.deallocate()
		}
	}
}

extension Database {
	/// A hook called when a database transaction is committed in write-ahead log mode.
	///
	/// - Parameter databaseName: The name of the database that was written to.
	/// - Parameter pageCount: The number of pages in the write-ahead log file.
	///
	/// - Returns: Normally `SQLITE_OK`.
	///
	/// - SeeAlso: [Write-Ahead Log Commit Hook](https://www.sqlite.org/c3ref/wal_hook.html).
	public typealias WALCommitHook = (_ databaseName: String, _ pageCount: Int) -> Int32

	/// Sets the hook called when a database transaction is committed in write-ahead log mode.
	///
	/// - Parameter commitHook: A closure called when a transaction is committed.
	public func setWALCommitHook(_ block: @escaping WALCommitHook) {
		let context = UnsafeMutablePointer<WALCommitHook>.allocate(capacity: 1)
		context.initialize(to: block)

		if let old = sqlite3_wal_hook(db, { context, db, db_name, pageCount in
			//			guard db == self.db else {
			//				fatalError("Unexpected database connection handle from sqlite3_wal_hook")
			//			}
			let database = String(cString: db_name.unsafelyUnwrapped)
			return context.unsafelyUnwrapped.assumingMemoryBound(to: WALCommitHook.self).pointee(database, Int(pageCount))
		}, context) {
			let oldContext = old.assumingMemoryBound(to: WALCommitHook.self)
			oldContext.deinitialize(count: 1)
			oldContext.deallocate()
		}
	}

	/// Removes the write-ahead log commit hook.
	public func removeWALCommitHook() {
		if let old = sqlite3_wal_hook(db, nil, nil) {
			let oldContext = old.assumingMemoryBound(to: WALCommitHook.self)
			oldContext.deinitialize(count: 1)
			oldContext.deallocate()
		}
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
	/// - Parameter database: The name of the database containing the affected row.
	/// - Parameter table: The name of the table containing the affected row.
	/// - Parameter rowid: The `rowid` of the affected row.
	///
	/// - SeeAlso: [Commit And Rollback Notification Callbacks](https://www.sqlite.org/c3ref/commit_hook.html).
	/// - SeeAlso: [Rowid Tables](https://www.sqlite.org/rowidtable.html).
	public typealias UpdateHook = (_ change: RowChangeType, _ database: String, _ table: String, _ rowid: Int64) -> Void

	/// Sets the hook called when a row is inserted, deleted, or updated in a rowid table.
	///
	/// - Parameter updateHook: A closure called when a row is inserted, deleted, or updated.
	public func setUpdateHook(_ block: @escaping UpdateHook) {
		let context = UnsafeMutablePointer<UpdateHook>.allocate(capacity: 1)
		context.initialize(to: block)

		if let old = sqlite3_update_hook(db, { context, op, db_name, table_name, rowid in
			let function_ptr = context.unsafelyUnwrapped.assumingMemoryBound(to: UpdateHook.self)

			let changeType = RowChangeType(op)
			let database = String(cString: db_name.unsafelyUnwrapped)
			let table = String(cString: table_name.unsafelyUnwrapped)

			function_ptr.pointee(changeType, database, table, rowid)
		}, context) {
			let oldContext = old.assumingMemoryBound(to: UpdateHook.self)
			oldContext.deinitialize(count: 1)
			oldContext.deallocate()
		}
	}

	/// Removes the update hook.
	public func removeUpdateHook() {
		if let old = sqlite3_update_hook(db, nil, nil) {
			let oldContext = old.assumingMemoryBound(to: UpdateHook.self)
			oldContext.deinitialize(count: 1)
			oldContext.deallocate()
		}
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
	/// A hook that may be called when an attempt is made to access a locked database table.
	///
	/// - Parameter attempts: The number of times the busy handler has been called for the same event.
	///
	/// - Returns: `true` if the attempts to access the database should stop, `false` to continue.
	///
	/// - SeeAlso: [Register A Callback To Handle SQLITE_BUSY Errors](https://www.sqlite.org/c3ref/busy_handler.html).
	public typealias BusyHandler = (_ attempts: Int) -> Bool

	/// Sets a callback that may be invoked when an attempt is made to access a locked database table.
	///
	/// - Parameter busyHandler: A closure called when an attempt is made to access a locked database table.
	///
	/// - Throws: An error if the busy handler could not be set.
	public func setBusyHandler(_ block: @escaping BusyHandler) throws {
		if busyHandler == nil {
			busyHandler = UnsafeMutablePointer<BusyHandler>.allocate(capacity: 1)
		} else {
			busyHandler?.deinitialize(count: 1)
		}

		busyHandler?.initialize(to: block)

		guard sqlite3_busy_handler(db, { context, count in
			return context.unsafelyUnwrapped.assumingMemoryBound(to: BusyHandler.self).pointee(Int(count)) ? 0 : 1
		}, busyHandler) == SQLITE_OK else {
			busyHandler?.deinitialize(count: 1)
			busyHandler?.deallocate()
			busyHandler = nil
			throw DatabaseError("Error setting busy handler")
		}
	}

	/// Removes the busy handler.
	///
	/// - Throws: An error if the busy handler could not be removed.
	public func removeBusyHandler() throws {
		defer {
			busyHandler?.deinitialize(count: 1)
			busyHandler?.deallocate()
			busyHandler = nil
		}

		guard sqlite3_busy_handler(db, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error removing busy handler", takingDescriptionFromDatabase: db)
		}
	}

	/// Sets a busy handler that sleeps when an attempt is made to access a locked database table.
	///
	/// - Parameter ms: The minimum time in milliseconds to sleep.
	///
	/// - Throws: An error if the busy timeout could not be set.
	///
	/// - SeeAlso: [Set A Busy Timeout](https://www.sqlite.org/c3ref/busy_timeout.html).
	public func setBusyTimeout(_ ms: Int) throws {
		defer {
			busyHandler?.deinitialize(count: 1)
			busyHandler?.deallocate()
			busyHandler = nil
		}

		// Values beyond Int32.max ms (about 24.8 days) mean "as long as possible"
		guard sqlite3_busy_timeout(db, Int32(clamping: ms)) == SQLITE_OK else {
			throw DatabaseError("Error setting busy timeout")
		}
	}
}

// The pre-update hook is not compiled into FeistyDB by default
// because it is not one of the recommended SQLite compile-time
// options: https://www.sqlite.org/compile.html
// To enable it uncomment the appropriate lines in Package.swift
#if SQLITE_ENABLE_PREUPDATE_HOOK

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
		/// The name of the database being changed.
		public let database: String
		/// The name of the table being changed.
		public let table: String

		/// Returns the number of columns in the row that is being inserted, updated, or deleted.
		public var count: Int {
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
		/// - Requires: `index < self.count`.
		///
		/// - Note: This is only valid for `.update` and `.delete` row change types.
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
		/// - Requires: `index < self.count`.
		///
		/// - Note: This is only valid for `.update` and `.insert` row change types.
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
	/// - SeeAlso: [The pre-update hook](https://sqlite.org/c3ref/preupdate_count.html).
	public func setPreUpdateHook(_ block: @escaping PreUpdateHook) {
		let context = UnsafeMutablePointer<PreUpdateHook>.allocate(capacity: 1)
		context.initialize(to: block)

		if let old = sqlite3_preupdate_hook(db, { context, db, op, db_name, table_name, old_rowid, new_rowid in
			let function_ptr = context.unsafelyUnwrapped.assumingMemoryBound(to: PreUpdateHook.self)

			let changeType = Database.PreUpdateChange.ChangeType(op, old_rowid, new_rowid)
			let database = String(cString: db_name.unsafelyUnwrapped)
			let table = String(cString: table_name.unsafelyUnwrapped)

			let update = PreUpdateChange(db: db.unsafelyUnwrapped, changeType: changeType, database: database, table: table)
			function_ptr.pointee(update)
		}, context) {
			let oldContext = old.assumingMemoryBound(to: PreUpdateHook.self)
			oldContext.deinitialize(count: 1)
			oldContext.deallocate()
		}
	}

	/// Removes the pre-update hook.
	public func removePreUpdateHook() {
		if let old = sqlite3_preupdate_hook(db, nil, nil) {
			let oldContext = old.assumingMemoryBound(to: PreUpdateHook.self)
			oldContext.deinitialize(count: 1)
			oldContext.deallocate()
		}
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
