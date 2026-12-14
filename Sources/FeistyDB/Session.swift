//
// SPDX-FileCopyrightText: 2020 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

// The session extension is not compiled into FeistyDB by default
// because it is not one of the recommended SQLite compile-time
// options: https://www.sqlite.org/compile.html
// To enable it enable the ENABLE_SESSION package trait
#if ENABLE_SESSION

/// An `sqlite3_session *` object.
///
/// - SeeAlso: [The Session Extension](https://www.sqlite.org/sessionintro.html).
/// - SeeAlso: [Introduction](https://www.sqlite.org/session/intro.html).
public typealias SQLiteSession = OpaquePointer

/// A mechanism for recording changes to some or all tables in a database.
///
/// - SeeAlso: [The Session Extension](https://www.sqlite.org/sessionintro.html).
/// - SeeAlso: [Introduction](https://www.sqlite.org/session/intro.html).
public final class Session {
	/// The owning database.
	public let database: Database

	/// The underlying `sqlite3_session *` object.
	let session: SQLiteSession

	/// Initializes a new session for `schema` on `database`.
	///
	/// No tables are tracked until they are attached using ``attach(_:)`` or ``attachAll()``.
	///
	/// - Parameter database: The owning database.
	/// - Parameter schema: The database schema to track.
	///
	/// - Throws: An error if the session could not be created.
	///
	/// - SeeAlso: [Create A New Session Object](https://www.sqlite.org/session/sqlite3session_create.html).
	public init(database: Database, schema: String = "main") throws {
		self.database = database

		var session: SQLiteSession? = nil
		let rc = sqlite3session_create(database.db, schema, &session)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error creating database session for schema \"\(schema)\"", code: rc)
		}

		self.session = session!
	}

	deinit {
		sqlite3session_delete(session)
	}

	/// Whether changes recorded by the session are flagged as indirect.
	///
	/// - SeeAlso: [Set Or Clear the Indirect Change Flag](https://www.sqlite.org/session/sqlite3session_indirect.html).
	public var isIndirect: Bool {
		get {
			sqlite3session_indirect(session, -1) != 0
		}
		set {
			_ = sqlite3session_indirect(session, newValue ? 1 : 0)
		}
	}

	/// Returns `true` if the session contains no changes.
	///
	/// - SeeAlso: [Test if a changeset has recorded any changes](https://www.sqlite.org/session/sqlite3session_isempty.html).
	public var isEmpty: Bool {
		sqlite3session_isempty(session) != 0
	}

	/// Returns the total amount of heap memory in bytes currently used by the session.
	///
	/// - SeeAlso: [Query for the amount of heap memory used by a session object](https://www.sqlite.org/session/sqlite3session_memory_used.html).
	public var memoryUsed: Int {
		Int(sqlite3session_memory_used(session))
	}

	/// Attaches a table to the session.
	///
	/// - Parameter table: The name of the table to attach.
	///
	/// - Throws: An error if the table could not be attached to the session.
	///
	/// - SeeAlso: [Attach A Table To A Session Object](https://www.sqlite.org/session/sqlite3session_attach.html).
	public func attach(_ table: String) throws {
		let rc = sqlite3session_attach(session, table)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error attaching table \"\(table)\" to database session", code: rc)
		}
	}

	/// Attaches all tables to the session.
	///
	/// - Throws: An error if the tables could not be attached to the session.
	///
	/// - SeeAlso: [Attach A Table To A Session Object](https://www.sqlite.org/session/sqlite3session_attach.html).
	public func attachAll() throws {
		let rc = sqlite3session_attach(session, nil)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error attaching all tables to database session", code: rc)
		}
	}

	/// Creates and returns a changeset containing the changes recorded by the session.
	///
	/// - Throws: An error if the changeset could not be created.
	///
	/// - SeeAlso: [Generate A Changeset From A Session Object](https://www.sqlite.org/session/sqlite3session_changeset.html).
	public func changeset() throws -> Changeset {
		var changeset: SQLiteChangeset? = nil
		var size: Int32 = 0
		defer {
			sqlite3_free(changeset)
		}

		let rc = sqlite3session_changeset(session, &size, &changeset)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error creating changeset for database session", code: rc)
		}

		// Tables with no PK return 0 for size and NULL for changeset
		let data = size > 0 ? Data(bytes: changeset!, count: Int(size)) : Data()
		return Changeset(data: data)
	}
}

/// A changeset object.
typealias SQLiteChangeset = UnsafeMutableRawPointer

/// A changeset.
///
/// - SeeAlso: [Generate A Changeset From A Session Object](https://www.sqlite.org/session/sqlite3session_changeset.html).
public struct Changeset: Sendable {
	/// The raw changeset data.
	public let data: Data

	/// Creates a changeset from raw changeset data, such as the ``data`` of a saved changeset.
	///
	/// The data is not validated until the changeset is used.
	///
	/// - Parameter data: The raw changeset data.
	public init(data: Data) {
		self.data = data
	}

	/// Returns an inverted version of `self`.
	///
	/// - Throws: An error if the changeset could not be inverted.
	///
	/// - SeeAlso: [Invert A Changeset](https://www.sqlite.org/session/sqlite3changeset_invert.html).
	public func inverted() throws -> Changeset {
		var changeset: SQLiteChangeset? = nil
		var size: Int32 = 0
		defer {
			sqlite3_free(changeset)
		}

		guard let byteCount = Int32(exactly: data.count) else {
			throw DatabaseError("Changeset of \(data.count) bytes exceeds the maximum supported size")
		}
		let rc = data.withUnsafeBytes { buf in
			sqlite3changeset_invert(byteCount, buf.baseAddress, &size, &changeset)
		}
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error inverting changeset", code: rc)
		}

		let inverted_data = size > 0 ? Data(bytes: changeset!, count: Int(size)) : Data()
		return Changeset(data: inverted_data)
	}

	/// Appends the changes in `other` to self.
	///
	/// - Parameter other: A changset containing the changes to append.
	///
	/// - Throws: An error if the changeset could not be appended.
	///
	/// - SeeAlso: [Concatenate Two Changeset Objects](https://www.sqlite.org/session/sqlite3changeset_concat.html).
	public func appending(_ other: Changeset) throws -> Changeset {
		var changeset: SQLiteChangeset? = nil
		var size: Int32 = 0
		defer {
			sqlite3_free(changeset)
		}

		guard let byteCount = Int32(exactly: data.count) else {
			throw DatabaseError("Changeset of \(data.count) bytes exceeds the maximum supported size")
		}
		let otherData = other.data
		guard let otherByteCount = Int32(exactly: otherData.count) else {
			throw DatabaseError("Changeset of \(otherData.count) bytes exceeds the maximum supported size")
		}
		let rc = data.withUnsafeBytes { buf -> Int32 in
			let ptr = UnsafeMutableRawPointer(mutating: buf.baseAddress)
			return otherData.withUnsafeBytes { other_buf in
				let other_ptr = UnsafeMutableRawPointer(mutating: other_buf.baseAddress)
				return sqlite3changeset_concat(byteCount, ptr, otherByteCount, other_ptr, &size, &changeset)
			}
		}
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error appending changeset", code: rc)
		}

		let concat_data = size > 0 ? Data(bytes: changeset!, count: Int(size)) : Data()
		return Changeset(data: concat_data)
	}

	/// Invokes `block` with each operation in the changeset.
	///
	/// - Parameter block: A closure applied to each changeset operation.
	/// - Parameter operation: A changeset operation.
	///
	/// - Throws: Any error thrown in `block` or an error if the iteratation did not successfully run to completion.
	public func operations(options: ChangesetIterator.Options = [], _ block: ((_ operation: ChangesetOperation) throws -> ())) throws {
		let iterator = try ChangesetIterator(self, options: options)
		var operation = try iterator.nextOperation()
		while operation != nil {
			try block(operation!)
			operation = try iterator.nextOperation()
		}
	}
}

/// A changeset iterator object.
public typealias SQLiteChangesetIterator = OpaquePointer

/// An operation in a changeset.
public struct ChangesetOperation {
	/// The raw iterator.
	let iterator: SQLiteChangesetIterator
	/// Whether this operation contains conflicting value information.
	let isConflict: Bool

	init(_ iterator: SQLiteChangesetIterator, _ isConflict: Bool = false) throws {
		var table_name: UnsafePointer<CChar>? = nil
		var cols: Int32 = 0
		var op: Int32 = 0
		var indirect: Int32 = 0
		let rc = sqlite3changeset_op(iterator, &table_name, &cols, &op, &indirect)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error obtaining current changeset operation", code: rc)
		}

		self.iterator = iterator
		self.isConflict = isConflict
		self.table = String(cString: table_name.unsafelyUnwrapped)
		self.columnCount = Int(cols)
		self.changeType = Database.RowChangeType(op)
		self.isIndirect = indirect != 0
	}

	/// The name of the table.
	public let table: String
	/// The number of columns in `table`.
	public let columnCount: Int
	/// The type of change made to the row.
	public let changeType: Database.RowChangeType
	/// Whether the change is indirect.
	public let isIndirect: Bool

	/// Returns the old value for the column at `index` in the current change.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Requires: `index >= 0`.
	/// - Requires: `index < self.count`.
	///
	/// - Note: This is only valid for ``Database/RowChangeType/update`` and ``Database/RowChangeType/delete`` row change types.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Returns: The old value for column `index`.
	///
	/// - Throws: An error if `index` is out of bounds or another error occurs.
	public func oldValue(at index: Int) throws -> DatabaseValue {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Column index \(index) out of range")
		}
		var value: SQLiteValue?
		let rc = sqlite3changeset_old(iterator, idx, &value)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Unable to retrieve old value for change", code: rc)
		}
		return DatabaseValue(value.unsafelyUnwrapped)
	}

	/// Returns the new value for the column at `index` in the current change.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Requires: `index >= 0`.
	/// - Requires: `index < self.count`.
	///
	/// - Note: This is only valid for ``Database/RowChangeType/update`` and ``Database/RowChangeType/insert`` row change types.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Returns: The new value for column `index`.
	///
	/// - Throws: An error if `index` is out of bounds or another error occurs.
	public func newValue(at index: Int) throws -> DatabaseValue {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Column index \(index) out of range")
		}
		var value: SQLiteValue?
		let rc = sqlite3changeset_new(iterator, idx, &value)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Unable to retrieve new value for change", code: rc)
		}
		return DatabaseValue(value.unsafelyUnwrapped)
	}

	/// Returns the conflicting value for the column at `index` in the current change.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a row has index 0.
	///
	/// - Requires: `index >= 0`.
	/// - Requires: `index < self.count`.
	///
	/// - Note: Unless invoked from an object passed to a conflict handler `nil` is returned.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Returns: The conflicting value for column `index` or `nil` if no conflict.
	///
	/// - Throws: An error if `index` is out of bounds or another error occurs.
	public func conflictingValue(at index: Int) throws -> DatabaseValue? {
		guard isConflict else {
			return nil
		}

		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Column index \(index) out of range")
		}
		var value: SQLiteValue?
		let rc = sqlite3changeset_conflict(iterator, idx, &value)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Unable to retrieve conflicting value for change", code: rc)
		}
		return DatabaseValue(value.unsafelyUnwrapped)
	}

	/// Returns the primary key definition of a table.
	///
	/// - Returns: An array corresponding to the table columns where `true` indicates if that column is part of the table's primary key.
	///
	/// - Throws: An error if the changeset operation is invalid.
	///
	/// - SeeAlso: [Obtain The Primary Key Definition Of A Table](https://www.sqlite.org/session/sqlite3changeset_pk.html).
	public func primaryKey() throws -> [Bool] {
		var pk: UnsafeMutablePointer<UInt8>? = nil
		var cols: Int32 = 0
		let rc = sqlite3changeset_pk(iterator, &pk, &cols)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Unable to retrieve primary key for change", code: rc)
		}
		var result: [Bool] = []
		for i in 0..<Int(cols) {
			result.append(pk.unsafelyUnwrapped[i] != 0)
		}
		return result
	}
}

/// An iterator over a changeset.
public final class ChangesetIterator {
	/// Flags affecting changeset iteration.
	///
	/// - SeeAlso: [Flags for sqlite3changeset_start_v2](https://www.sqlite.org/session/c_changesetstart_invert.html).
	public struct Options: OptionSet, Sendable {
		public let rawValue: Int32

		public init(rawValue: Int32) {
			self.rawValue = rawValue
		}

		/// Invert the changeset while iterating through it.
		public static let invert = Options(rawValue: SQLITE_CHANGESETSTART_INVERT)
	}

	/// The underlying iterator.
	var iterator: SQLiteChangesetIterator

	/// A copy of the changeset data, which SQLite reads until the iterator is finalized.
	let bytes: UnsafeMutableRawPointer

	/// Creates an iterator over the operations in `changeset`.
	///
	/// - Parameter changeset: The changeset to iterate.
	/// - Parameter options: Options affecting the iteration.
	///
	/// - Throws: An error if the iteration could not be started.
	///
	/// - SeeAlso: [Create An Iterator To Traverse A Changeset](https://www.sqlite.org/session/sqlite3changeset_start.html).
	public init(_ changeset: Changeset, options: Options = []) throws {
		let data = changeset.data
		guard let byteCount = Int32(exactly: data.count) else {
			throw DatabaseError("Changeset of \(data.count) bytes exceeds the maximum supported size")
		}

		// SQLite reads the changeset in place until the iterator is finalized, so it needs
		// storage that outlives this initializer
		let bytes = UnsafeMutableRawPointer.allocate(byteCount: data.count, alignment: 1)
		data.copyBytes(to: bytes.assumingMemoryBound(to: UInt8.self), count: data.count)

		var newIterator: SQLiteChangesetIterator?
		let rc = sqlite3changeset_start_v2(&newIterator, byteCount, bytes, options.rawValue)
		// SQLite doesn't return an iterator on failure
		guard rc == SQLITE_OK, let iterator = newIterator else {
			bytes.deallocate()
			throw SQLiteError("Error starting changeset iteration", code: rc)
		}

		self.iterator = iterator
		self.bytes = bytes
	}

	deinit {
		sqlite3changeset_finalize(iterator)
		bytes.deallocate()
	}

	/// Advances the iterator and returns the next changeset operation or `nil` if none.
	///
	/// - SeeAlso: [Obtain The Current Operation From A Changeset Iterator](https://www.sqlite.org/session/sqlite3changeset_op.html).
	public func nextOperation() throws -> ChangesetOperation? {
		let rc = sqlite3changeset_next(iterator)
		switch rc {
		case SQLITE_ROW:
			return try ChangesetOperation(iterator)
		case SQLITE_DONE:
			return nil
		default:
			throw SQLiteError("Error advancing changeset iterator", code: rc)
		}
	}
}

extension ChangesetIterator: IteratorProtocol {
	/// Returns the next changeset operation or `nil` if none.
	///
	/// Because the iterator discards errors, the preferred way of accessing changeset operations
	/// is via ``nextOperation()`` or ``Changeset/operations(options:_:)``.
	///
	/// - Returns: The next changeset operation.
	public func next() -> ChangesetOperation? {
		return try? nextOperation()
	}
}

/// A changegroup object.
public typealias SQLiteChangegroup = OpaquePointer

/// A mechanism for grouping changesets.
///
/// - SeeAlso: [Create A New Changegroup Object](https://www.sqlite.org/session/sqlite3changegroup_new.html).
public final class Changegroup {
	/// The underlying `sqlite3_changegroup *` object.
	let changegroup: SQLiteChangegroup

	/// Initializes a new changegroup.
	///
	/// - Throws: An error if the changegroup could not be created.
	public init() throws {
		var changegroup: SQLiteChangegroup? = nil
		let rc = sqlite3changegroup_new(&changegroup)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error creating changegroup", code: rc)
		}

		self.changegroup = changegroup!
	}

	deinit {
		sqlite3changegroup_delete(changegroup)
	}

	/// Adds the changes in `changeset` to `self`.
	///
	/// - Parameter changeset: A changset containing the changes to add.
	///
	/// - Throws: An error if the changeset could not be added.
	///
	/// - SeeAlso: [Add A Changeset To A Changegroup](https://www.sqlite.org/session/sqlite3changegroup_add.html).
	public func add(_ changeset: Changeset) throws {
		let data = changeset.data
		guard let byteCount = Int32(exactly: data.count) else {
			throw DatabaseError("Changeset of \(data.count) bytes exceeds the maximum supported size")
		}
		let rc = data.withUnsafeBytes { buf -> Int32 in
			let ptr = UnsafeMutableRawPointer(mutating: buf.baseAddress)
			return sqlite3changegroup_add(changegroup, byteCount, ptr)
		}
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error adding changeset to changegroup", code: rc)
		}
	}

	/// Creates and returns a changeset containing the changes in `self`.
	///
	/// - Throws: An error if the changeset could not be created.
	///
	/// - SeeAlso: [Obtain A Composite Changeset From A Changegroup](https://www.sqlite.org/session/sqlite3changegroup_output.html).
	public func changeset() throws -> Changeset {
		var changeset: SQLiteChangeset? = nil
		var size: Int32 = 0
		defer {
			sqlite3_free(changeset)
		}

		let rc = sqlite3changegroup_output(changegroup, &size, &changeset)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error creating changeset for changegroup", code: rc)
		}

		let data = size > 0 ? Data(bytes: changeset!, count: Int(size)) : Data()
		return Changeset(data: data)
	}
}

/// A rebaser object.
typealias SQLiteRebaser = UnsafeMutableRawPointer

/// A rebaser.
struct Rebaser {
	/// The raw rebaser data.
	public let data: Data
}

/// A closure specifying whether `table` should be included when applying a changeset.
///
/// - Parameter table: The name of the table to test for inclusion.
///
/// - Returns: `true` if `table` should be included in the operation, `false` otherwise.
public typealias ChangesetTableFilter = (_ table: String) -> Bool

/// Possible resolutions returned by a changeset conflict handler.
///
/// - SeeAlso: [Constants Returned By The Conflict Handler](https://www.sqlite.org/session/c_changeset_abort.html).
public enum ChangesetConflictResolution {
	/// The change that caused the conflict is not applied.
	case omit
	/// The conflicting row is replaced.
	case replace
	/// Any changes applied are rolled back and the changeset application is aborted.
	case abort
}

/// Possible conflicts passed to a changeset conflict handler.
///
/// - SeeAlso: [Constants Passed To The Conflict Handler](https://www.sqlite.org/session/c_changeset_conflict.html).
public enum ChangesetConflict {
	/// One or more primary key fields do not contain the expected "before" data.
	case data(ChangesetOperation)
	/// The required primary key field was not found in the database.
	case notFound(ChangesetOperation)
	/// The operation would result in duplicate primary key values.
	case conflict(ChangesetOperation)
	/// A constraint violation occurred.
	case constraint
	/// The database is left in a state containing foreign key violations.
	case foreignKey(Int)
}

/// A changeset conflict handler.
///
/// - Parameter conflict: A conflict that occurred during changeset application.
///
/// - Returns: The action that should be taken to resolve the conflict.
public typealias ChangesetConflictHandler = (_ conflict: ChangesetConflict) -> ChangesetConflictResolution

/// Flags affecting application of changesets.
///
/// - SeeAlso: [Flags for sqlite3changeset_apply_v2](https://www.sqlite.org/session/c_changesetapply_invert.html).
public struct ChangesetApplyOptions: OptionSet, Sendable {
	public let rawValue: Int32

	public init(rawValue: Int32) {
		self.rawValue = rawValue
	}

	/// Do not wrap changeset application in a `SAVEPOINT`.
	public static let noSavepoint = ChangesetApplyOptions(rawValue: SQLITE_CHANGESETAPPLY_NOSAVEPOINT)
	/// Invert the changeset before applying it.
	public static let invert = ChangesetApplyOptions(rawValue: SQLITE_CHANGESETAPPLY_INVERT)
}

extension Database {
	/// Applies a changeset to the database.
	///
	/// - Parameter changeset: The changeset to apply.
	/// - Parameter options: Options affecting how the changeset is applied.
	/// - Parameter isIncluded: An optional closure returning `true` if changes to the named table should be applied. If `nil`, all tables will be included.
	/// - Parameter onConflict: A closure indicating how conflicts should be handled.
	///
	/// - Throws: An error if the changeset could not be applied.
	///
	/// - SeeAlso: [Apply A Changeset To A Database](https://www.sqlite.org/session/sqlite3changeset_apply.html).
	public func apply(_ changeset: Changeset, options: ChangesetApplyOptions = [], isIncluded: ChangesetTableFilter? = nil, onConflict: @escaping ChangesetConflictHandler) throws {
		var rebaser: SQLiteRebaser? = nil
		var size: Int32 = 0

		struct ChangesetApplyContext {
			let isIncluded: ChangesetTableFilter?
			let onConflict: ChangesetConflictHandler
		}

		let context = ChangesetApplyContext(isIncluded: isIncluded, onConflict: onConflict)
		let context_ptr = UnsafeMutablePointer<ChangesetApplyContext>.allocate(capacity: 1)
		context_ptr.initialize(to: context)
		defer {
			context_ptr.deinitialize(count: 1)
			context_ptr.deallocate()
		}

		let data = changeset.data
		guard let byteCount = Int32(exactly: data.count) else {
			throw DatabaseError("Changeset of \(data.count) bytes exceeds the maximum supported size")
		}
		let rc = data.withUnsafeBytes { buf -> Int32 in
			let ptr = UnsafeMutableRawPointer(mutating: buf.baseAddress)
			return sqlite3changeset_apply_v2(db, byteCount, ptr, { (context, table_name) -> Int32 in
				let context_ptr = context.unsafelyUnwrapped.assumingMemoryBound(to: ChangesetApplyContext.self)

				guard let isIncluded = context_ptr.pointee.isIncluded else {
					return 1
				}

				let table = String(cString: table_name.unsafelyUnwrapped)
				return isIncluded(table) ? 1 : 0
			}, { (context, raw_conflict, iter) -> Int32 in
				let context_ptr = context.unsafelyUnwrapped.assumingMemoryBound(to: ChangesetApplyContext.self)
				let onConflict = context_ptr.pointee.onConflict

				let conflict: ChangesetConflict
				do {
					switch raw_conflict {
					case SQLITE_CHANGESET_DATA:
						let operation = try ChangesetOperation(iter.unsafelyUnwrapped, true)
						conflict = .data(operation)
					case SQLITE_CHANGESET_NOTFOUND:
						let operation = try ChangesetOperation(iter.unsafelyUnwrapped)
						conflict = .notFound(operation)
					case SQLITE_CHANGESET_CONFLICT:
						let operation = try ChangesetOperation(iter.unsafelyUnwrapped, true)
						conflict = .conflict(operation)
					case SQLITE_CHANGESET_CONSTRAINT:
						conflict = .constraint
					case SQLITE_CHANGESET_FOREIGN_KEY:
						var fk_conflicts: Int32 = 0
						guard sqlite3changeset_fk_conflicts(iter.unsafelyUnwrapped, &fk_conflicts) == SQLITE_OK else {
							return SQLITE_CHANGESET_ABORT
						}
						conflict = .foreignKey(Int(fk_conflicts))
					default:
						preconditionFailure("Unknown conflict type \(raw_conflict)")
					}
				} catch {
					return SQLITE_CHANGESET_ABORT
				}

				let result = onConflict(conflict)
				return result.rawValue
			}, context_ptr, &rebaser, &size, options.rawValue)
		}
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error applying changeset", code: rc)
		}

		// Rebaser is experimental
		if rebaser != nil {
			let rebaserData = size > 0 ? Data(bytes: rebaser!, count: Int(size)) : Data()
			/*return */_ = Rebaser(data: rebaserData)
		}
	}
}

extension ChangesetConflictResolution: RawRepresentable {
	public init?(rawValue: Int32) {
		switch rawValue {
		case SQLITE_CHANGESET_OMIT: 	self = .omit
		case SQLITE_CHANGESET_REPLACE: 	self = .replace
		case SQLITE_CHANGESET_ABORT: 	self = .abort
		default:						return nil
		}
	}

	public var rawValue: Int32 {
		switch self {
		case .omit: 		return SQLITE_CHANGESET_OMIT
		case .replace: 		return SQLITE_CHANGESET_REPLACE
		case .abort: 		return SQLITE_CHANGESET_ABORT
		}
	}
}

#endif
