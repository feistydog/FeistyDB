//
// SPDX-FileCopyrightText: 2020 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// An `sqlite3_blob *` object.
///
/// - SeeAlso: [A Handle To An Open BLOB](https://sqlite.org/c3ref/blob.html).
public typealias SQLiteBLOB = OpaquePointer

/// A BLOB supporting incremental I/O.
///
/// - SeeAlso: [Open A BLOB For Incremental I/O](https://sqlite.org/c3ref/blob_open.html).
public final class BLOB {
	/// The owning database.
	public let database: Database

	/// The underlying `sqlite3_blob *` object.
	let blob: SQLiteBLOB

	/// Initializes a new BLOB for incremental I/O.
	///
	/// - Note: This opens the BLOB that would be selected by `SELECT column FROM schema.table WHERE rowid = row;`.
	///
	/// - Parameter database: The owning database.
	/// - Parameter schema: The symbolic name of the database such as `main` or `temp`.
	/// - Parameter table: The name of the desired table in `schema`.
	/// - Parameter column: The name of the desired column in `table`.
	/// - Parameter row: The desired rowid.
	/// - Parameter readOnly: Whether the BLOB should be opened read-only.
	///
	/// - Throws: An error if the BLOB could not be opened.
	init(_ database: Database, schema: String, table: String, column: String, row: Int64, readOnly: Bool) throws {
		self.database = database

		var blob: SQLiteBLOB? = nil
		let rc = sqlite3_blob_open(database.db, schema, table, column, row, readOnly ? 0 : 1, &blob)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error opening BLOB for schema \"\(schema)\"", code: rc)
		}

		self.blob = blob!
	}

	deinit {
		sqlite3_blob_close(blob);
	}

	/// The length of the BLOB in bytes.
	public var length: Int {
		let bytes = sqlite3_blob_bytes(blob)
		return Int(bytes)
	}

	/// Reads bytes from a BLOB into a buffer.
	///
	/// - Requires: `length >= 0`.
	/// - Requires: `offset >= 0`.
	/// - Requires: `length + offset <= self.length`.
	///
	/// - Parameter buffer: A buffer to hold the bytes.
	/// - Parameter length: The number of bytes to read.
	/// - Parameter offset: The offset in the BLOB at which to start reading.
	///
	/// - Throws: An error if insufficient bytes are available or a read error occurs.
	public func read(_ buffer: UnsafeMutableRawPointer, length: Int, at offset: Int) throws {
		guard let n = Int32(exactly: length) else {
			throw DatabaseError("BLOB length \(length) out of range")
		}
		guard let iOffset = Int32(exactly: offset) else {
			throw DatabaseError("BLOB offset \(offset) out of range")
		}
		let rc = sqlite3_blob_read(blob, buffer, n, iOffset)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error reading \(length) bytes from BLOB at offset \(offset)", code: rc)
		}
	}

	/// Writes bytes to a BLOB from a buffer.
	///
	/// - Requires: `length >= 0`.
	/// - Requires: `offset >= 0`.
	/// - Requires: `length + offset <= self.length`.
	///
	/// - Note: This function may only modify the contents of the BLOB; it is not possible to increase the size of a BLOB.
	///
	/// - Parameter buffer: A buffer holding the bytes.
	/// - Parameter length: The number of bytes to write.
	/// - Parameter offset: The offset in the BLOB at which to start writing.
	///
	/// - Throws: An error if insufficient bytes are available, the BLOB is read-only, or a write error occurs.
	public func write(_ buffer: UnsafeRawPointer, length: Int, at offset: Int) throws {
		guard let n = Int32(exactly: length) else {
			throw DatabaseError("BLOB length \(length) out of range")
		}
		guard let iOffset = Int32(exactly: offset) else {
			throw DatabaseError("BLOB offset \(offset) out of range")
		}
		let rc = sqlite3_blob_write(blob, buffer, n, iOffset)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error writing \(length) bytes to BLOB at offset \(offset)", code: rc)
		}
	}

	/// Moves the BLOB to another row in the same database table.
	///
	/// - Parameter row: The rowid of the desired row.
	///
	/// - Throws: An error if the BLOB could not be moved to the specified row.
	public func reopen(row: Int64) throws {
		guard sqlite3_blob_reopen(blob, row) == SQLITE_OK else {
			throw SQLiteError("Error reopening BLOB for row \(row)", takingDescriptionFromDatabase: database.db)
		}
	}
}

extension Database {
	/// Opens and returns a BLOB for incremental I/O.
	///
	/// - Note: This is the BLOB that would be selected by `SELECT column FROM schema.table WHERE rowid = row;`.
	///
	/// - Parameter table: The name of the desired table in `schema`.
	/// - Parameter column: The name of the desired column in `table`.
	/// - Parameter row: The desired rowid.
	/// - Parameter schema: The symbolic name of the database such as `main` or `temp`.
	/// - Parameter readOnly: Whether the BLOB should be opened read-only.
	///
	/// - Throws: An error if the BLOB could not be created.
	///
	/// - Returns: An initialized ``BLOB`` for incremental reading and, unless `readOnly` is `true`, writing.
	public func openBLOB(table: String, column: String, row: Int64, schema: String = "main", readOnly: Bool) throws -> BLOB {
		return try BLOB(self, schema: schema, table: table, column: column, row: row, readOnly: readOnly)
	}
}
