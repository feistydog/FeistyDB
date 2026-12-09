//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// Possible write-ahead log (WAL) checkpoint types.
	///
	/// - SeeAlso: [Write-Ahead Logging](https://www.sqlite.org/wal.html).
	public enum WALCheckpointType: Sendable {
		/// Checkpoint as many frames as possible without waiting for any database readers or writers to finish.
		case passive
		/// Blocks until there is no writer and all readers are reading from the most recent database snapshot then checkpoints all frames.
		case full
		/// Same as ``WALCheckpointType.full`` except after checkpointing it blocks until all readers are reading from the database file.
		case restart
		/// Same as ``WALCheckpointType.restart`` except it also truncates the log file prior to a successful return.
		case truncate
	}

	/// Perform a write-ahead log checkpoint on the database.
	///
	/// - Note: Checkpoints are only valid for databases using write-ahead logging (WAL) mode.
	///
	/// - Parameter type: The type of checkpoint to perform.
	/// - Parameter database: The name of the database to checkpoint, or `nil` to checkpoint all attached databases.
	///
	/// - Throws: An error if the checkpoint failed or if the database is not in WAL mode.
	///
	/// - SeeAlso: [Checkpoint a database](https://www.sqlite.org/c3ref/wal_checkpoint_v2.html).
	/// - SeeAlso: [PRAGMA wal_checkpoint](https://www.sqlite.org/pragma.html#pragma_wal_checkpoint).
	public func walCheckpoint(type: WALCheckpointType = .passive, database: String? = nil) throws {
		let mode: Int32
		switch type {
		case .passive:		mode = SQLITE_CHECKPOINT_PASSIVE
		case .full:			mode = SQLITE_CHECKPOINT_FULL
		case .restart:		mode = SQLITE_CHECKPOINT_RESTART
		case .truncate:		mode = SQLITE_CHECKPOINT_TRUNCATE
		}

		guard sqlite3_wal_checkpoint_v2(db, database, mode, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error performing WAL checkpoint", takingDescriptionFromDatabase: db)
		}
	}

	/// Configures automatic write-ahead log checkpoints.
	///
	/// SQLite enables automatic checkpoints with a threshold of 1,000 pages when a database is opened.
	///
	/// - Parameter pageCount: The number of pages in the write-ahead log that triggers a checkpoint,
	///   or a value less than or equal to `0` to disable automatic checkpoints.
	///
	/// - Throws: An error if automatic checkpoints could not be configured.
	///
	/// - Important: Automatic checkpoints are performed using the write-ahead log commit hook,
	///   so calling this method replaces any hook set with ``setWALCommitHook(_:)``.
	///
	/// - SeeAlso: [Configure an auto-checkpoint](https://www.sqlite.org/c3ref/wal_autocheckpoint.html).
	public func setWALAutocheckpoint(_ pageCount: Int) throws {
		guard sqlite3_wal_autocheckpoint(db, Int32(clamping: pageCount)) == SQLITE_OK else {
			throw SQLiteError("Error configuring WAL autocheckpoint", takingDescriptionFromDatabase: db)
		}
		// sqlite3_wal_autocheckpoint() replaces any write-ahead log commit hook
		walCommitHook = nil
	}
}
