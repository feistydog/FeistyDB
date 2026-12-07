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
		/// Same as `WALCheckpointType.full` except after checkpointing it blocks until all readers are reading from the database file.
		case restart
		/// Same as `WALCheckpointType.restart` except it also truncates the log file prior to a successful return.
		case truncate
	}

	/// Perform a write-ahead log checkpoint on the database.
	///
	/// - Note: Checkpoints are only valid for databases using write-ahead logging (WAL) mode.
	///
	/// - Parameter type: The type of checkpoint to perform.
	///
	/// - Throws: An error if the checkpoint failed or if the database is not in WAL mode.
	///
	/// - SeeAlso: [Checkpoint a database](https://www.sqlite.org/c3ref/wal_checkpoint_v2.html).
	/// - SeeAlso: [PRAGMA wal_checkpoint](https://www.sqlite.org/pragma.html#pragma_wal_checkpoint).
	public func walCheckpoint(type: WALCheckpointType = .passive) throws {
		let mode: Int32
		switch type {
		case .passive:		mode = SQLITE_CHECKPOINT_PASSIVE
		case .full:			mode = SQLITE_CHECKPOINT_FULL
		case .restart:		mode = SQLITE_CHECKPOINT_RESTART
		case .truncate:		mode = SQLITE_CHECKPOINT_TRUNCATE
		}

		guard sqlite3_wal_checkpoint_v2(db, nil, mode, nil, nil) == SQLITE_OK else {
			throw SQLiteError("Error performing WAL checkpoint", takingDescriptionFromDatabase: db)
		}
	}
}
