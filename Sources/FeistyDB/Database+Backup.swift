//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// A callback for reporting the progress of a database backup.
	///
	/// - Parameter remaining: The number of database pages left to copy.
	/// - Parameter total: The total number of database pages.
	public typealias BackupProgress = (_ remaining: Int, _ total: Int) -> Void

	/// Backs up the database to the specified URL.
	///
	/// - Parameter url: The destination for the backup.
	/// - Parameter callback: An optional closure to receive progress information.
	///
	/// - Throws: An error if the backup could not be completed.
	///
	/// - SeeAlso: [Online Backup API](https://www.sqlite.org/c3ref/backup_finish.html).
	/// - SeeAlso: [Using the SQLite Online Backup API](https://www.sqlite.org/backup.html).
	public func backup(to url: URL, progress callback: BackupProgress? = nil) throws {
		let destination = try Database(url: url)

		if let backup = sqlite3_backup_init(destination.db, "main", self.db, "main") {
			var result: Int32
			repeat {
				result = sqlite3_backup_step(backup, 5)
				callback?(Int(sqlite3_backup_remaining(backup)), Int(sqlite3_backup_pagecount(backup)))
				if result == SQLITE_OK || result == SQLITE_BUSY || result == SQLITE_LOCKED {
					sqlite3_sleep(250)
				}
			} while result == SQLITE_OK || result == SQLITE_BUSY || result == SQLITE_LOCKED

			sqlite3_backup_finish(backup)

			guard sqlite3_errcode(destination.db) == SQLITE_OK else {
				throw SQLiteError("Unable to backup database", takingDescriptionFromDatabase: destination.db)
			}
		}
	}
}
