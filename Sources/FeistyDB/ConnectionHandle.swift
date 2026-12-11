//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// A class owning an `sqlite3 *` database connection handle.
///
/// A `Database` and each of its statements hold a strong reference to the connection, so the
/// connection is closed after the database and all of its statements are deallocated.
///
/// Statements don't hold a strong reference to their database, so a database isn't kept alive
/// by the prepared statements it caches.
final class ConnectionHandle {
	/// The `sqlite3 *` database connection handle.
	let db: SQLiteDatabaseConnection

	/// Creates a connection handle that takes ownership of `db`.
	///
	/// - Parameter db: An `sqlite3 *` database connection handle.
	init(_ db: SQLiteDatabaseConnection) {
		self.db = db
	}

	deinit {
		// sqlite3_close_v2() defers closing until any remaining SQLite objects, such as
		// statements prepared directly on a handle passed to `init(rawSQLiteDatabase:)`,
		// are finalized, instead of failing and leaving the connection open
		sqlite3_close_v2(db)
	}
}
