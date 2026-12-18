//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// Adds extensions to the database connection.
	///
	/// The extensions' functions and virtual tables are added to this database connection only.
	/// To add extensions to all future database connections use ``SQLite/registerExtensions(_:)``.
	///
	/// The extensions are linked with FeistyDB, so adding them doesn't require
	/// ``extensionLoadingIsEnabled``, which controls loading extensions from shared libraries.
	///
	/// ```swift
	/// let db = try Database()
	/// try db.addExtensions([.uuid, .sha3])
	/// let uuid: String = try db.prepare(sql: "SELECT uuid();").scalar()
	/// ```
	///
	/// - Parameter extensions: The extensions to add.
	///
	/// - Throws: An error if an extension could not be added.
	public func addExtensions(_ extensions: SQLite.Extensions) throws {
		for registration in SQLite.Extensions.registrations where extensions.contains(registration.option) {
			guard registration.add(db) == SQLITE_OK else {
				throw SQLiteError("Error adding \(registration.name) extension", takingDescriptionFromDatabase: db)
			}
		}
	}
}
