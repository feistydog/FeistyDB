//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

#if ENABLE_COLUMN_METADATA

extension Statement {
	/// Returns the name of the database schema that is the source of the result column at `index`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a result row has index 0.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Throws: An error if `index` is out of bounds, if `index` refers to an expression or subquery, or an out-of-memory error occurs.
	///
	/// - Returns: The original unaliased name of the database schema that is the source of the result column for the specified index.
	///
	/// - SeeAlso: [Source Of Data In A Query Result](https://www.sqlite.org/c3ref/column_database_name.html).
	public func schemaName(ofColumn index: Int) throws -> String {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Column index \(index) out of range")
		}
		guard let schemaName = sqlite3_column_database_name(stmt, idx) else {
			throw DatabaseError("Column index \(index) is out of bounds or not a column value")
		}
		return String(cString: schemaName)
	}

	/// Returns the name of the table that is the source of the result column at `index`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a result row has index 0.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Throws: An error if `index` is out of bounds, if `index` refers to an expression or subquery, or an out-of-memory error occurs.
	///
	/// - Returns: The original unaliased name of the table that is the source of the result column for the specified index.
	public func tableName(ofColumn index: Int) throws -> String {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Column index \(index) out of range")
		}
		guard let tableName = sqlite3_column_table_name(stmt, idx) else {
			throw DatabaseError("Column index \(index) is out of bounds or not a column value")
		}
		return String(cString: tableName)
	}

	/// Returns the name of the table column that is the source of the result column at `index`.
	///
	/// - Note: Column indexes are 0-based. The leftmost column in a result row has index 0.
	///
	/// - Parameter index: The index of the desired column.
	///
	/// - Throws: An error if `index` is out of bounds, if `index` refers to an expression or subquery, or an out-of-memory error occurs.
	///
	/// - Returns: The original unaliased name of the table column that is the source of the result column for the specified index.
	public func originName(ofColumn index: Int) throws -> String {
		guard let idx = Int32(exactly: index) else {
			throw DatabaseError("Column index \(index) out of range")
		}
		guard let originName = sqlite3_column_origin_name(stmt, idx) else {
			throw DatabaseError("Column index \(index) is out of bounds or not a column value")
		}
		return String(cString: originName)
	}
}

#endif
