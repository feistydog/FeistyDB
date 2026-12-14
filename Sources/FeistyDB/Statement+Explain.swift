//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Statement {
	/// Possible prepared statement explain modes.
	public enum ExplainMode {
		/// The prepared statement behaves as normal.
		case normal
		/// The prepared statement behaves as if its SQL text begins with `EXPLAIN`.
		case explain
		/// The prepared statement behaves as if its SQL text begins with `EXPLAIN QUERY PLAN`.
		case explainQueryPlan
	}

	/// The statement's current explain mode.
	///
	/// - SeeAlso: [Query The EXPLAIN Setting For A Prepared Statement](https://sqlite.org/c3ref/stmt_isexplain.html).
	public var explainMode: ExplainMode {
		let mode = sqlite3_stmt_isexplain(stmt)
		switch mode {
		case 0:
			return .normal
		case 1:
			return .explain
		case 2:
			return .explainQueryPlan
		default:
			preconditionFailure("Unknown explain mode \(mode)")
		}
	}

	/// Changes the `EXPLAIN` mode for the prepared statement.
	///
	/// Changing the explain mode changes the statement's result columns, including ``columnCount``.
	///
	/// - Note: The statement must not be in the middle of execution; call ``reset()`` first if it has been stepped.
	///
	/// - Parameter mode: The desired explain mode.
	///
	/// - Throws: An error if the statement's explain mode could not be changed.
	///
	/// - SeeAlso: [Change The EXPLAIN Setting For A Prepared Statement](https://sqlite.org/c3ref/stmt_explain.html).
	public func setExplainMode(_ mode: ExplainMode) throws {
		let eMode: Int32
		switch mode {
		case .normal:
			eMode = 0
		case .explain:
			eMode = 1
		case .explainQueryPlan:
			eMode = 2
		}
		let result = sqlite3_stmt_explain(stmt, eMode)
		// The result columns may have changed even if an error occurred
		cachedColumnNamesAndIndexes = nil
		guard result == SQLITE_OK else {
			throw SQLiteError("Error setting statement explain mode", code: result)
		}
	}
}
