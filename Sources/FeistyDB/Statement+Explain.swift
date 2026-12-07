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
		/// The prepares statement behaves as if its SQL text begins with `EXPLAIN`.
		case explain
		/// The prepares statement behaves as if its SQL text begins with `EXPLAIN QUERY PLAN`.
		case explainQueryPlan
	}

	/// Changes the `EXPLAIN` mode for the prepared statement.
	///
	/// - Parameter mode: The desired explain mode.
	///
	/// - Throws: An error if the statement's explain mode could not be changed.
	///
	/// - SeeAlso: [Change The EXPLAIN Setting For A Prepared Statement](https://sqlite.org/c3ref/stmt_explain.html).
	public func explain(_ mode: ExplainMode) throws {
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
		guard result == SQLITE_OK else {
			throw SQLiteError("Error setting statement explain mode", code: result)
		}
	}
}
