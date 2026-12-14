//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// Available per-connection database limit parameters.
	///
	/// - SeeAlso: [Run-Time Limit Categories](https://www.sqlite.org/c3ref/c_limit_attached.html).
	public enum LimitParameter {
		/// The maximum size of any string or BLOB or table row, in bytes.
		case length
		/// The maximum length of an SQL statement, in bytes.
		case sqlLength
		/// The maximum number of columns in a table definition or in the result set of a `SELECT` or the maximum number of columns in an index or in an `ORDER BY` or `GROUP BY` clause.
		case column
		/// The maximum depth of the parse tree on any expression.
		case exprDepth
		/// The maximum number of terms in a compound SELECT statement.
		case compoundSelect
		/// The maximum number of instructions in a virtual machine program used to implement an SQL statement.
		/// If `sqlite3_prepare_v2()` or the equivalent tries to allocate space for more than this many opcodes in a single prepared statement, an `SQLITE_NOMEM` error is returned.
		case vdbeOp
		/// The maximum number of arguments on a function.
		case functionArg
		/// The maximum number of attached databases.
		case attached
		/// The maximum length of the pattern argument to the LIKE or GLOB operators.
		case likePatternLength
		/// The maximum index number of any parameter in an SQL statement.
		case variableNumber
		/// The maximum depth of recursion for triggers.
		case triggerDepth
		/// The maximum number of auxiliary worker threads that a single prepared statement may start.
		case workerThreads
		/// The maximum depth of the LALR(1) parser stack used to analyze input SQL statements.
		/// The parser always has room for a stack of at least 50 entries, so a limit smaller than that is not enforced and acts like a limit of 50.
		case parserDepth
		/// The maximum number of objects (tables, indexes, triggers, and views) defined by the database schema.
		case schema
		/// The maximum number of SQL statements that can be contained within a single trigger.
		case triggerSteps
		/// The maximum number of common table expressions (CTEs) allowed in a single SQL statement.
		/// This limit is used to limit possible exponential growth in the number of cursors required for nested joins of CTEs.
		/// The limit is an absolute upper bound, and SQLite may refuse to compile a statement if the number of CTEs simply approaches this limit.
		/// Set this limit to 0 to disable the restriction.
		case ctes
	}

	/// Returns the current limit for `parameter`.
	///
	/// - Parameter parameter: The desired limit category.
	///
	/// - Returns: The current value of the limit.
	///
	/// - SeeAlso: [Run-time Limits](https://www.sqlite.org/c3ref/limit.html).
	public func limit(of parameter: LimitParameter) -> Int {
		Int(sqlite3_limit(db, parameter.sqliteLimit, -1))
	}

	/// Sets a new limit for `parameter` and returns the previous limit.
	///
	/// SQLite may lower `value` to its compile-time upper bound for `parameter`.
	///
	/// - Parameter parameter: The desired limit category.
	/// - Parameter value: The new limit value.
	///
	/// - Throws: An error if `value` is negative.
	///
	/// - Returns: The previous value of the limit.
	///
	/// - SeeAlso: [Run-time Limits](https://www.sqlite.org/c3ref/limit.html).
	@discardableResult
	public func setLimit(_ parameter: LimitParameter, to value: Int) throws -> Int {
		// A negative value would leave the limit unchanged
		guard value >= 0 else {
			throw DatabaseError("Limit value \(value) is negative")
		}
		return Int(sqlite3_limit(db, parameter.sqliteLimit, Int32(clamping: value)))
	}
}

extension Database.LimitParameter {
	/// The corresponding `SQLITE_LIMIT_` value.
	var sqliteLimit: Int32 {
		let op: Int32
		switch self {
		case .length:
			op = SQLITE_LIMIT_LENGTH
		case .sqlLength:
			op = SQLITE_LIMIT_SQL_LENGTH
		case .column:
			op = SQLITE_LIMIT_COLUMN
		case .exprDepth:
			op = SQLITE_LIMIT_EXPR_DEPTH
		case .compoundSelect:
			op = SQLITE_LIMIT_COMPOUND_SELECT
		case .vdbeOp:
			op = SQLITE_LIMIT_VDBE_OP
		case .functionArg:
			op = SQLITE_LIMIT_FUNCTION_ARG
		case .attached:
			op = SQLITE_LIMIT_ATTACHED
		case .likePatternLength:
			op = SQLITE_LIMIT_LIKE_PATTERN_LENGTH
		case .variableNumber:
			op = SQLITE_LIMIT_VARIABLE_NUMBER
		case .triggerDepth:
			op = SQLITE_LIMIT_TRIGGER_DEPTH
		case .workerThreads:
			op = SQLITE_LIMIT_WORKER_THREADS
		case .parserDepth:
			op = SQLITE_LIMIT_PARSER_DEPTH
		case .schema:
			op = SQLITE_LIMIT_SCHEMA
		case .triggerSteps:
			op = SQLITE_LIMIT_TRIGGER_STEPS
		case .ctes:
			op = SQLITE_LIMIT_CTES
		}
		return op
	}
}
