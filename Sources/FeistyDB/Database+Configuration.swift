//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// Database connection configuration options that may be enabled or disabled.
	///
	/// Each option corresponds to an `SQLITE_DBCONFIG_` option of the same name. Options that take
	/// values other than enabled or disabled, such as `SQLITE_DBCONFIG_LOOKASIDE` and
	/// `SQLITE_DBCONFIG_MAINDBNAME`, aren't included, nor is `SQLITE_DBCONFIG_RESET_DATABASE`, which
	/// is a step in resetting a database rather than a setting.
	///
	/// - SeeAlso: [Database Connection Configuration Options](https://sqlite.org/c3ref/c_dbconfig_defensive.html).
	public enum ConfigurationOption: CaseIterable, Sendable {
		/// The enforcement of foreign key constraints (`SQLITE_DBCONFIG_ENABLE_FKEY`).
		/// - SeeAlso: [SQLite Foreign Key Support](https://sqlite.org/foreignkeys.html).
		case foreignKeys
		/// Triggers (`SQLITE_DBCONFIG_ENABLE_TRIGGER`).
		/// - SeeAlso: [CREATE TRIGGER](https://sqlite.org/lang_createtrigger.html).
		case triggers
		/// Calling the `fts3_tokenizer()` SQL function without bound parameters (`SQLITE_DBCONFIG_ENABLE_FTS3_TOKENIZER`).
		/// - SeeAlso: [fts3_tokenizer()](https://sqlite.org/fts3.html#f3tknzr).
		case fts3Tokenizer
		/// `sqlite3_load_extension()`, independent of the `load_extension()` SQL function (`SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION`).
		/// - SeeAlso: [Enable Or Disable Extension Loading](https://sqlite.org/c3ref/enable_load_extension.html).
		/// - SeeAlso: [Load An Extension](https://sqlite.org/c3ref/load_extension.html).
		/// - SeeAlso: [load_extension(X)](https://sqlite.org/lang_corefunc.html#load_extension).
		case loadExtension
		/// Skipping the checkpoint when the last connection to a database in WAL mode is closed (`SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE`).
		///
		/// When enabled, no checkpoint is performed on close.
		case noCheckpointOnClose
		/// The query planner stability guarantee (`SQLITE_DBCONFIG_ENABLE_QPSG`).
		/// - SeeAlso: [The SQLite Query Planner Stability Guarantee](https://sqlite.org/queryplanner-ng.html#qpstab).
		case queryPlannerStabilityGuarantee
		/// Including operations performed by triggers in the output of `EXPLAIN QUERY PLAN` (`SQLITE_DBCONFIG_TRIGGER_EQP`).
		/// - SeeAlso: [EXPLAIN QUERY PLAN](https://sqlite.org/eqp.html).
		case triggerExplainQueryPlan
		/// The defensive flag (`SQLITE_DBCONFIG_DEFENSIVE`).
		///
		/// When enabled the defensive flag disables language features that allow ordinary SQL to deliberately corrupt the database.
		case defensive
		/// The `writable_schema` flag (`SQLITE_DBCONFIG_WRITABLE_SCHEMA`).
		/// - SeeAlso: [PRAGMA writable_schema](https://sqlite.org/pragma.html#pragma_writable_schema).
		case writableSchema
		/// The legacy `ALTER TABLE RENAME` behavior (`SQLITE_DBCONFIG_LEGACY_ALTER_TABLE`).
		/// - SeeAlso: [PRAGMA legacy_alter_table](https://sqlite.org/pragma.html#pragma_legacy_alter_table).
		/// - SeeAlso: [ALTER TABLE RENAME](https://sqlite.org/lang_altertable.html#altertabrename).
		case legacyAlterTable
		/// The legacy double-quoted string literal "misfeature" for DML statements only (`SQLITE_DBCONFIG_DQS_DML`).
		///
		/// DML statements include `DELETE`, `INSERT`, `SELECT`, and `UPDATE` statements.
		/// - SeeAlso: [Double-quoted String Literals Are Accepted](https://sqlite.org/quirks.html#dblquote).
		case doubleQuotedStringsInDML
		/// The legacy double-quoted string literal "misfeature" for DDL statements (`SQLITE_DBCONFIG_DQS_DDL`).
		///
		/// DDL statements include `CREATE TABLE` and `CREATE INDEX`.
		/// - SeeAlso: [Double-quoted String Literals Are Accepted](https://sqlite.org/quirks.html#dblquote).
		case doubleQuotedStringsInDDL
		/// Views (`SQLITE_DBCONFIG_ENABLE_VIEW`).
		/// - SeeAlso: [CREATE VIEW](https://sqlite.org/lang_createview.html).
		case views
		/// The legacy file format flag (`SQLITE_DBCONFIG_LEGACY_FILE_FORMAT`).
		///
		/// When enabled, newly created database files use schema format 1, readable and writable by any SQLite version back to 3.0.0.
		case legacyFileFormat
		/// The assumption that database schemas are untainted by malicious content (`SQLITE_DBCONFIG_TRUSTED_SCHEMA`).
		/// - SeeAlso: [PRAGMA trusted_schema](https://sqlite.org/pragma.html#pragma_trusted_schema).
		case trustedSchema
#if ENABLE_STMT_SCANSTATUS
		/// The collection of `sqlite3_stmt_scanstatus_v2()` statistics (`SQLITE_DBCONFIG_STMT_SCANSTATUS`).
		case statementScanStatus
#endif
		/// Reversing the default order in which tables and indexes are scanned (`SQLITE_DBCONFIG_REVERSE_SCANORDER`).
		///
		/// When enabled scans start at the end and work toward the beginning rather than starting at the beginning and working toward the end.
		/// - SeeAlso: [PRAGMA reverse_unordered_selects](https://sqlite.org/pragma.html#pragma_reverse_unordered_selects).
		case reverseScanOrder
		/// The ability of `ATTACH DATABASE` to create a new database file (`SQLITE_DBCONFIG_ENABLE_ATTACH_CREATE`).
		/// - SeeAlso: [ATTACH DATABASE](https://sqlite.org/lang_attach.html).
		case attachCreate
		/// The ability of `ATTACH DATABASE` to open a database for writing (`SQLITE_DBCONFIG_ENABLE_ATTACH_WRITE`).
		///
		/// When disabled, attached databases are opened read-only and `ATTACH DATABASE` can't create a new database file.
		/// - SeeAlso: [ATTACH DATABASE](https://sqlite.org/lang_attach.html).
		case attachWrite
		/// Comments in SQL text (`SQLITE_DBCONFIG_ENABLE_COMMENTS`).
		/// - SeeAlso: [Comments](https://sqlite.org/lang_comment.html).
		case comments
	}

	/// Returns whether `option` is enabled for the database connection.
	///
	/// - Parameter option: The configuration option to query.
	///
	/// - Throws: An error if the state of `option` could not be determined.
	///
	/// - Returns: `true` if `option` is enabled, `false` otherwise.
	///
	/// - SeeAlso: [Configure Database Connections](https://sqlite.org/c3ref/db_config.html).
	public func isEnabled(_ option: ConfigurationOption) throws -> Bool {
		var enabled: Int32 = 0
		// A value of -1 leaves the option unchanged
		let rc = configure(option, -1, &enabled)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error querying configuration option \(option)", code: rc)
		}
		return enabled != 0
	}

	/// Enables or disables `option` for the database connection.
	///
	/// - Parameter enabled: Whether `option` should be enabled.
	/// - Parameter option: The configuration option to change.
	///
	/// - Throws: An error if `option` could not be changed.
	///
	/// - SeeAlso: [Configure Database Connections](https://sqlite.org/c3ref/db_config.html).
	public func setEnabled(_ enabled: Bool, for option: ConfigurationOption) throws {
		let rc = configure(option, enabled ? 1 : 0, nil)
		guard rc == SQLITE_OK else {
			throw SQLiteError("Error setting configuration option \(option)", code: rc)
		}
	}

	/// Calls `sqlite3_db_config()` for `option`.
	///
	/// `sqlite3_db_config()` is variadic and can't be called from Swift, so each option uses a CSQLite shim.
	///
	/// - Parameter option: The configuration option.
	/// - Parameter value: `1` to enable `option`, `0` to disable it, or `-1` to leave it unchanged.
	/// - Parameter result: If not `nil`, receives `1` if `option` is enabled after the call and `0` otherwise.
	///
	/// - Returns: An SQLite result code.
	private func configure(_ option: ConfigurationOption, _ value: Int32, _ result: UnsafeMutablePointer<Int32>?) -> Int32 {
		switch option {
		case .foreignKeys:
			return csqlite_sqlite3_db_config_enable_fkey(db, value, result)
		case .triggers:
			return csqlite_sqlite3_db_config_enable_trigger(db, value, result)
		case .fts3Tokenizer:
			return csqlite_sqlite3_db_config_enable_fts3_tokenizer(db, value, result)
		case .loadExtension:
			return csqlite_sqlite3_db_config_enable_load_extension(db, value, result)
		case .noCheckpointOnClose:
			return csqlite_sqlite3_db_config_no_ckpt_on_close(db, value, result)
		case .queryPlannerStabilityGuarantee:
			return csqlite_sqlite3_db_config_enable_qpsg(db, value, result)
		case .triggerExplainQueryPlan:
			return csqlite_sqlite3_db_config_trigger_eqp(db, value, result)
		case .defensive:
			return csqlite_sqlite3_db_config_defensive(db, value, result)
		case .writableSchema:
			return csqlite_sqlite3_db_config_writable_schema(db, value, result)
		case .legacyAlterTable:
			return csqlite_sqlite3_db_config_legacy_alter_table(db, value, result)
		case .doubleQuotedStringsInDML:
			return csqlite_sqlite3_db_config_dqs_dml(db, value, result)
		case .doubleQuotedStringsInDDL:
			return csqlite_sqlite3_db_config_dqs_ddl(db, value, result)
		case .views:
			return csqlite_sqlite3_db_config_enable_view(db, value, result)
		case .legacyFileFormat:
			return csqlite_sqlite3_db_config_legacy_file_format(db, value, result)
		case .trustedSchema:
			return csqlite_sqlite3_db_config_trusted_schema(db, value, result)
#if ENABLE_STMT_SCANSTATUS
		case .statementScanStatus:
			return csqlite_sqlite3_db_config_stmt_scanstatus(db, value, result)
#endif
		case .reverseScanOrder:
			return csqlite_sqlite3_db_config_reverse_scanorder(db, value, result)
		case .attachCreate:
			return csqlite_sqlite3_db_config_enable_attach_create(db, value, result)
		case .attachWrite:
			return csqlite_sqlite3_db_config_enable_attach_write(db, value, result)
		case .comments:
			return csqlite_sqlite3_db_config_enable_comments(db, value, result)
		}
	}
}
