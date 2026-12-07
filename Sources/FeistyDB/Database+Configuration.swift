//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// Enables or disables the enforcement of foreign key constraints for the database connection.
	/// - SeeAlso: [SQLite Foreign Key Support](https://sqlite.org/foreignkeys.html).
	public var enforcesForeignKeyConstraints: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_enable_fkey(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_enable_fkey(db, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables triggers for the database connection.
	/// - SeeAlso: [CREATE TRIGGER](https://sqlite.org/lang_createtrigger.html).
	public var triggersAreEnabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_enable_trigger(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_enable_trigger(db, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables views for the database connection.
	/// - SeeAlso: [CREATE VIEW](https://sqlite.org/lang_createview.html).
	public var viewsAreEnabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_enable_view(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_enable_view(db, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables `sqlite3_load_extension()` independent of the `load_extension()` SQL function.
	/// - SeeAlso: [Enable Or Disable Extension Loading](https://sqlite.org/c3ref/enable_load_extension.html).
	/// - SeeAlso: [Load An Extension](https://sqlite.org/c3ref/load_extension.html).
	/// - SeeAlso: [load_extension(X)](https://sqlite.org/lang_corefunc.html#load_extension).
	public var extensionLoadingIsEnabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_enable_load_extension(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_enable_load_extension(db, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables a checkpoint operation for the database connection when closing the last connection to a database in WAL mode.
	public var checkpointOnCloseIsDisabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_no_ckpt_on_close(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_no_ckpt_on_close(db, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables the query planner stability guarantee for the database connection.
	/// - SeeAlso: [The SQLite Query Planner Stability Guarantee](https://sqlite.org/queryplanner-ng.html#qpstab).
	public var queryPlannerStabilityGuarantee: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_enable_qpsg(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_enable_qpsg(db, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables the defensive flag for the database connection.
	///
	/// When enabled the defensive flag disables language features that allow ordinary SQL to deliberately corrupt the database.
	public var defensive: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_defensive(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_defensive(db, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables the `writable_schema` flag for the database connection.
	/// - SeeAlso: [PRAGMA writable_schema](https://sqlite.org/pragma.html#pragma_writable_schema).
	public var writableSchema: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_writable_schema(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_writable_schema(db, newValue ? 1 : 0, nil)
		}
	}

	/// Enables or disables the legacy `ALTER TABLE RENAME` behavior for the database connection.
	/// - SeeAlso: [PRAGMA legacy_alter_table](https://sqlite.org/pragma.html#pragma_legacy_alter_table).
	/// - SeeAlso: [ALTER TABLE RENAME](https://sqlite.org/lang_altertable.html#altertabrename).
	public var legacyAlterTableBehavior: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_legacy_alter_table(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_legacy_alter_table(db, newValue ? 1 : 0, nil)
		}
	}

	/// Activates or deactivates the legacy double-quoted string "misfeature" for the database connection for DML statements only.
	///
	/// DML statements include `DELETE`, `INSERT`, `SELECT`, and `UPDATE` statements.
	/// - SeeAlso: [Double-quoted String Literals Are Accepted](https://sqlite.org/quirks.html#dblquote).
	public var doubleQuotedStringsInDMLAreEnabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_dqs_dml(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_dqs_dml(db, newValue ? 1 : 0, nil)
		}
	}

	/// Activates or deactivates the legacy double-quoted string "misfeature" for the database connection for DDL statements.
	///
	/// DDL statements include `CREATE TABLE` and `CREATE INDEX`.
	/// - SeeAlso: [Double-quoted String Literals Are Accepted](https://sqlite.org/quirks.html#dblquote).
	public var doubleQuotedStringsInDDLAreEnabled: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_dqs_ddl(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_dqs_ddl(db, newValue ? 1 : 0, nil)
		}
	}

	/// Tells SQLite to assume that database schemas for the database connection are untainted by malicious content.
	/// - SeeAlso: [PRAGMA trusted_schema](https://sqlite.org/pragma.html#pragma_trusted_schema).
	public var trustedSchema: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_trusted_schema(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_trusted_schema(db, newValue ? 1 : 0, nil)
		}
	}


#if SQLITE_ENABLE_STMT_SCANSTATUS
	/// Enables or disables collection of `sqlite3_stmt_scanstatus_v2()` statistics for the database connection.
	public var statementScanStatus: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_stmt_scanstatus(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_stmt_scanstatus(db, newValue ? 1 : 0, nil)
		}
	}
#endif

	/// Changes the default order in which tables and indexes are scanned for the database connection.
	///
	/// If `true` scans start at the end and work toward the beginning rather than starting at the beginning and working toward the end.
	/// - SeeAlso: [PRAGMA reverse_unordered_selects](https://sqlite.org/pragma.html#pragma_reverse_unordered_selects)
	public var reverseScanOrder: Bool {
		get {
			var enabled: Int32 = 0
			_ = csqlite_sqlite3_db_config_reverse_scanorder(db, -1, &enabled)
			return enabled != 0
		}
		set {
			_ = csqlite_sqlite3_db_config_reverse_scanorder(db, newValue ? 1 : 0, nil)
		}
	}
}
