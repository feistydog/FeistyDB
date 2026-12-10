//
// SPDX-FileCopyrightText: 2020 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

#ifndef FEISTY_DB_H
#define FEISTY_DB_H

#include "sqlite3.h"

// Structures used in both C and Swift are defined here to ensure the correct memory layout
// See https://lists.swift.org/pipermail/swift-users/Week-of-Mon-20160516/001968.html

struct feisty_db_sqlite3_vtab {
	/// sqlite3 required fields
	sqlite3_vtab base;
	/// `UnsafeMutablePointer<VirtualTableModule>`
	void *virtual_table_module_ptr;
};
typedef struct feisty_db_sqlite3_vtab feisty_db_sqlite3_vtab;

struct feisty_db_sqlite3_vtab_cursor {
	/// sqlite3 required fields
	sqlite3_vtab_cursor base;
	/// `UnsafeMutablePointer<VirtualTableCursor>`
	void *virtual_table_cursor_ptr;
};
typedef struct feisty_db_sqlite3_vtab_cursor feisty_db_sqlite3_vtab_cursor;

#endif /* !FEISTY_DB_H */
