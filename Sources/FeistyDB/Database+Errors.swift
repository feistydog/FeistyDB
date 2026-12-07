//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

extension Database {
	/// Returns the result or error code associated with the most recent `sqlite3_` API call.
	var errorCode: Int32 {
		sqlite3_errcode(db)
	}

	/// Returns the result or extended error code associated with the most recent `sqlite3_` API call.
	var extendedErrorCode: Int32 {
		sqlite3_extended_errcode(db)
	}

	/// Returns the result or error message associated with the most recent `sqlite3_` API call.
	var errorMessage: String {
		String(cString: sqlite3_errmsg(db))
	}

	/// Returns the offset in the input SQL of the token referenced by the most recent error or `nil` if none.
	public var errorOffset: Int? {
		let offset = sqlite3_error_offset(db)
		guard offset != -1 else {
			return nil
		}
		return Int(offset)
	}

	/// Returns the error code or error number that caused the most recent I/O error or failure to open a file or `nil` if none.
	public var systemErrno: Int32? {
		let errno = sqlite3_system_errno(db)
		guard errno != 0 else {
			return nil
		}
		return errno
	}
}

extension Database {
	/// Returns `true` if the last `sqlite3_` API call succeeded.
	var success: Bool {
		let result = errorCode
		return result == SQLITE_OK || result == SQLITE_ROW || result == SQLITE_DONE
	}
}
