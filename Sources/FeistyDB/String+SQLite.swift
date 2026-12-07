//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

extension String {
	/// Creates a string from `count` bytes of UTF-8 text provided by SQLite.
	///
	/// SQLite does not validate text encoding, so invalid UTF-8 sequences are replaced
	/// with U+FFFD REPLACEMENT CHARACTER. Embedded null characters are preserved.
	///
	/// - parameter text: A pointer to the UTF-8 bytes, which may be `nil` if `count` is `0`.
	/// - parameter count: The number of bytes at `text`.
	init(sqliteText text: UnsafeRawPointer?, count: Int32) {
		self.init(decoding: UnsafeRawBufferPointer(start: text, count: Int(count)), as: UTF8.self)
	}
}
