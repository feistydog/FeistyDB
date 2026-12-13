//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation

extension Statement {
	/// Returns the values of the column at `index` for each row in the result set, converted using `converter`.
	public func column<T>(_ index: Int, using converter: ColumnConverter<T>) throws -> [T] {
		var values = [T]()
		try results { row in
			values.append(try row.value(at: index, using: converter))
		}
		return values
	}

	/// Returns the value of the leftmost column in the first row, converted using `converter`, or `nil` if there are no rows or the value is null.
	public func scalar<T>(using converter: ColumnConverter<T>) throws -> T? {
		guard let row = try firstRow() else {
			return nil
		}
		return try row.value(at: 0, using: converter)
	}
}

