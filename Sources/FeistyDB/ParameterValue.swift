//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation

/// A value paired with the parameter binder to use for it.
///
/// This allows mixing of converter-bound values with ordinary values in the existing
/// `parameterValues:` and `parameters:` APIs without any new overloads:
///
/// ```swift
/// try db.execute(sql: "INSERT INTO event(name, at) VALUES (?, ?);",
///                parameterValues: ["launch", ParameterValue(date, using: .timeIntervalSince1970)])
/// ```
public struct ParameterValue<T>: ParameterBindable {
	public let value: T
	public let binder: ParameterBinder<T>

	public init(_ value: T, using binder: ParameterBinder<T>) {
		self.value = value
		self.binder = binder
	}

	public func bind(to stmt: SQLitePreparedStatement, parameter idx: Int32) throws {
		try binder.bind(value, stmt, idx)
	}
}

extension ParameterValue: Sendable where T: Sendable {}
