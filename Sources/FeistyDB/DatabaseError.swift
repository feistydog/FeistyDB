//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// An error supplying a message and description.
public struct DatabaseError: Error {
	/// A brief message describing the error.
	public let message: String

	/// A more detailed description of the error's cause.
	public let details: String?
}

extension DatabaseError {
	/// Creates an error with the given message.
	///
	/// - Parameter message: A brief message describing the error.
	public init(_ message: String) {
		self.message = message
		self.details = nil
	}
}

extension DatabaseError: CustomStringConvertible {
	public var description: String {
		if let details = details {
			return "\(message): \(details)"
		}
		else {
			return message
		}
	}
}

extension DatabaseError: LocalizedError {
	public var errorDescription: String? {
		return message
	}

	public var failureReason: String? {
		return details
	}
}
