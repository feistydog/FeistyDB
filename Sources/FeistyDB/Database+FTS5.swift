//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import Foundation
import CSQLite

/// An interface to a custom FTS5 tokenizer.
///
/// For example, a tokenizer that splits text into lowercase sequences of letters and digits:
/// ```swift
/// struct WordTokenizer: FTS5Tokenizer {
/// 	init(arguments: [String]) {
/// 		// Arguments not used
/// 	}
///
/// 	func tokenize(_ text: String, reason: FTS5TokenizationReason, locale: String?, _ emit: (FTS5Token) throws -> Void) throws {
/// 		var index = text.startIndex
/// 		while index < text.endIndex {
/// 			guard text[index].isLetter || text[index].isNumber else {
/// 				index = text.index(after: index)
/// 				continue
/// 			}
/// 			let start = index
/// 			while index < text.endIndex, text[index].isLetter || text[index].isNumber {
/// 				index = text.index(after: index)
/// 			}
/// 			try emit(FTS5Token(text[start..<index].lowercased(), range: start..<index))
/// 		}
/// 	}
/// }
/// ```
///
/// - SeeAlso: [Custom Tokenizers](https://www.sqlite.org/fts5.html#custom_tokenizers).
public protocol FTS5Tokenizer {
	/// Initializes an FTS5 tokenizer.
	///
	/// - Parameter arguments: The tokenizer arguments used to create the FTS5 table.
	///
	/// - Throws: An error if the tokenizer cannot be created with `arguments`.
	init(arguments: [String]) throws

	/// Splits `text` into tokens.
	///
	/// Call `emit` once for each token, in order. Each token's `range` must lie within `text`;
	/// FTS5 uses the ranges for auxiliary functions such as `highlight()` and `snippet()`.
	/// Compute ranges on `text` itself, not on a transformed copy such as `text.lowercased()`.
	///
	/// - Parameter text: The text to tokenize.
	/// - Parameter reason: The reason tokenization is being requested.
	/// - Parameter locale: The locale of `text`, such as `en_US`, or `nil` to use the tokenizer's default.
	/// - Parameter emit: A closure to call for each token. Rethrow any error it throws.
	///
	/// - Throws: An error if tokenization fails.
	///
	/// - SeeAlso: [The Locale Option](https://www.sqlite.org/fts5.html#the_locale_option).
	func tokenize(_ text: String, reason: FTS5TokenizationReason, locale: String?, _ emit: (FTS5Token) throws -> Void) throws
}

/// The reasons FTS5 will request tokenization.
public enum FTS5TokenizationReason: Sendable {
	/// A document is being inserted into or removed from the FTS table.
	case document
	/// A `MATCH` query is being executed against the FTS index.
	case query
	/// Same as `query`, except that the bareword or quoted string is followed by a `*` character.
	case prefix
	/// The tokenizer is being invoked to satisfy an `fts5_api.xTokenize()` request made by an auxiliary function.
	case aux
}

/// A token produced by an ``FTS5Tokenizer``.
public struct FTS5Token: Sendable {
	/// The token, which may differ from the text it was derived from, for example by case folding or stemming.
	public let text: String
	/// The range of the text the token was derived from.
	public let range: Range<String.Index>
	/// `true` if the token is a synonym for the previous token and occupies the same position.
	public let isColocated: Bool

	/// Creates a token.
	///
	/// - Parameter text: The token.
	/// - Parameter range: The range of the text the token was derived from.
	/// - Parameter isColocated: `true` if the token is a synonym for the previous token.
	public init(_ text: String, range: Range<String.Index>, isColocated: Bool = false) {
		self.text = text
		self.range = range
		self.isColocated = isColocated
	}
}

/// Stops tokenization with an SQLite result code returned by `xToken`.
private struct FTS5TokenizationStopped: Error {
	let code: Int32
}

/// Text passed to an FTS5 tokenizer, with a way to convert positions in it back to SQLite's bytes.
///
/// SQLite does not validate UTF-8, and decoding replaces each malformed sequence with U+FFFD.
/// The replacement is three bytes long, which can differ from the length of the sequence it replaces,
/// so offsets after the replacement no longer match offsets in the bytes FTS5 passed in.
private struct FTS5TokenizerInput {
	/// A malformed sequence that decoding replaced with U+FFFD.
	private struct Repair {
		/// The offset of the replacement in the decoded text.
		let decodedOffset: Int
		/// The offset of the malformed sequence in SQLite's bytes.
		let originalOffset: Int
		/// The length of the malformed sequence.
		let length: Int
	}

	/// The length of U+FFFD in UTF-8.
	private static let replacementLength = 3

	/// The decoded text.
	let text: String

	/// The repairs that moved offsets, in order. Empty if offsets in `text` match SQLite's bytes.
	private let repairs: [Repair]

	/// Decodes `bytes`, recording where decoding repaired malformed UTF-8 if that moved any offsets.
	init(_ bytes: UnsafeRawBufferPointer) {
		text = String(decoding: bytes, as: UTF8.self)

		// A malformed sequence is at most three bytes, so a repair never shortens the text.
		// The lengths match only if every repair kept its length, in which case no offsets moved.
		guard text.utf8.count != bytes.count else {
			repairs = []
			return
		}

		var repairs = [Repair]()
		var iterator = bytes.makeIterator()
		var parser = Unicode.UTF8.ForwardParser()
		var decodedOffset = 0
		var originalOffset = 0
		parsing: while true {
			switch parser.parseScalar(from: &iterator) {
			case .valid(let encoded):
				decodedOffset += encoded.count
				originalOffset += encoded.count
			case .error(let length):
				repairs.append(Repair(decodedOffset: decodedOffset, originalOffset: originalOffset, length: length))
				decodedOffset += Self.replacementLength
				originalOffset += length
			case .emptyInput:
				break parsing
			}
		}
#if DEBUG
		precondition(decodedOffset == text.utf8.count, "UTF-8 repairs do not match String(decoding:as:)")
#endif
		self.repairs = repairs
	}

	/// Returns the offset in SQLite's bytes corresponding to `index` in `text`.
	func originalOffset(of index: String.Index) -> Int {
		let offset = text.utf8.distance(from: text.startIndex, to: index)

		// Find the last repair at or before offset
		var low = 0
		var high = repairs.count
		while low < high {
			let mid = (low + high) / 2
			if repairs[mid].decodedOffset <= offset {
				low = mid + 1
			} else {
				high = mid
			}
		}
		guard low > 0 else {
			return offset
		}

		let repair = repairs[low - 1]
		let replacementEnd = repair.decodedOffset + Self.replacementLength
		// A position within the replacement maps to the start of the malformed sequence
		guard offset >= replacementEnd else {
			return repair.originalOffset
		}
		return repair.originalOffset + repair.length + (offset - replacementEnd)
	}
}

/// Holds an FTS5 tokenizer for the lifetime of the SQLite tokenizer instance.
private final class FTS5TokenizerBox {
	let tokenizer: any FTS5Tokenizer

	init(_ tokenizer: any FTS5Tokenizer) {
		self.tokenizer = tokenizer
	}
}

/// Creates instances of a registered FTS5 tokenizer type in SQLite's C callbacks.
///
/// SQLite holds the factory as the tokenizer's user data until the tokenizer is unregistered.
private final class FTS5TokenizerFactory {
	/// The closure that creates a tokenizer.
	let construct: (_ arguments: [String]) throws -> FTS5Tokenizer

	/// Creates a factory.
	///
	/// - Parameter construct: A closure that creates a tokenizer.
	init(_ construct: @escaping (_ arguments: [String]) throws -> FTS5Tokenizer) {
		self.construct = construct
	}
}

extension Database {
	/// Adds a custom FTS5 tokenizer.
	///
	/// - Parameter name: The name of the tokenizer.
	/// - Parameter type: The type implementing the tokenizer.
	///
	/// - Throws: An error if the tokenizer cannot be added.
	///
	/// - SeeAlso: [Custom Tokenizers](https://www.sqlite.org/fts5.html#custom_tokenizers).
	public func addTokenizer<T: FTS5Tokenizer>(_ name: String, type: T.Type) throws {
		// Fail early if FTS5 is not available
		let api_ptr = try get_fts5_api(for: db)

		// fts5_tokenizer_v2 requires fts5_api version 3 (SQLite 3.47.0)
		guard api_ptr.pointee.iVersion >= 3 else {
			throw DatabaseError("FTS5 tokenizer API version 2 is not available")
		}

		// Flesh out the struct containing the xCreate, xDelete, and xTokenize functions used by SQLite
		var tokenizer_struct = fts5_tokenizer_v2(iVersion: 2, xCreate: { (user_data, argv, argc, out) -> Int32 in
			// Create the tokenizer instance using the factory passed to fts5_api.xCreateTokenizer_v2()
			let args = UnsafeBufferPointer(start: argv, count: Int(argc))
			let arguments = args.map { String(cString: $0.unsafelyUnwrapped) }

			let tokenizer: any FTS5Tokenizer
			do {
				let factory = Unmanaged<FTS5TokenizerFactory>.fromOpaque(UnsafeRawPointer(user_data.unsafelyUnwrapped)).takeUnretainedValue()
				tokenizer = try factory.construct(arguments)
			} catch {
				// fts5_tokenizer_v2.xCreate() has no way to report an error message
				return SQLITE_ERROR
			}

			// tokenizer must live until the xDelete function is invoked; store it in a box as a +1 object in ptr
			let ptr = Unmanaged.passRetained(FTS5TokenizerBox(tokenizer)).toOpaque()
			out?.initialize(to: OpaquePointer(ptr))

			return SQLITE_OK
		}, xDelete: { p in
			// Balance the +1 retain above
			Unmanaged<FTS5TokenizerBox>.fromOpaque(UnsafeRawPointer(p.unsafelyUnwrapped)).release()
		}, xTokenize: { (tokenizer_ptr, context, flags, text_utf8, text_len, locale_utf8, locale_len, xToken) -> Int32 in
			// Tokenize the text and invoke xToken for each token found
			let tokenizer = Unmanaged<FTS5TokenizerBox>.fromOpaque(UnsafeRawPointer(tokenizer_ptr.unsafelyUnwrapped)).takeUnretainedValue().tokenizer

			let reason = FTS5TokenizationReason(flags)

			let input_buf = UnsafeRawBufferPointer(start: text_utf8, count: Int(text_len))
			let input = FTS5TokenizerInput(input_buf)
			let text = input.text

			let locale: String?
			if let locale_utf8 {
				let locale_buf = UnsafeRawBufferPointer(start: locale_utf8, count: Int(locale_len))
				locale = String(decoding: locale_buf, as: UTF8.self)
			} else {
				locale = nil
			}

			do {
				try tokenizer.tokenize(text, reason: reason, locale: locale) { token in
					guard token.range.lowerBound >= text.startIndex, token.range.upperBound <= text.endIndex else {
						throw DatabaseError("FTS5 token range out of bounds")
					}

					// FTS5 expects byte offsets into the UTF-8 text
					let start = input.originalOffset(of: token.range.lowerBound)
					let end = input.originalOffset(of: token.range.upperBound)
					guard let iStart = Int32(exactly: start), let iEnd = Int32(exactly: end) else {
						throw FTS5TokenizationStopped(code: SQLITE_TOOBIG)
					}

					let tokenFlags = token.isColocated ? FTS5_TOKEN_COLOCATED : 0
					var tokenText = token.text
					let result = tokenText.withUTF8 { buf -> Int32 in
						// Empty tokens are not passed to FTS5
						guard let base = buf.baseAddress, buf.count > 0 else {
							return SQLITE_OK
						}
						guard let nToken = Int32(exactly: buf.count) else {
							return SQLITE_TOOBIG
						}
						return base.withMemoryRebound(to: CChar.self, capacity: buf.count) {
							xToken.unsafelyUnwrapped(context, tokenFlags, $0, nToken, iStart, iEnd)
						}
					}

					guard result == SQLITE_OK else {
						throw FTS5TokenizationStopped(code: result)
					}
				}
			} catch let error as FTS5TokenizationStopped {
				return error.code
			} catch {
				// fts5_tokenizer_v2.xTokenize() has no way to report an error message
				return SQLITE_ERROR
			}

			return SQLITE_OK
		})

		// user_data must live until the xDestroy function is invoked; store it as a +1 object
		let user_data = FTS5TokenizerFactory { (args) -> FTS5Tokenizer in
			try T(arguments: args)
		}
		let user_data_ptr = Unmanaged.passRetained(user_data).toOpaque()

		guard api_ptr.pointee.xCreateTokenizer_v2(UnsafeMutablePointer(mutating: api_ptr), name, user_data_ptr, &tokenizer_struct, { user_data in
			// Balance the +1 retain above
			Unmanaged<FTS5TokenizerFactory>.fromOpaque(UnsafeRawPointer(user_data.unsafelyUnwrapped)).release()
		}) == SQLITE_OK else {
			// xDestroy is not called if fts5_api.xCreateTokenizer_v2() fails
			Unmanaged<FTS5TokenizerFactory>.fromOpaque(user_data_ptr).release()
			throw SQLiteError("Error creating FTS5 tokenizer", takingDescriptionFromDatabase: db)
		}
	}
}

extension FTS5TokenizationReason {
	/// Convenience initializer for conversion of `FTS5_TOKENIZE_` values.
	///
	/// - Parameter flags: The `flags` argument passed to `fts5_tokenizer_v2.xTokenize()`.
	init(_ flags: Int32) {
		switch flags {
		case FTS5_TOKENIZE_DOCUMENT: 						self = .document
		case FTS5_TOKENIZE_QUERY: 							self = .query
		case FTS5_TOKENIZE_QUERY | FTS5_TOKENIZE_PREFIX: 	self = .prefix
		case FTS5_TOKENIZE_AUX: 							self = .aux
		default:
			preconditionFailure("Unknown FTS5 flags \(flags)")
		}
	}
}

// sqlite3_bind_pointer(S,I,P,T,D) requires that T be a static string
let fts_5_api_ptr_static_string = StaticString(stringLiteral: "fts5_api_ptr")

/// Returns a pointer to the `fts5_api` structure for `db`.
///
/// - Parameter db: The database connection to query.
///
/// - Throws: An error if the `fts5_api` structure could not be retrieved.
///
/// - Returns: A pointer to the global `fts5_api` structure for `db`.
private func get_fts5_api(for db: SQLiteDatabaseConnection) throws -> UnsafePointer<fts5_api> {
	var stmt: SQLitePreparedStatement? = nil
	let sql = "SELECT fts5(?1);"
	guard sqlite3_prepare_v2(db, sql, -1, &stmt, nil) == SQLITE_OK else {
		throw SQLiteError("Error preparing SQL \"\(sql)\"", takingDescriptionFromDatabase: db)
	}

	defer {
		sqlite3_finalize(stmt)
	}

	var api_ptr: UnsafePointer<fts5_api>?
	guard sqlite3_bind_pointer(stmt, 1, &api_ptr, fts_5_api_ptr_static_string.utf8Start, nil) == SQLITE_OK else {
		throw SQLiteError("Error binding FTS5 API pointer", takingDescriptionFromStatement: stmt!)
	}

	guard sqlite3_step(stmt) == SQLITE_ROW else {
		throw SQLiteError("Error retrieving FTS5 API pointer", takingDescriptionFromStatement: stmt!)
	}

	guard let api = api_ptr else {
		throw DatabaseError("FTS5 not available")
	}

	return api
}
