//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import XCTest
@testable import FeistyDB

/// An amount of money stored as an integer number of cents
private struct Money: Equatable {
	let cents: Int64
}

extension ColumnConverter where T == Money {
	fileprivate static var cents: Self {
		Self { (cents: Int64) in Money(cents: cents) }
	}
}

extension ParameterBinder where T == Money {
	fileprivate static var cents: Self {
		Self { $0.cents }
	}
}

private struct Payload: Codable, Equatable {
	let name: String
	let date: Date
}

private enum Status: String {
	case active
	case archived
}

final class ConverterTests: XCTestCase {
	override class func setUp() {
		super.setUp()
		// Initialize FeistyDB
		try! FeistyDB.initialize()
	}

	/// A date with a whole number of seconds so it round-trips exactly through every encoding
	private let date = Date(timeIntervalSince1970: 1_700_000_000)

	private func makeDatabase() throws -> Database {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")
		return db
	}

	/// Binds `value` using `binder` into a new row of `t1`
	private func insert<T>(_ value: T?, using binder: ParameterBinder<T>, into db: Database) throws {
		let statement = try db.prepare(sql: "insert into t1(a) values (?);")
		try statement.bind(value: value, using: binder, toParameter: 1)
		try statement.execute()
	}

	func testConvertersAreSendable() {
		// Compile-time checks: fail to build if the types are not `Sendable`
		let _: any Sendable = ColumnConverter<Date>.timeIntervalSince1970
		let _: any Sendable = ParameterBinder<Date>.timeIntervalSince1970
		let _: any Sendable = ColumnConverter<Payload>.json()
		let _: any Sendable = ParameterBinder<Payload>.json()
	}

	// MARK: - Custom conversions

	func testCustomConversionRoundTrip() throws {
		let db = try makeDatabase()
		try insert(Money(cents: 1999), using: .cents, into: db)

		// Stored as a plain integer
		let stored: Int64 = try db.prepare(sql: "select a from t1;").front()
		XCTAssertEqual(stored, 1999)

		let money: Money? = try db.prepare(sql: "select a from t1;").front(using: .cents)
		XCTAssertEqual(money, Money(cents: 1999))
	}

	func testMap() throws {
		let db = try makeDatabase()
		try db.execute(sql: "insert into t1(a) values (21);")
		let doubled = ColumnConverter<Int>.default.map { $0 * 2 }
		let value: Int? = try db.prepare(sql: "select a from t1;").front(using: doubled)
		XCTAssertEqual(value, 42)
	}

	func testDatabaseValueConversions() throws {
		let db = try makeDatabase()
		let binder = ParameterBinder<Bool>(databaseValue: { $0 ? .text("yes") : .text("no") })
		try insert(true, using: binder, into: db)
		try insert(false, using: binder, into: db)

		let converter = ColumnConverter<Bool>(databaseValue: { value in
			guard case .text(let s) = value else {
				throw DatabaseError("Expected text")
			}
			return s == "yes"
		})
		let values = try db.prepare(sql: "select a from t1 order by rowid;").column(0, using: converter)
		XCTAssertEqual(values, [true, false])
	}

	// MARK: - Dates

	func testDateTimeIntervalSince1970() throws {
		let db = try makeDatabase()
		try insert(date, using: .timeIntervalSince1970, into: db)

		let stored: Double = try db.prepare(sql: "select a from t1;").front()
		XCTAssertEqual(stored, 1_700_000_000)

		let value: Date? = try db.prepare(sql: "select a from t1;").front(using: .timeIntervalSince1970)
		XCTAssertEqual(value, date)
	}

	func testDateTimeIntervalSince1970ReadsSQLiteUnixEpoch() throws {
		let db = try Database()
		let value: Date? = try db.prepare(sql: "select unixepoch('2023-11-14 22:13:20');").front(using: .timeIntervalSince1970)
		XCTAssertEqual(value, date)
	}

	func testDateTimeIntervalSinceReferenceDate() throws {
		let db = try makeDatabase()
		try insert(date, using: .timeIntervalSinceReferenceDate, into: db)

		let stored: Double = try db.prepare(sql: "select a from t1;").front()
		XCTAssertEqual(stored, date.timeIntervalSinceReferenceDate)

		let value: Date? = try db.prepare(sql: "select a from t1;").front(using: .timeIntervalSinceReferenceDate)
		XCTAssertEqual(value, date)

		// Matches the `Date: ColumnConvertible` conformance
		let plain: Date = try db.prepare(sql: "select a from t1;").front()
		XCTAssertEqual(plain, date)
	}

	func testDateISO8601() throws {
		guard #available(macOS 12, iOS 15, tvOS 15, watchOS 8, *) else {
			throw XCTSkip("ISO 8601 conversions require macOS 12, iOS 15, tvOS 15, or watchOS 8")
		}

		let db = try makeDatabase()
		try insert(date, using: .iso8601, into: db)

		let stored: String = try db.prepare(sql: "select a from t1;").front()
		XCTAssertEqual(stored, "2023-11-14T22:13:20Z")

		let value: Date? = try db.prepare(sql: "select a from t1;").front(using: .iso8601)
		XCTAssertEqual(value, date)

		// A date formatted by SQLite
		let fromSQLite: Date? = try db.prepare(sql: "select strftime('%Y-%m-%dT%H:%M:%SZ', 1700000000, 'unixepoch');").front(using: .iso8601)
		XCTAssertEqual(fromSQLite, date)

		XCTAssertThrowsError(try db.prepare(sql: "select 'not a date';").front(using: ColumnConverter<Date>.iso8601))
	}

	// MARK: - UUIDs

	func testUUIDString() throws {
		let db = try makeDatabase()
		let uuid = UUID()
		try insert(uuid, using: .uuidString, into: db)

		let type: String = try db.prepare(sql: "select typeof(a) from t1;").front()
		XCTAssertEqual(type, "text")

		let value: UUID? = try db.prepare(sql: "select a from t1;").front(using: .uuidString)
		XCTAssertEqual(value, uuid)

		XCTAssertThrowsError(try db.prepare(sql: "select 'not a uuid';").front(using: ColumnConverter<UUID>.uuidString))
	}

	func testUUIDBytes() throws {
		let db = try makeDatabase()
		let uuid = UUID()
		try insert(uuid, using: .uuidBytes, into: db)

		let length: Int = try db.prepare(sql: "select length(a) from t1 where typeof(a) = 'blob';").front()
		XCTAssertEqual(length, 16)

		let value: UUID? = try db.prepare(sql: "select a from t1;").front(using: .uuidBytes)
		XCTAssertEqual(value, uuid)

		XCTAssertThrowsError(try db.prepare(sql: "select x'0102';").front(using: ColumnConverter<UUID>.uuidBytes))
	}

	// MARK: - Raw values

	func testRawValue() throws {
		let db = try makeDatabase()
		try insert(Status.archived, using: .rawValue, into: db)

		let stored: String = try db.prepare(sql: "select a from t1;").front()
		XCTAssertEqual(stored, "archived")

		let value: Status? = try db.prepare(sql: "select a from t1;").front(using: .rawValue)
		XCTAssertEqual(value, .archived)

		XCTAssertThrowsError(try db.prepare(sql: "select 'deleted';").front(using: ColumnConverter<Status>.rawValue))
	}

	// MARK: - JSON

	func testJSON() throws {
		let encoder = JSONEncoder()
		encoder.dateEncodingStrategy = .iso8601
		encoder.outputFormatting = .sortedKeys
		let decoder = JSONDecoder()
		decoder.dateDecodingStrategy = .iso8601

		let db = try makeDatabase()
		let payload = Payload(name: "Lu", date: date)
		try insert(payload, using: .json(encoder: encoder), into: db)

		let type: String = try db.prepare(sql: "select typeof(a) from t1;").front()
		XCTAssertEqual(type, "text")
		let stored: String = try db.prepare(sql: "select a from t1;").front()
		XCTAssertEqual(stored, #"{"date":"2023-11-14T22:13:20Z","name":"Lu"}"#)
		let name: String = try db.prepare(sql: "select json_extract(a, '$.name') from t1;").front()
		XCTAssertEqual(name, "Lu")

		let value: Payload? = try db.prepare(sql: "select a from t1;").front(using: .json(decoder: decoder))
		XCTAssertEqual(value, payload)

		// JSON stored as a BLOB can also be decoded
		let blobValue: Payload? = try db.prepare(sql: "select cast(a as blob) from t1;").front(using: .json(decoder: decoder))
		XCTAssertEqual(blobValue, payload)

		// JSONB is stored by converting in SQL and read back by converting to text
		try db.execute(sql: "create table t2(a);")
		let insertJSONB = try db.prepare(sql: "insert into t2(a) values (jsonb(?));")
		try insertJSONB.bind(value: payload, using: .json(encoder: encoder), toParameter: 1)
		try insertJSONB.execute()
		let jsonbType: String = try db.prepare(sql: "select typeof(a) from t2;").front()
		XCTAssertEqual(jsonbType, "blob")
		let jsonbValue: Payload? = try db.prepare(sql: "select json(a) from t2;").front(using: .json(decoder: decoder))
		XCTAssertEqual(jsonbValue, payload)
		XCTAssertThrowsError(try db.prepare(sql: "select a from t2;").front(using: ColumnConverter<Payload>.json(decoder: decoder)))

		// The decoder's strategies are used
		XCTAssertThrowsError(try db.prepare(sql: "select a from t1;").front(using: ColumnConverter<Payload>.json()))
		XCTAssertThrowsError(try db.prepare(sql: "select 'not json';").front(using: ColumnConverter<Payload>.json(decoder: decoder)))
	}

	// MARK: - NULL handling

	func testNullHandling() throws {
		let db = try makeDatabase()
		let missing: Date? = nil
		try insert(missing, using: .timeIntervalSince1970, into: db)

		let type: String = try db.prepare(sql: "select typeof(a) from t1;").front()
		XCTAssertEqual(type, "null")

		try db.prepare(sql: "select a from t1;").results { row in
			let optional: Date? = try row.value(at: 0, using: .timeIntervalSince1970)
			XCTAssertNil(optional)
			XCTAssertThrowsError(try row.value(at: 0, using: .timeIntervalSince1970) as Date)
		}

		let front: Date? = try db.prepare(sql: "select a from t1;").front(using: .timeIntervalSince1970)
		XCTAssertNil(front)
	}

	func testFrontWithNoRows() throws {
		let db = try makeDatabase()
		let value: Date? = try db.prepare(sql: "select a from t1;").front(using: .timeIntervalSince1970)
		XCTAssertNil(value)
	}

	// MARK: - Named columns and parameters

	func testNamedColumnsAndParameters() throws {
		let db = try Database()
		try db.execute(sql: "create table event(name text, at real);")

		let statement = try db.prepare(sql: "insert into event(name, at) values (:name, :at);")
		try statement.bind(value: "launch", toParameter: ":name")
		try statement.bind(value: date, using: .timeIntervalSince1970, toParameter: ":at")
		try statement.execute()

		XCTAssertThrowsError(try statement.bind(value: date, using: .timeIntervalSince1970, toParameter: ":missing"))

		try db.prepare(sql: "select name, at from event;").results { row in
			let at: Date = try row.value(named: "at", using: .timeIntervalSince1970)
			XCTAssertEqual(at, date)
			let optional: Date? = try row.value(named: "at", using: .timeIntervalSince1970)
			XCTAssertEqual(optional, date)
		}
	}

	func testColumn() throws {
		let db = try makeDatabase()
		for cents in [100, 250, 999] as [Int64] {
			try insert(Money(cents: cents), using: .cents, into: db)
		}
		let values = try db.prepare(sql: "select a from t1 order by rowid;").column(0, using: ColumnConverter<Money>.cents)
		XCTAssertEqual(values, [Money(cents: 100), Money(cents: 250), Money(cents: 999)])
	}

	// MARK: - ParameterValue

	func testParameterValueMixedWithPlainValues() throws {
		let db = try Database()
		try db.execute(sql: "create table event(name text, at real, id text);")

		let uuid = UUID()
		try db.execute(sql: "insert into event(name, at, id) values (?, ?, ?);", parameterValues: [
			"launch",
			ParameterValue(date, using: .timeIntervalSince1970),
			ParameterValue(uuid, using: .uuidString),
		])

		try db.prepare(sql: "select name, at, id from event;").results { row in
			let name: String = try row.value(at: 0)
			XCTAssertEqual(name, "launch")
			let at: Date = try row.value(at: 1, using: .timeIntervalSince1970)
			XCTAssertEqual(at, date)
			let id: UUID = try row.value(at: 2, using: .uuidString)
			XCTAssertEqual(id, uuid)
		}
	}
}
