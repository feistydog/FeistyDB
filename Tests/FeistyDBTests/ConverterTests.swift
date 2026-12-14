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
		let stored: Int64 = try db.prepare(sql: "select a from t1;").scalar()
		XCTAssertEqual(stored, 1999)

		let money: Money? = try db.prepare(sql: "select a from t1;").scalar(using: .cents)
		XCTAssertEqual(money, Money(cents: 1999))
	}

	func testMap() throws {
		let db = try makeDatabase()
		try db.execute(sql: "insert into t1(a) values (21);")
		let doubled = ColumnConverter<Int>.default.map { $0 * 2 }
		let value: Int? = try db.prepare(sql: "select a from t1;").scalar(using: doubled)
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

		let stored: Double = try db.prepare(sql: "select a from t1;").scalar()
		XCTAssertEqual(stored, 1_700_000_000)

		let value: Date? = try db.prepare(sql: "select a from t1;").scalar(using: .timeIntervalSince1970)
		XCTAssertEqual(value, date)
	}

	func testDateTimeIntervalSince1970ReadsSQLiteUnixEpoch() throws {
		let db = try Database()
		let value: Date? = try db.prepare(sql: "select unixepoch('2023-11-14 22:13:20');").scalar(using: .timeIntervalSince1970)
		XCTAssertEqual(value, date)
	}

	func testDateTimeIntervalSinceReferenceDate() throws {
		let db = try makeDatabase()
		try insert(date, using: .timeIntervalSinceReferenceDate, into: db)

		let stored: Double = try db.prepare(sql: "select a from t1;").scalar()
		XCTAssertEqual(stored, date.timeIntervalSinceReferenceDate)

		let value: Date? = try db.prepare(sql: "select a from t1;").scalar(using: .timeIntervalSinceReferenceDate)
		XCTAssertEqual(value, date)

		// Matches the `Date: ColumnConvertible` conformance
		let plain: Date = try db.prepare(sql: "select a from t1;").scalar()
		XCTAssertEqual(plain, date)
	}

	func testDateISO8601() throws {
		guard #available(macOS 12, iOS 15, tvOS 15, watchOS 8, *) else {
			throw XCTSkip("ISO 8601 conversions require macOS 12, iOS 15, tvOS 15, or watchOS 8")
		}

		let db = try makeDatabase()
		try insert(date, using: .iso8601, into: db)

		let stored: String = try db.prepare(sql: "select a from t1;").scalar()
		XCTAssertEqual(stored, "2023-11-14T22:13:20Z")

		let value: Date? = try db.prepare(sql: "select a from t1;").scalar(using: .iso8601)
		XCTAssertEqual(value, date)

		// A date formatted by SQLite
		let fromSQLite: Date? = try db.prepare(sql: "select strftime('%Y-%m-%dT%H:%M:%SZ', 1700000000, 'unixepoch');").scalar(using: .iso8601)
		XCTAssertEqual(fromSQLite, date)

		XCTAssertThrowsError(try db.prepare(sql: "select 'not a date';").scalar(using: ColumnConverter<Date>.iso8601))
	}

	// MARK: - UUIDs

	func testUUIDString() throws {
		let db = try makeDatabase()
		let uuid = UUID()
		try insert(uuid, using: .uuidString, into: db)

		let type: String = try db.prepare(sql: "select typeof(a) from t1;").scalar()
		XCTAssertEqual(type, "text")

		let value: UUID? = try db.prepare(sql: "select a from t1;").scalar(using: .uuidString)
		XCTAssertEqual(value, uuid)

		XCTAssertThrowsError(try db.prepare(sql: "select 'not a uuid';").scalar(using: ColumnConverter<UUID>.uuidString))
	}

	func testUUIDBytes() throws {
		let db = try makeDatabase()
		let uuid = UUID()
		try insert(uuid, using: .uuidBytes, into: db)

		let length: Int = try db.prepare(sql: "select length(a) from t1 where typeof(a) = 'blob';").scalar()
		XCTAssertEqual(length, 16)

		let value: UUID? = try db.prepare(sql: "select a from t1;").scalar(using: .uuidBytes)
		XCTAssertEqual(value, uuid)

		XCTAssertThrowsError(try db.prepare(sql: "select x'0102';").scalar(using: ColumnConverter<UUID>.uuidBytes))
	}

	// MARK: - Raw values

	func testRawValue() throws {
		let db = try makeDatabase()
		try insert(Status.archived, using: .rawValue, into: db)

		let stored: String = try db.prepare(sql: "select a from t1;").scalar()
		XCTAssertEqual(stored, "archived")

		let value: Status? = try db.prepare(sql: "select a from t1;").scalar(using: .rawValue)
		XCTAssertEqual(value, .archived)

		XCTAssertThrowsError(try db.prepare(sql: "select 'deleted';").scalar(using: ColumnConverter<Status>.rawValue))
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

		let type: String = try db.prepare(sql: "select typeof(a) from t1;").scalar()
		XCTAssertEqual(type, "text")
		let stored: String = try db.prepare(sql: "select a from t1;").scalar()
		XCTAssertEqual(stored, #"{"date":"2023-11-14T22:13:20Z","name":"Lu"}"#)
		let name: String = try db.prepare(sql: "select json_extract(a, '$.name') from t1;").scalar()
		XCTAssertEqual(name, "Lu")

		let value: Payload? = try db.prepare(sql: "select a from t1;").scalar(using: .json(decoder: decoder))
		XCTAssertEqual(value, payload)

		// JSON stored as a BLOB can also be decoded
		let blobValue: Payload? = try db.prepare(sql: "select cast(a as blob) from t1;").scalar(using: .json(decoder: decoder))
		XCTAssertEqual(blobValue, payload)

		// JSONB is stored by converting in SQL and read back by converting to text
		try db.execute(sql: "create table t2(a);")
		let insertJSONB = try db.prepare(sql: "insert into t2(a) values (jsonb(?));")
		try insertJSONB.bind(value: payload, using: .json(encoder: encoder), toParameter: 1)
		try insertJSONB.execute()
		let jsonbType: String = try db.prepare(sql: "select typeof(a) from t2;").scalar()
		XCTAssertEqual(jsonbType, "blob")
		let jsonbValue: Payload? = try db.prepare(sql: "select json(a) from t2;").scalar(using: .json(decoder: decoder))
		XCTAssertEqual(jsonbValue, payload)
		XCTAssertThrowsError(try db.prepare(sql: "select a from t2;").scalar(using: ColumnConverter<Payload>.json(decoder: decoder)))

		// The decoder's strategies are used
		XCTAssertThrowsError(try db.prepare(sql: "select a from t1;").scalar(using: ColumnConverter<Payload>.json()))
		XCTAssertThrowsError(try db.prepare(sql: "select 'not json';").scalar(using: ColumnConverter<Payload>.json(decoder: decoder)))
	}

	/// `.json()` also applies to `Optional`, so an optional result matches both the optional and
	/// throwing converter overloads. These must resolve without ambiguity to the optional overload,
	/// while non-optional results still use the throwing overload.
	func testJSONOverloadResolution() throws {
		let encoder = JSONEncoder()
		encoder.dateEncodingStrategy = .iso8601
		let decoder = JSONDecoder()
		decoder.dateDecodingStrategy = .iso8601

		let db = try makeDatabase()
		let payload = Payload(name: "Lu", date: date)
		try insert(payload, using: ParameterBinder<Payload>.json(encoder: encoder), into: db)
		try insert(nil, using: ParameterBinder<Payload>.json(encoder: encoder), into: db)

		let valueSQL = "select a from t1 where a is not null;"
		let nullSQL = "select a from t1 where a is null;"
		let noRowsSQL = "select a from t1 where 0;"

		// Row, non-null
		let valueRow = try XCTUnwrap(db.prepare(sql: valueSQL).firstRow())
		let optional: Payload? = try valueRow.value(at: 0, using: .json(decoder: decoder))
		XCTAssertEqual(optional, payload)
		let optionalNamed: Payload? = try valueRow.value(named: "a", using: .json(decoder: decoder))
		XCTAssertEqual(optionalNamed, payload)
		let required: Payload = try valueRow.value(at: 0, using: .json(decoder: decoder))
		XCTAssertEqual(required, payload)
		let requiredNamed: Payload = try valueRow.value(named: "a", using: .json(decoder: decoder))
		XCTAssertEqual(requiredNamed, payload)

		// Row, null: nil when optional, throws otherwise
		let nullRow = try XCTUnwrap(db.prepare(sql: nullSQL).firstRow())
		let null: Payload? = try nullRow.value(at: 0, using: .json(decoder: decoder))
		XCTAssertNil(null)
		let nullNamed: Payload? = try nullRow.value(named: "a", using: .json(decoder: decoder))
		XCTAssertNil(nullNamed)
		XCTAssertThrowsError(try nullRow.value(at: 0, using: .json(decoder: decoder)) as Payload)
		XCTAssertThrowsError(try nullRow.value(named: "a", using: .json(decoder: decoder)) as Payload)

		// Statement
		let scalar: Payload? = try db.prepare(sql: valueSQL).scalar(using: .json(decoder: decoder))
		XCTAssertEqual(scalar, payload)
		let requiredScalar: Payload = try db.prepare(sql: valueSQL).scalar(using: .json(decoder: decoder))
		XCTAssertEqual(requiredScalar, payload)
		let nullScalar: Payload? = try db.prepare(sql: nullSQL).scalar(using: .json(decoder: decoder))
		XCTAssertNil(nullScalar)
		XCTAssertThrowsError(try db.prepare(sql: nullSQL).scalar(using: .json(decoder: decoder)) as Payload)
		let noRowsScalar: Payload? = try db.prepare(sql: noRowsSQL).scalar(using: .json(decoder: decoder))
		XCTAssertNil(noRowsScalar)
		XCTAssertThrowsError(try db.prepare(sql: noRowsSQL).scalar(using: .json(decoder: decoder)) as Payload)
	}

	// MARK: - NULL handling

	func testNullHandling() throws {
		let db = try makeDatabase()
		let missing: Date? = nil
		try insert(missing, using: .timeIntervalSince1970, into: db)

		let type: String = try db.prepare(sql: "select typeof(a) from t1;").scalar()
		XCTAssertEqual(type, "null")

		try db.prepare(sql: "select a from t1;").results { row in
			let optional: Date? = try row.value(at: 0, using: .timeIntervalSince1970)
			XCTAssertNil(optional)
			XCTAssertThrowsError(try row.value(at: 0, using: .timeIntervalSince1970) as Date)
		}

		let scalar: Date? = try db.prepare(sql: "select a from t1;").scalar(using: .timeIntervalSince1970)
		XCTAssertNil(scalar)
	}

	func testScalarWithNoRows() throws {
		let db = try makeDatabase()
		let value: Date? = try db.prepare(sql: "select a from t1;").scalar(using: .timeIntervalSince1970)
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

		let leftmost = try db.prepare(sql: "select a from t1 order by rowid;").leftmostColumn(using: ColumnConverter<Money>.cents)
		XCTAssertEqual(leftmost, values)

		let columns = try db.prepare(sql: "select a, a * 2 from t1 order by rowid;").columns([1, 0], using: ColumnConverter<Money>.cents)
		XCTAssertEqual(columns, [
			[Money(cents: 200), Money(cents: 500), Money(cents: 1998)],
			[Money(cents: 100), Money(cents: 250), Money(cents: 999)],
		])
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
