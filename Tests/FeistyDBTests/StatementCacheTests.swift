//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import XCTest
@testable import FeistyDB

final class StatementCacheTests: XCTestCase {
	override class func setUp() {
		super.setUp()
		// Initialize FeistyDB
		try! FeistyDB.initialize()
	}

	/// Returns the underlying `sqlite3_stmt *` object of the cached statement for `key`.
	private func rawStatement(_ db: Database, forKey key: AnyHashable) throws -> SQLitePreparedStatement {
		try db.withPreparedStatement(forKey: key) { statement in
			statement.withUnsafeRawSQLiteStatement { $0 }
		}
	}

	func testCachedStatementsDoNotRetainDatabase() throws {
		weak var weakDatabase: Database?
		do {
			let db = try Database()
			try db.prepareStatement(sql: "select 1;", forKey: "one")
			let one: Int = try db.withPreparedStatement(forKey: "one") { try $0.front() }
			XCTAssertEqual(one, 1)
			weakDatabase = db
		}
		XCTAssertNil(weakDatabase)
	}

	func testCachedStatementIsReused() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")
		try db.prepareStatement(sql: "insert into t1(a) values (?);", forKey: "insert")

		let stmt = try rawStatement(db, forKey: "insert")
		for i in 1...3 {
			try db.withPreparedStatement(forKey: "insert") { statement in
				try statement.bind(value: i, toParameter: 1)
				try statement.execute()
			}
		}
		XCTAssertEqual(try rawStatement(db, forKey: "insert"), stmt)

		let count: Int = try db.prepare(sql: "select count(*) from t1;").front()
		XCTAssertEqual(count, 3)
	}

	func testCachedStatementIsReset() throws {
		let db = try Database()
		try db.batch(sql: "create table t1(a); insert into t1(a) values (1), (2);")
		try db.prepareStatement(sql: "select a from t1 order by a;", forKey: "select")

		// Partially consume the results
		let first: Int = try db.withPreparedStatement(forKey: "select") { try $0.nextRow()!.value(at: 0) }
		let second: Int = try db.withPreparedStatement(forKey: "select") { try $0.nextRow()!.value(at: 0) }
		XCTAssertEqual(first, 1)
		XCTAssertEqual(second, 1)
	}

	func testBindingsArePreserved() throws {
		let db = try Database()
		try db.prepareStatement(sql: "select ?;", forKey: "select")
		try db.withPreparedStatement(forKey: "select") { try $0.bind(value: 42, toParameter: 1) }

		let value: Int = try db.withPreparedStatement(forKey: "select") { try $0.front() }
		XCTAssertEqual(value, 42)
	}

	func testCachedStatementInUseThrows() throws {
		let db = try Database()
		try db.batch(sql: "create table t1(a); insert into t1(a) values (1), (2), (3);")
		try db.prepareStatement(sql: "select a from t1 order by a;", forKey: "select")

		var values = [Int]()
		try db.withPreparedStatement(forKey: "select") { statement in
			for row in statement {
				values.append(try row.value(at: 0))
				// The statement may be used by only one call at a time
				XCTAssertThrowsError(try db.withPreparedStatement(forKey: "select") { _ in })
			}
		}
		XCTAssertEqual(values, [1, 2, 3])

		// The statement is available afterwards
		XCTAssertNoThrow(try db.withPreparedStatement(forKey: "select") { _ in })
	}

	func testRemovingStatementInUse() throws {
		let db = try Database()
		try db.prepareStatement(sql: "select 1;", forKey: "one")

		let one: Int = try db.withPreparedStatement(forKey: "one") { statement in
			XCTAssertTrue(db.removePreparedStatement(forKey: "one"))
			XCTAssertFalse(db.removePreparedStatement(forKey: "one"))
			// The removed statement remains usable and is finalized afterwards
			return try statement.front()
		}
		XCTAssertEqual(one, 1)
		XCTAssertThrowsError(try db.withPreparedStatement(forKey: "one") { _ in })
	}

	func testReplacingStatementInUse() throws {
		let db = try Database()
		try db.prepareStatement(sql: "select 1;", forKey: "key")

		let original: Int = try db.withPreparedStatement(forKey: "key") { statement in
			try db.prepareStatement(sql: "select 2;", forKey: "key")
			return try statement.front()
		}
		XCTAssertEqual(original, 1)

		let replacement: Int = try db.withPreparedStatement(forKey: "key") { try $0.front() }
		XCTAssertEqual(replacement, 2)
	}

	func testEmptySQL() throws {
		let db = try Database()
		XCTAssertThrowsError(try db.prepare(sql: ""))
		XCTAssertThrowsError(try db.prepare(sql: "  -- comment"))
		XCTAssertThrowsError(try db.prepareStatement(sql: "", forKey: "empty"))
	}
}
