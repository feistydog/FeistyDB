//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import XCTest
@testable import FeistyDB

final class StatementCacheTests: XCTestCase {
	/// Returns the underlying `sqlite3_stmt *` object of the cached statement for `key`.
	private func rawStatement(_ db: Database, forKey key: AnyHashable) throws -> SQLitePreparedStatement {
		try db.withCachedStatement(forKey: key) { statement in
			statement.withUnsafeRawSQLiteStatement { $0 }
		}
	}

	func testCachedStatementsDoNotRetainDatabase() throws {
		weak var weakDatabase: Database?
		do {
			let db = try Database()
			try db.cacheStatement(sql: "select 1;", forKey: "one")
			let one: Int = try db.withCachedStatement(forKey: "one") { try $0.scalar() }
			XCTAssertEqual(one, 1)
			weakDatabase = db
		}
		XCTAssertNil(weakDatabase)
	}

	func testCachedStatementIsReused() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")
		try db.cacheStatement(sql: "insert into t1(a) values (?);", forKey: "insert")

		let stmt = try rawStatement(db, forKey: "insert")
		for i in 1...3 {
			try db.withCachedStatement(forKey: "insert") { statement in
				try statement.bind(value: i, toParameter: 1)
				try statement.execute()
			}
		}
		XCTAssertEqual(try rawStatement(db, forKey: "insert"), stmt)

		let count: Int = try db.prepare(sql: "select count(*) from t1;").scalar()
		XCTAssertEqual(count, 3)
	}

	func testCachedStatementIsReset() throws {
		let db = try Database()
		try db.batch(sql: "create table t1(a); insert into t1(a) values (1), (2);")
		try db.cacheStatement(sql: "select a from t1 order by a;", forKey: "select")

		// Partially consume the results
		let first: Int = try db.withCachedStatement(forKey: "select") { try $0.nextRow()!.value(at: 0) }
		let second: Int = try db.withCachedStatement(forKey: "select") { try $0.nextRow()!.value(at: 0) }
		XCTAssertEqual(first, 1)
		XCTAssertEqual(second, 1)
	}

	func testBindingsArePreserved() throws {
		let db = try Database()
		try db.cacheStatement(sql: "select ?;", forKey: "select")
		try db.withCachedStatement(forKey: "select") { try $0.bind(value: 42, toParameter: 1) }

		let value: Int = try db.withCachedStatement(forKey: "select") { try $0.scalar() }
		XCTAssertEqual(value, 42)
	}

	func testCachedStatementIsResetWhenBlockThrows() throws {
		struct SentinelError: Error {}

		let db = try Database()
		try db.batch(sql: "create table t1(a); insert into t1(a) values (1), (2);")
		try db.cacheStatement(sql: "select a from t1 order by a;", forKey: "select")
		let stmt = try rawStatement(db, forKey: "select")

		// Partially consume the results, then throw
		XCTAssertThrowsError(try db.withCachedStatement(forKey: "select") { statement in
			let first: Int = try XCTUnwrap(statement.nextRow()).value(at: 0)
			XCTAssertEqual(first, 1)
			throw SentinelError()
		}) { error in
			XCTAssertTrue(error is SentinelError, "Unexpected error \(error)")
		}

		// The same statement is available again and starts from its first row
		let values: [Int] = try db.withCachedStatement(forKey: "select") { try $0.leftmostColumn() }
		XCTAssertEqual(values, [1, 2])
		XCTAssertEqual(try rawStatement(db, forKey: "select"), stmt)
	}

	func testCachedStatementInUseThrows() throws {
		let db = try Database()
		try db.batch(sql: "create table t1(a); insert into t1(a) values (1), (2), (3);")
		try db.cacheStatement(sql: "select a from t1 order by a;", forKey: "select")

		var values = [Int]()
		try db.withCachedStatement(forKey: "select") { statement in
			for row in statement {
				values.append(try row.value(at: 0))
				// The statement may be used by only one call at a time
				XCTAssertThrowsError(try db.withCachedStatement(forKey: "select") { _ in })
			}
		}
		XCTAssertEqual(values, [1, 2, 3])

		// The statement is available afterwards
		XCTAssertNoThrow(try db.withCachedStatement(forKey: "select") { _ in })
	}

	func testRemovingStatementInUse() throws {
		let db = try Database()
		try db.cacheStatement(sql: "select 1;", forKey: "one")

		let one: Int = try db.withCachedStatement(forKey: "one") { statement in
			XCTAssertTrue(db.removeCachedStatement(forKey: "one"))
			XCTAssertFalse(db.removeCachedStatement(forKey: "one"))
			// The removed statement remains usable and is finalized afterwards
			return try statement.scalar()
		}
		XCTAssertEqual(one, 1)
		XCTAssertThrowsError(try db.withCachedStatement(forKey: "one") { _ in })
	}

	func testReplacingStatementInUse() throws {
		let db = try Database()
		try db.cacheStatement(sql: "select 1;", forKey: "key")

		let original: Int = try db.withCachedStatement(forKey: "key") { statement in
			try db.cacheStatement(sql: "select 2;", forKey: "key")
			return try statement.scalar()
		}
		XCTAssertEqual(original, 1)

		let replacement: Int = try db.withCachedStatement(forKey: "key") { try $0.scalar() }
		XCTAssertEqual(replacement, 2)
	}

	// MARK: - Static SQL

	private static let countSQL: StaticString = "select count(*) from t1;"

	func testStaticSQLIsCompiledOnceAndReused() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")

		var statements = [SQLitePreparedStatement]()
		for i in 1...3 {
			try db.withCachedStatement(sql: "insert into t1(a) values (?);") { statement in
				try statement.bind(value: i, toParameter: 1)
				try statement.execute()
				statements.append(statement.withUnsafeRawSQLiteStatement { $0 })
			}
		}
		XCTAssertEqual(Set(statements).count, 1)

		let count: Int = try db.withCachedStatement(sql: Self.countSQL) { try $0.scalar() }
		XCTAssertEqual(count, 3)
	}

	func testStaticSQLLiteralsAreCachedSeparately() throws {
		let db = try Database()
		let one: Int = try db.withCachedStatement(sql: "select 1;") { try $0.scalar() }
		let two: Int = try db.withCachedStatement(sql: "select 2;") { try $0.scalar() }
		XCTAssertEqual(one, 1)
		XCTAssertEqual(two, 2)
	}

	func testStaticSQLWithSameTextIsSameStatement() throws {
		let db = try Database()
		// Separate literals with the same text
		let first = try db.withCachedStatement(sql: "select 3;") { $0.withUnsafeRawSQLiteStatement { $0 } }
		let second = try db.withCachedStatement(sql: "select 3;") { $0.withUnsafeRawSQLiteStatement { $0 } }
		XCTAssertEqual(first, second)

		let other = try db.withCachedStatement(sql: "select 3 ;") { $0.withUnsafeRawSQLiteStatement { $0 } }
		XCTAssertNotEqual(first, other)
	}

	func testRemoveStaticSQL() throws {
		let db = try Database()
		XCTAssertFalse(db.removeCachedStatement(sql: "select 4;"))

		try db.withCachedStatement(sql: "select 4;") { _ in }
		try db.cacheStatement(sql: "select 5;")
		XCTAssertTrue(db.removeCachedStatement(sql: "select 4;"))
		XCTAssertFalse(db.removeCachedStatement(sql: "select 4;"))

		// Other statements are unaffected
		XCTAssertTrue(db.removeCachedStatement(sql: "select 5;"))

		// The statement is compiled again when next used
		let four: Int = try db.withCachedStatement(sql: "select 4;") { try $0.scalar() }
		XCTAssertEqual(four, 4)

		// A statement in use remains usable
		let value: Int = try db.withCachedStatement(sql: "select 4;") { statement in
			XCTAssertTrue(db.removeCachedStatement(sql: "select 4;"))
			return try statement.scalar()
		}
		XCTAssertEqual(value, 4)
		XCTAssertFalse(db.removeCachedStatement(sql: "select 4;"))
	}

	func testCacheStaticSQLInAdvance() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")

		try db.cacheStatement(sql: "select count(*) from t1;")
		let cached = try db.withCachedStatement(sql: Self.countSQL) { $0.withUnsafeRawSQLiteStatement { $0 } }

		// Caching again does nothing
		try db.cacheStatement(sql: "select count(*) from t1;")
		let reused = try db.withCachedStatement(sql: Self.countSQL) { $0.withUnsafeRawSQLiteStatement { $0 } }
		XCTAssertEqual(cached, reused)

		// Errors are reported when caching
		XCTAssertThrowsError(try db.cacheStatement(sql: "select * from missing;"))
		XCTAssertThrowsError(try db.cacheStatement(sql: ""))
	}

	func testStaticSQLInUseThrows() throws {
		let db = try Database()
		try db.batch(sql: "create table t1(a); insert into t1(a) values (1), (2);")

		try db.withCachedStatement(sql: Self.countSQL) { _ in
			XCTAssertThrowsError(try db.withCachedStatement(sql: Self.countSQL) { _ in })
		}
		XCTAssertNoThrow(try db.withCachedStatement(sql: Self.countSQL) { _ in })
	}

	func testStaticSQLKeysAreSeparateFromCallerKeys() throws {
		let db = try Database()
		try db.batch(sql: "create table t1(a); insert into t1(a) values (1);")
		let count: Int = try db.withCachedStatement(sql: Self.countSQL) { try $0.scalar() }
		XCTAssertEqual(count, 1)

		// A caller's key with the same text is a different key
		XCTAssertFalse(db.removeCachedStatement(forKey: Self.countSQL.description))
		XCTAssertThrowsError(try db.withCachedStatement(forKey: Self.countSQL.description) { _ in })

		// Removing all cached statements includes static SQL, which is compiled again when next used
		db.removeAllCachedStatements()
		let recount: Int = try db.withCachedStatement(sql: Self.countSQL) { try $0.scalar() }
		XCTAssertEqual(recount, 1)
	}

	func testStaticSQLCompilationErrorIsNotCached() throws {
		let db = try Database()
		XCTAssertThrowsError(try db.withCachedStatement(sql: "select * from missing;") { _ in })

		// The table now exists, so the statement compiles
		try db.execute(sql: "create table missing(a);")
		for _ in 1...2 {
			XCTAssertNoThrow(try db.withCachedStatement(sql: "select * from missing;") { _ in })
		}
		XCTAssertThrowsError(try db.withCachedStatement(sql: "") { _ in })
	}

	func testEmptySQL() throws {
		let db = try Database()
		XCTAssertThrowsError(try db.prepare(sql: ""))
		XCTAssertThrowsError(try db.prepare(sql: "  -- comment"))
		XCTAssertThrowsError(try db.cacheStatement(sql: "", forKey: "empty"))
	}

	func testRemoveAllCachedStatements() throws {
		let db = try Database()
		try db.cacheStatement(sql: "select 1;", forKey: "one")
		try db.cacheStatement(sql: "select 2;", forKey: "two")

		let two: Int = try db.withCachedStatement(forKey: "two") { statement in
			db.removeAllCachedStatements()
			// A statement in use remains usable
			return try statement.scalar()
		}
		XCTAssertEqual(two, 2)

		XCTAssertThrowsError(try db.withCachedStatement(forKey: "one") { _ in })
		XCTAssertThrowsError(try db.withCachedStatement(forKey: "two") { _ in })
		XCTAssertFalse(db.removeCachedStatement(forKey: "one"))
	}
}
