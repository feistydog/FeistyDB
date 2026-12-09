//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import XCTest
@testable import FeistyDB

#if ENABLE_DATABASE_CONCURRENCY

@available(macOS 12.0, iOS 15.0, tvOS 15.0, watchOS 8.0, *)
extension DatabaseActor {
	/// Inserts a row into `t1` and returns its rowid, demonstrating isolated access to `database`
	func insertRow(_ value: Int) throws -> Int64 {
		try database.execute(sql: "insert into t1(a) values (?);", parameterValues: [value])
		return database.lastInsertRowid
	}
}

@available(macOS 12.0, iOS 15.0, tvOS 15.0, watchOS 8.0, *)
final class DatabaseActorTests: XCTestCase {
	/// Counts commit and rollback hook invocations; hooks run while the actor is isolated
	final class HookCounts: @unchecked Sendable {
		private let lock = NSLock()
		private var _commits = 0
		private var _rollbacks = 0
		var commits: Int { lock.withLock { _commits } }
		var rollbacks: Int { lock.withLock { _rollbacks } }
		func commit() { lock.withLock { _commits += 1 } }
		func rollback() { lock.withLock { _rollbacks += 1 } }
	}

	struct TestError: Error {}

	final class Item {   // deliberately not Sendable
		var value: Int
		init(value: Int) { self.value = value }
	}

	override class func setUp() {
		super.setUp()
		// Initialize FeistyDB
		try! FeistyDB.initialize()
	}

	/// Creates an actor with table `t1` and commit/rollback hooks installed after setup
	func makeActorWithHooks() throws -> (DatabaseActor, HookCounts) {
		let database = try Database()
		try database.execute(sql: "create table t1(a);")
		let counts = HookCounts()
		database.setCommitHook { counts.commit(); return true }
		database.setRollbackHook { counts.rollback() }
		return (DatabaseActor(database: database), counts)
	}

	func rowCount(_ dbActor: DatabaseActor) async throws -> Int {
		try await dbActor.perform { db in try db.prepare(sql: "select count(*) from t1;").front() }
	}

	func isInAutocommitMode(_ dbActor: DatabaseActor) async -> Bool {
		await dbActor.perform { db in db.isInAutocommitMode }
	}

	func testPerformReturnsNonSendable() async throws {
		let dbActor = try DatabaseActor()
		let item = try await dbActor.perform { db in
			let value: Int = try db.prepare(sql: "select 42;").front()
			return Item(value: value)
		}
		XCTAssertEqual(item.value, 42)
	}

	func testPerformRethrows() async throws {
		let dbActor = try DatabaseActor()
		do {
			try await dbActor.perform { _ in throw TestError() }
			XCTFail("perform should rethrow")
		} catch is TestError {}
	}

	func testIsolatedExtension() async throws {
		let (dbActor, counts) = try makeActorWithHooks()
		let first = try await dbActor.insertRow(1)
		let second = try await dbActor.insertRow(2)
		XCTAssertEqual(first, 1)
		XCTAssertEqual(second, 2)
		XCTAssertEqual(counts.commits, 2)
		let count = try await rowCount(dbActor)
		XCTAssertEqual(count, 2)
	}

	func testTransactionCommits() async throws {
		let (dbActor, counts) = try makeActorWithHooks()
		let changes = try await dbActor.transaction { db, _ in
			try db.execute(sql: "insert into t1(a) values (1), (2), (3);")
			return db.changes
		}
		XCTAssertEqual(changes, 3)
		XCTAssertEqual(counts.commits, 1)
		XCTAssertEqual(counts.rollbacks, 0)
		let inAutocommit = await isInAutocommitMode(dbActor)
		XCTAssertTrue(inAutocommit)
		let count = try await rowCount(dbActor)
		XCTAssertEqual(count, 3)
	}

	func testTransactionRollsBack() async throws {
		let (dbActor, counts) = try makeActorWithHooks()
		let item = try await dbActor.transaction(type: .immediate) { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
			action = .rollback
			return Item(value: 42)
		}
		XCTAssertEqual(item.value, 42)
		XCTAssertEqual(counts.commits, 0)
		XCTAssertEqual(counts.rollbacks, 1)
		let inAutocommit = await isInAutocommitMode(dbActor)
		XCTAssertTrue(inAutocommit)
		let count = try await rowCount(dbActor)
		XCTAssertEqual(count, 0)
	}

	func testTransactionThrowRollsBack() async throws {
		let (dbActor, counts) = try makeActorWithHooks()
		do {
			try await dbActor.transaction { db, _ in
				try db.execute(sql: "insert into t1(a) values (1);")
				throw TestError()
			}
			XCTFail("transaction should rethrow")
		} catch is TestError {}
		XCTAssertEqual(counts.commits, 0)
		XCTAssertEqual(counts.rollbacks, 1)
		let inAutocommit = await isInAutocommitMode(dbActor)
		XCTAssertTrue(inAutocommit)
		let count = try await rowCount(dbActor)
		XCTAssertEqual(count, 0)
	}

	func testSavepointReleaseCommits() async throws {
		let (dbActor, counts) = try makeActorWithHooks()
		let item = try await dbActor.savepoint { db, _ in
			try db.execute(sql: "insert into t1(a) values (1);")
			return Item(value: 42)
		}
		XCTAssertEqual(item.value, 42)
		XCTAssertEqual(counts.commits, 1)
		XCTAssertEqual(counts.rollbacks, 0)
		let inAutocommit = await isInAutocommitMode(dbActor)
		XCTAssertTrue(inAutocommit)
		let count = try await rowCount(dbActor)
		XCTAssertEqual(count, 1)
	}

	func testSavepointRollsBack() async throws {
		let (dbActor, counts) = try makeActorWithHooks()
		try await dbActor.savepoint { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
			action = .rollback
		}
		XCTAssertEqual(counts.commits, 0)
		XCTAssertEqual(counts.rollbacks, 1)
		let inAutocommit = await isInAutocommitMode(dbActor)
		XCTAssertTrue(inAutocommit)
		let count = try await rowCount(dbActor)
		XCTAssertEqual(count, 0)
	}

	func testSavepointThrowRollsBack() async throws {
		let (dbActor, counts) = try makeActorWithHooks()
		do {
			try await dbActor.savepoint { db, _ in
				try db.execute(sql: "insert into t1(a) values (1);")
				throw TestError()
			}
			XCTFail("savepoint should rethrow")
		} catch is TestError {}
		XCTAssertEqual(counts.commits, 0)
		XCTAssertEqual(counts.rollbacks, 1)
		let inAutocommit = await isInAutocommitMode(dbActor)
		XCTAssertTrue(inAutocommit)
		let count = try await rowCount(dbActor)
		XCTAssertEqual(count, 0)
	}

	func testReadTransaction() async throws {
		let (dbActor, counts) = try makeActorWithHooks()
		try await dbActor.perform { db in try db.execute(sql: "insert into t1(a) values (1), (2), (3);") }
		let baseline = counts.commits

		// Returns a value computed from a consistent snapshot
		let total: Int = try await dbActor.readTransaction { db in
			try db.prepare(sql: "select sum(a) from t1;").front()
		}
		XCTAssertEqual(total, 6)

		// Changes made in a read transaction are discarded
		try await dbActor.readTransaction { db in
			try db.execute(sql: "insert into t1(a) values (4);")
		}
		XCTAssertEqual(counts.commits, baseline)
		let count = try await rowCount(dbActor)
		XCTAssertEqual(count, 3)

		// Errors are rethrown and the transaction is ended
		do {
			try await dbActor.readTransaction { _ in throw TestError() }
			XCTFail("readTransaction should rethrow")
		} catch is TestError {}
		let inAutocommit = await isInAutocommitMode(dbActor)
		XCTAssertTrue(inAutocommit)
	}

	func testInitWithURL() async throws {
		let url = URL(fileURLWithPath: NSTemporaryDirectory()).appendingPathComponent(UUID().uuidString)
		addTeardownBlock {
			try? FileManager.default.removeItem(at: url)
		}

		do {
			let dbActor = try DatabaseActor(url: url)
			try await dbActor.perform { db in
				try db.execute(sql: "create table t1(a);")
				try db.execute(sql: "insert into t1(a) values (1);")
			}
		}

		// The data persists in the file
		let dbActor = try DatabaseActor(url: url)
		let count = try await rowCount(dbActor)
		XCTAssertEqual(count, 1)
	}

	/// Many concurrent calls must be serialized: each transaction's insert and
	/// `lastInsertRowid` read happen without another call running in between.
	func testConcurrentTransactions() async throws {
		let (dbActor, counts) = try makeActorWithHooks()

		let taskCount = 200
		let rowids = try await withThrowingTaskGroup(of: Int64.self) { group in
			for i in 0 ..< taskCount {
				group.addTask {
					if i.isMultiple(of: 2) {
						return try await dbActor.transaction { db, _ in
							try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [i])
							return db.lastInsertRowid
						}
					} else {
						return try await dbActor.insertRow(i)
					}
				}
			}
			var rowids = Set<Int64>()
			for try await rowid in group {
				rowids.insert(rowid)
			}
			return rowids
		}

		XCTAssertEqual(rowids, Set(1 ... Int64(taskCount)))
		XCTAssertEqual(counts.commits, taskCount)
		let count = try await rowCount(dbActor)
		XCTAssertEqual(count, taskCount)
	}
}

#endif
