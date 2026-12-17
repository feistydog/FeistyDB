//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import XCTest
@testable import FeistyDB

/// Compile-time check that `T` conforms to `Sendable`
private func requireSendable<T: Sendable>(_: T.Type) {}

#if ENABLE_DATABASE_CONCURRENCY

@available(macOS 12.0, iOS 15.0, tvOS 15.0, watchOS 8.0, *)
final class DatabaseQueueTests: XCTestCase {
	/// Returns a URL for a unique database file that is removed (with its WAL and SHM files) after the test
	func temporaryDatabaseURL() -> URL {
		let url = URL(fileURLWithPath: NSTemporaryDirectory()).appendingPathComponent(UUID().uuidString)
		addTeardownBlock {
			for suffix in ["", "-wal", "-shm"] {
				try? FileManager.default.removeItem(atPath: url.path + suffix)
			}
		}
		return url
	}

	func testQueuesAreSendable() {
		requireSendable(DatabaseQueue.self)
		requireSendable(DatabaseReadQueue.self)
		requireSendable(DatabaseValue.self)
		requireSendable(Database.TransactionAction.self)
		requireSendable(Database.SavepointAction.self)
	}

	final class Item {   // deliberately not Sendable
		var value: Int
		init(value: Int) { self.value = value }
	}

	func testSyncReturnsNonSendable() throws {
		let dbQueue = try DatabaseQueue(label: "test")
		let item = try dbQueue.sync { db in
			let value: Int = try db.prepare(sql: "select 42;").scalar()
			return Item(value: value)
		}
		XCTAssertEqual(item.value, 42)
	}

	func testPerformReturnsNonSendable() async throws {
		let dbQueue = try DatabaseQueue(label: "test")
		let item = try await dbQueue.perform { db in
			let value: Int = try db.prepare(sql: "select 42;").scalar()
			return Item(value: value)
		}
		XCTAssertEqual(item.value, 42)
	}

	func testTransactionReturnsValue() throws {
		let dbQueue = try DatabaseQueue(label: "test")
		let result = try dbQueue.transaction { db, _ in
			try db.execute(sql: "create table t1(a);")
			try db.execute(sql: "insert into t1(a) values (1), (2), (3);")
			return db.changes
		}
		XCTAssertEqual(result, 3)
	}

	func testTransactionReturnsNonSendable() async throws {
		let dbQueue = try DatabaseQueue(label: "test")
		let item = try await dbQueue.performTransaction { db, action in
			let value: Int = try db.prepare(sql: "select 42;").scalar()
			action = .rollback
			return Item(value: value)
		}
		XCTAssertEqual(item.value, 42)
	}

	func testQueueSavepointRollbackEndsTransaction() throws {
		let dbQueue = try DatabaseQueue(label: "test")
		try dbQueue.sync { db in try db.execute(sql: "create table t1(a);") }

		try dbQueue.savepoint { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
			action = .rollback
		}

		let inAutocommit = dbQueue.sync { db in db.isInAutocommitMode }
		XCTAssertTrue(inAutocommit)
		try dbQueue.transaction { _, _ in }   // fails if the savepoint left a transaction open

		let count: Int = try dbQueue.sync { db in try db.prepare(sql: "select count(*) from t1;").scalar() }
		XCTAssertEqual(count, 0)
	}

	func testAsyncTransactionCompletionReceivesValue() async throws {
		let dbQueue = try DatabaseQueue(label: "test")
		let expectation = expectation(description: "completion called")

		dbQueue.asyncTransaction({ db, _ in
			try db.execute(sql: "create table t1(a);")
			return "done"
		}, completion: { result in
			XCTAssertEqual(try? result.get(), "done")
			expectation.fulfill()
		})

		await fulfillment(of: [expectation], timeout: 5)
	}

	/// Many concurrent `perform` calls must be serialized: each block's insert and
	/// `lastInsertRowid` read happen without another block running in between.
	func testConcurrentPerform() async throws {
		let dbQueue = try DatabaseQueue(label: "test")
		try await dbQueue.perform { db in
			try db.execute(sql: "create table t1(a);")
		}

		let taskCount = 200
		let rowids = try await withThrowingTaskGroup(of: Int64.self) { group in
			for i in 0 ..< taskCount {
				group.addTask {
					try await dbQueue.perform { db in
						try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [i])
						return db.lastInsertRowid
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

		let count: Int = try await dbQueue.perform { db in
			try db.prepare(sql: "select count(*) from t1;").scalar()
		}
		XCTAssertEqual(count, taskCount)
	}

	/// The synchronous API must be usable from arbitrary threads.
	func testSyncFromDetachedTasks() async throws {
		let dbQueue = try DatabaseQueue(label: "test")
		try dbQueue.sync { db in
			try db.execute(sql: "create table t1(a);")
		}

		var tasks: [Task<Void, Swift.Error>] = []
		for i in 0 ..< 50 {
			tasks.append(Task.detached { [i] in
				try dbQueue.sync { db in
					try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [i])
				}
			})
		}
		for task in tasks {
			try await task.value
		}

		let count: Int = try dbQueue.sync { db in
			try db.prepare(sql: "select count(*) from t1;").scalar()
		}
		XCTAssertEqual(count, 50)
	}

	func testAsyncCompletionHandler() async throws {
		let dbQueue = try DatabaseQueue(label: "test")
		let expectation = expectation(description: "completion called")

		dbQueue.async({ db in
			try db.execute(sql: "create table t1(a);")
			try db.execute(sql: "insert into t1(a) values (1);")
			let count: Int = try db.prepare(sql: "select count(*) from t1;").scalar()
			return count
		}, completion: { result in
			XCTAssertEqual(try? result.get(), 1)
			expectation.fulfill()
		})

		await fulfillment(of: [expectation], timeout: 5)
	}

	func testPerformTransaction() async throws {
		let dbQueue = try DatabaseQueue(label: "test")
		try await dbQueue.perform { db in
			try db.execute(sql: "create table t1(a);")
		}

		// Commit (the default action)
		try await dbQueue.performTransaction { db, _ in
			try db.execute(sql: "insert into t1(a) values (1);")
		}

		// Explicit rollback
		try await dbQueue.performTransaction { db, action in
			try db.execute(sql: "insert into t1(a) values (2);")
			action = .rollback
		}

		// Thrown error rolls back and is rethrown
		struct TestError: Swift.Error {}
		do {
			try await dbQueue.performTransaction { db, _ in
				try db.execute(sql: "insert into t1(a) values (3);")
				throw TestError()
			}
			XCTFail("Expected error to be rethrown")
		} catch is TestError {
		}

		let values: [Int] = try await dbQueue.perform { db in
			try db.prepare(sql: "select a from t1 order by a;").column(0)
		}
		XCTAssertEqual(values, [1])
	}

	func testPerformSavepoint() async throws {
		let dbQueue = try DatabaseQueue(label: "test")
		try await dbQueue.perform { db in
			try db.execute(sql: "create table t1(a);")
		}

		try await dbQueue.performSavepoint { db, _ in
			try db.execute(sql: "insert into t1(a) values (1);")
		}
		try await dbQueue.performSavepoint { db, action in
			try db.execute(sql: "insert into t1(a) values (2);")
			action = .rollback
		}

		let values: [Int] = try await dbQueue.perform { db in
			try db.prepare(sql: "select a from t1 order by a;").column(0)
		}
		XCTAssertEqual(values, [1])
	}

	/// Read queues running concurrently with a write queue on a WAL database
	/// must only ever see committed transactions.
	func testReadQueuesWithConcurrentWrites() async throws {
		let dbQueue = try DatabaseQueue(url: temporaryDatabaseURL(), label: "write")
		try await dbQueue.perform { db in
			let mode: String = try db.prepare(sql: "pragma journal_mode=wal;").scalar()
			XCTAssertEqual(mode, "wal")
			try db.execute(sql: "create table t1(a);")
			// A reader that sees the WAL-index header mid-update briefly takes
			// the write lock to reread it, so the writer can see SQLITE_BUSY
			try db.setBusyTimeout(milliseconds: 1000)
		}

		let readQueues = try (0 ..< 4).map { i in
			try DatabaseReadQueue(writeQueue: dbQueue, label: "read \(i)")
		}

		let batchCount = 20
		let batchSize = 10

		try await withThrowingTaskGroup(of: Void.self) { group in
			// Writer: inserts rows in batches, one transaction per batch
			group.addTask {
				for batch in 0 ..< batchCount {
					try await dbQueue.performTransaction { db, _ in
						for i in 0 ..< batchSize {
							try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [batch * batchSize + i])
						}
					}
				}
			}

			// Readers: a partially written batch must never be visible
			for readQueue in readQueues {
				group.addTask {
					for _ in 0 ..< 50 {
						let count: Int = try await readQueue.perform { db in
							try db.prepare(sql: "select count(*) from t1;").scalar()
						}
						XCTAssertEqual(count % batchSize, 0, "Read queue saw an uncommitted transaction")
					}
				}
			}

			try await group.waitForAll()
		}

		// After all writes, every read queue sees all rows
		for readQueue in readQueues {
			let count: Int = try await readQueue.performReadTransaction { db in
				try db.prepare(sql: "select count(*) from t1;").scalar()
			}
			XCTAssertEqual(count, batchCount * batchSize)
		}
	}

	func testQueueSavepointRollbackDoesNotInvokeCommitHook() throws {
		let dbQueue = try DatabaseQueue(label: "test")
		try dbQueue.sync { db in
			try db.execute(sql: "create table t1(a);")
			db.setCommitHook { false }
		}

		try dbQueue.savepoint { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
			action = .rollback
		}
		XCTAssertTrue(dbQueue.sync { $0.isInAutocommitMode })

		XCTAssertThrowsError(try dbQueue.savepoint { db, _ in
			try db.execute(sql: "insert into t1(a) values (2);")
		})
		XCTAssertTrue(dbQueue.sync { $0.isInAutocommitMode })

		let count: Int = try dbQueue.sync { db in
			db.removeCommitHook()
			return try db.prepare(sql: "select count(*) from t1;").scalar()
		}
		XCTAssertEqual(count, 0)
	}

	/// Counts commit and rollback hook invocations; hooks run on the database queue
	final class HookCounts: @unchecked Sendable {
		private let lock = NSLock()
		private var _commits = 0
		private var _rollbacks = 0
		var commits: Int { lock.withLock { _commits } }
		var rollbacks: Int { lock.withLock { _rollbacks } }
		func commit() { lock.withLock { _commits += 1 } }
		func rollback() { lock.withLock { _rollbacks += 1 } }
	}

	/// Creates a queue with table `t1` and commit/rollback hooks installed after setup
	func makeQueueWithHooks() throws -> (DatabaseQueue, HookCounts) {
		let dbQueue = try DatabaseQueue(label: "test")
		let counts = HookCounts()
		try dbQueue.sync { db in
			try db.execute(sql: "create table t1(a);")
			db.setCommitHook { counts.commit(); return true }
			db.setRollbackHook { counts.rollback() }
		}
		return (dbQueue, counts)
	}

	func rowCount(_ dbQueue: DatabaseQueue) throws -> Int {
		try dbQueue.sync { db in try db.prepare(sql: "select count(*) from t1;").scalar() }
	}

	func testQueueReadTransaction() async throws {
		let (dbQueue, counts) = try makeQueueWithHooks()
		try dbQueue.sync { db in try db.execute(sql: "insert into t1(a) values (1), (2), (3);") }
		let baseline = counts.commits

		// Returns a value computed from a consistent snapshot
		let total: Int = try dbQueue.readTransaction { db in
			try db.prepare(sql: "select sum(a) from t1;").scalar()
		}
		XCTAssertEqual(total, 6)

		// Changes made in a read transaction are discarded
		try dbQueue.readTransaction { db in
			try db.execute(sql: "insert into t1(a) values (4);")
		}
		XCTAssertEqual(try rowCount(dbQueue), 3)
		XCTAssertEqual(counts.commits, baseline)

		// Async variants
		let count = try await dbQueue.performReadTransaction { db -> Int in
			try db.prepare(sql: "select count(*) from t1;").scalar()
		}
		XCTAssertEqual(count, 3)

		let expectation = expectation(description: "completion called")
		dbQueue.asyncReadTransaction({ db -> Int in
			try db.prepare(sql: "select max(a) from t1;").scalar()
		}, completion: { result in
			XCTAssertEqual(try? result.get(), 3)
			expectation.fulfill()
		})
		await fulfillment(of: [expectation], timeout: 5)

		XCTAssertTrue(dbQueue.sync { $0.isInAutocommitMode })
	}

	func testQueueTransactionCommits() throws {
		let (dbQueue, counts) = try makeQueueWithHooks()
		try dbQueue.transaction { db, _ in
			try db.execute(sql: "insert into t1(a) values (1);")
		}
		XCTAssertEqual(counts.commits, 1)
		XCTAssertEqual(counts.rollbacks, 0)
		XCTAssertTrue(dbQueue.sync { $0.isInAutocommitMode })
		XCTAssertEqual(try rowCount(dbQueue), 1)
	}

	func testQueueTransactionRollsBack() throws {
		let (dbQueue, counts) = try makeQueueWithHooks()
		try dbQueue.transaction { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
			action = .rollback
		}
		XCTAssertEqual(counts.commits, 0)
		XCTAssertEqual(counts.rollbacks, 1)
		XCTAssertTrue(dbQueue.sync { $0.isInAutocommitMode })
		XCTAssertEqual(try rowCount(dbQueue), 0)
	}

	func testQueueSavepointReleaseCommits() throws {
		let (dbQueue, counts) = try makeQueueWithHooks()
		try dbQueue.savepoint { db, _ in
			try db.execute(sql: "insert into t1(a) values (1);")
		}
		XCTAssertEqual(counts.commits, 1)
		XCTAssertEqual(counts.rollbacks, 0)
		XCTAssertTrue(dbQueue.sync { $0.isInAutocommitMode })
		XCTAssertEqual(try rowCount(dbQueue), 1)
	}

	func testQueueSavepointRollsBack() throws {
		let (dbQueue, counts) = try makeQueueWithHooks()
		try dbQueue.savepoint { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
			action = .rollback
		}
		XCTAssertEqual(counts.commits, 0)
		XCTAssertEqual(counts.rollbacks, 1)
		XCTAssertTrue(dbQueue.sync { $0.isInAutocommitMode })
		XCTAssertEqual(try rowCount(dbQueue), 0)
	}
}

#endif
