//
// SPDX-FileCopyrightText: 2015 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import XCTest
import CSQLite
@testable import FeistyDB

/// The directory in which tests create database files.
///
/// On WASI the runtime exposes only some host directories to the tests, which may not include
/// the temporary directory.
let testFileDirectory: URL = {
#if os(WASI)
	URL(fileURLWithPath: FileManager.default.currentDirectoryPath)
#else
	URL(fileURLWithPath: NSTemporaryDirectory())
#endif
}()

/// Skips the current test on WASI, where SQLite doesn't support WAL mode because it lacks shared memory.
func skipUnlessWALIsSupported() throws {
#if os(WASI)
	throw XCTSkip("SQLite doesn't support WAL mode on WASI")
#endif
}

class FeistyDBTests: XCTestCase {
	/// Creates a URL for a temporary file on disk. Registers a teardown block to
	/// delete a file at that URL (if one exists) during test teardown.
	func temporaryFileURL() -> URL {
		// Create a URL for an unique file in the test file directory.
		let filename = UUID().uuidString
		let fileURL = testFileDirectory.appendingPathComponent(filename)

		// Add a teardown block to delete any file at `fileURL`.
		addTeardownBlock {
			do {
				let fileManager = FileManager.default
				// Check that the file exists before trying to delete it.
				if fileManager.fileExists(atPath: fileURL.path) {
					// Perform the deletion.
					try fileManager.removeItem(at: fileURL)
					// Verify that the file no longer exists after the deletion.
					XCTAssertFalse(fileManager.fileExists(atPath: fileURL.path))
				}
			} catch {
				// Treat any errors during file deletion as a test failure.
				XCTFail("Error while deleting temporary file: \(error)")
			}
		}

		// Return the temporary file URL for use in a test method.
		return fileURL
	}

	func testSQLiteKeywords() {
		XCTAssertTrue(SQLite.isKeyword("BEGIN"))
		XCTAssertTrue(SQLite.isKeyword("begin"))
		XCTAssertTrue(SQLite.isKeyword("BeGiN"))
		XCTAssertFalse(SQLite.isKeyword("BEGINNING"))
	}

	func testSQLiteCompileOptions() {
		// SQLite always reports its threading mode
		XCTAssertTrue(SQLite.isCompileOptionUsed("THREADSAFE"))
		XCTAssertTrue(SQLite.isCompileOptionUsed("SQLITE_THREADSAFE"))
		XCTAssertFalse(SQLite.isCompileOptionUsed("NOT_A_COMPILE_OPTION"))
		XCTAssertTrue(SQLite.compileOptions.contains { $0.hasPrefix("THREADSAFE=") })
	}

	func testDatabaseValueLiterals() {
		var v: DatabaseValue
		v = nil
		v = 100
		v = 10.0
		v = "lulu"
		v = false
		_ = v
	}

	func testDatabaseValueEquality() {
		XCTAssertEqual(DatabaseValue.null, .null)
		XCTAssertEqual(DatabaseValue.integer(1), .integer(1))
		XCTAssertEqual(DatabaseValue.float(1.5), .float(1.5))
		XCTAssertEqual(DatabaseValue.text("a"), .text("a"))
		XCTAssertEqual(DatabaseValue.blob(Data([1, 2])), .blob(Data([1, 2])))

		XCTAssertNotEqual(DatabaseValue.null, .integer(0))
		XCTAssertNotEqual(DatabaseValue.integer(1), .float(1))
		XCTAssertNotEqual(DatabaseValue.text("1"), .integer(1))
		XCTAssertNotEqual(DatabaseValue.text(""), .blob(Data()))
		XCTAssertNotEqual(DatabaseValue.float(.nan), .float(.nan))

		// Equality must not depend on whether collections share storage
		let a: [DatabaseValue] = [.integer(1), .null]
		XCTAssertEqual(a, a)
		XCTAssertEqual(a, [.integer(1), .null])
		XCTAssertTrue(a.contains(.null))
		XCTAssertEqual(a.firstIndex(of: .null), 1)

		let row: [String: DatabaseValue] = ["a": .integer(1), "b": .null]
		XCTAssertEqual(row, ["a": .integer(1), "b": .null])

		let set: Set<DatabaseValue> = [.null, .null, .integer(1), .float(1), .text("1")]
		XCTAssertEqual(set.count, 4)
	}

	func testNullRoundTrip() throws {
		let db = try Database()
		XCTAssertEqual(try db.prepare(sql: "SELECT NULL;").firstRow()?.value(at: 0), DatabaseValue.null)

		let statement = try db.prepare(sql: "SELECT ?;")
		try statement.bind(value: DatabaseValue.null, toParameter: 1)
		XCTAssertEqual(try statement.firstRow()?.value(at: 0), DatabaseValue.null)
	}

	func testScalarNullAndNoRows() throws {
		let db = try Database()
		func nullResult() throws -> Statement { try db.prepare(sql: "SELECT NULL;") }
		func noRows() throws -> Statement { try db.prepare(sql: "SELECT 1 WHERE 0;") }

		// DatabaseValue: null is a value
		XCTAssertEqual(try nullResult().scalar() as DatabaseValue?, DatabaseValue.null)
		XCTAssertEqual(try nullResult().scalar() as DatabaseValue, DatabaseValue.null)
		XCTAssertNil(try noRows().scalar() as DatabaseValue?)
		XCTAssertThrowsError(try noRows().scalar() as DatabaseValue)

		// ColumnConvertible: null is nil
		XCTAssertNil(try nullResult().scalar() as Int?)
		XCTAssertThrowsError(try nullResult().scalar() as Int)
		XCTAssertNil(try noRows().scalar() as Int?)
		XCTAssertThrowsError(try noRows().scalar() as Int)

		// ColumnConverter: null is nil
		XCTAssertNil(try nullResult().scalar(using: ColumnConverter<Int>.default) as Int?)
		XCTAssertThrowsError(try nullResult().scalar(using: ColumnConverter<Int>.default) as Int)
		XCTAssertNil(try noRows().scalar(using: ColumnConverter<Int>.default) as Int?)
		XCTAssertThrowsError(try noRows().scalar(using: ColumnConverter<Int>.default) as Int)
	}

	func testRowAfterReset() throws {
		let db = try Database()
		let statement = try db.prepare(sql: "SELECT 42 AS a;")
		let row = try XCTUnwrap(statement.nextRow())
		XCTAssertEqual(row.columnCount, 1)
		XCTAssertEqual(try row.value(at: 0), DatabaseValue.integer(42))

		try statement.reset()
		assertNoCurrentRow(row)
	}

	func testRowAfterLastRow() throws {
		let db = try Database()
		let statement = try db.prepare(sql: "SELECT 42 AS a;")
		let row = try XCTUnwrap(statement.nextRow())
		XCTAssertEqual(row.columnCount, 1)
		XCTAssertEqual(try row.value(at: 0), DatabaseValue.integer(42))

		XCTAssertNil(try statement.nextRow())
		assertNoCurrentRow(row)
	}

	/// Asserts that `row` reports no columns and that every indexed read throws because
	/// the statement has no current row, rather than treating the absent row as SQL NULL.
	private func assertNoCurrentRow(_ row: Row, file: StaticString = #filePath, line: UInt = #line) {
		XCTAssertEqual(row.columnCount, 0, file: file, line: line)
		XCTAssertTrue(row.values().isEmpty, file: file, line: line)
		XCTAssertTrue(row.isEmpty, file: file, line: line)

		func assertThrowsNoCurrentRow<T>(_ read: () throws -> T, _ description: String) {
			XCTAssertThrowsError(try read(), description, file: file, line: line) { error in
				XCTAssertEqual((error as? DatabaseError)?.message, "Statement has no current row", description, file: file, line: line)
			}
		}

		assertThrowsNoCurrentRow({ () throws -> DatabaseValue in try row.value(at: 0) }, "DatabaseValue")
		assertThrowsNoCurrentRow({ () throws -> Int in try row.value(at: 0) }, "ColumnConvertible")
		assertThrowsNoCurrentRow({ () throws -> Int? in try row.value(at: 0) }, "Optional ColumnConvertible")
		assertThrowsNoCurrentRow({ () throws -> Int in try row.value(at: 0, using: ColumnConverter<Int>.default) }, "ColumnConverter")
		assertThrowsNoCurrentRow({ () throws -> Int? in try row.value(at: 0, using: ColumnConverter<Int>.default) }, "Optional ColumnConverter")
	}

	func testIncrementalBLOB() throws {
		let db = try Database()
		try db.execute(sql: "create table t(b);")
		try db.execute(sql: "insert into t(b) values (zeroblob(4));")
		let rowid = db.lastInsertRowid

		let bytes: [UInt8] = [1, 2, 3, 4]
		do {
			let blob = try db.openBLOB(table: "t", column: "b", row: rowid, readOnly: false)
			XCTAssertEqual(blob.length, 4)
			try bytes.withUnsafeBytes { try blob.write($0.baseAddress!, length: 4, at: 0) }
		}

		let stored: Data = try db.prepare(sql: "select b from t;").scalar()
		XCTAssertEqual(stored, Data(bytes))

		let blob = try db.openBLOB(table: "t", column: "b", row: rowid, schema: "main", readOnly: true)
		var read = [UInt8](repeating: 0, count: 2)
		try read.withUnsafeMutableBytes { try blob.read($0.baseAddress!, length: 2, at: 2) }
		XCTAssertEqual(read, [3, 4])

		// A read-only BLOB can't be written
		XCTAssertThrowsError(try bytes.withUnsafeBytes { try blob.write($0.baseAddress!, length: 4, at: 0) })

		// Bind a zero-filled BLOB
		let insert = try db.prepare(sql: "insert into t(b) values (?);")
		try insert.bindZeroBLOB(length: 3, toParameter: 1)
		try insert.execute()
		XCTAssertEqual(try db.prepare(sql: "select b from t where rowid = ?;").bind(parameterValues: [db.lastInsertRowid]).scalar() as Data, Data(count: 3))

		// Move the BLOB to another row
		try db.execute(sql: "insert into t(b) values (x'0506');")
		try blob.reopen(row: db.lastInsertRowid)
		XCTAssertEqual(blob.length, 2)
		try read.withUnsafeMutableBytes { try blob.read($0.baseAddress!, length: 2, at: 0) }
		XCTAssertEqual(read, [5, 6])
	}

	func testSavepointNamesAreQuoted() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")

		for name in ["plain", "it's", "say \"hi\"", "x'; DROP TABLE t1; --", "y\"; DROP TABLE t1; --"] {
			try db.begin(savepoint: name)
			try db.execute(sql: "insert into t1(a) values (1);")
			try db.rollback(toSavepoint: name)
			try db.release(savepoint: name)
		}

		// The names were not interpreted as SQL and every insert was rolled back
		let count: Int = try db.prepare(sql: "select count(*) from t1;").scalar()
		XCTAssertEqual(count, 0)
		XCTAssertTrue(db.isInAutocommitMode)

		XCTAssertThrowsError(try db.begin(savepoint: "a\0b"))
	}

	func testDatabase() {
		let db = try! Database()

		try! db.execute(sql: "create table t1(a, b);")

		let rowCount = 10

		for _ in 0..<rowCount {
			try! db.execute(sql: "insert into t1 default values;")
		}

		let count: Int = try! db.prepare(sql: "select count(*) from t1;").scalar()

		XCTAssertEqual(count, rowCount)
	}

	func testBatch() {
		let db = try! Database()

		try! db.batch(sql: "pragma application_id;")
		try! db.batch(sql: "pragma application_id; pragma foreign_keys;")

		XCTAssertThrowsError(try db.batch(sql: "lulu"))

		try! db.batch(sql: "pragma application_id;") { row in
			XCTAssertEqual(row.keys.count, 1)
			XCTAssertEqual(row["application_id"], "0")
		}
	}

	func testBatchWithSQLNull() throws {
		let db = try Database()
		var rows = [[String: String?]]()
		try db.batch(sql: "select null as a, 'x' as b;") { rows.append($0) }
		XCTAssertEqual(rows.count, 1)
		XCTAssertEqual(rows[0].keys.sorted(), ["a", "b"])
		XCTAssertEqual(rows[0]["a"], .some(nil))
		XCTAssertEqual(rows[0]["b"], "x")
	}

	func testBatchWithInvalidUTF8() throws {
		let db = try Database()
		var rows = [[String: String?]]()
		try db.batch(sql: "select cast(x'ff' as text) as a;") { rows.append($0) }
		XCTAssertEqual(rows.count, 1)
		XCTAssertEqual(rows[0]["a"], "\u{FFFD}")
	}

	func testTextWithEmbeddedNullCharacter() throws {
		let db = try Database()

		// Reading as String and DatabaseValue
		let s: String = try db.prepare(sql: "select 'a' || char(0) || 'b';").scalar()
		XCTAssertEqual(s, "a\0b")
		let v: DatabaseValue = try db.prepare(sql: "select 'a' || char(0) || 'b';").scalar()
		XCTAssertEqual(v, .text("a\0b"))

		// Binding a String
		let n: Int = try db.prepare(sql: "select octet_length(?);").bind(parameterValues: ["a\0b"]).scalar()
		XCTAssertEqual(n, 3)

		// SQL function argument and result
		try db.addFunction("echo", arity: 1) { $0[0] }
		let e: String = try db.prepare(sql: "select echo('a' || char(0) || 'b');").scalar()
		XCTAssertEqual(e, "a\0b")
		let m: Int = try db.prepare(sql: "select octet_length(echo('a' || char(0) || 'b'));").scalar()
		XCTAssertEqual(m, 3)
	}

	func testIntegerConversionsOutOfRange() throws {
		let db = try Database()
		let statement = try db.prepare(sql: "select ?;")

		// Indexes beyond Int32.max throw instead of trapping
		XCTAssertThrowsError(try statement.bind(value: 1, toParameter: Int.max))
		XCTAssertThrowsError(try statement.bindNull(toParameter: Int.max))
		XCTAssertThrowsError(try statement.name(ofColumn: Int.max))
		XCTAssertThrowsError(try db.addFunction("f", arity: Int.max) { _ in .null })

		// A very long busy timeout is clamped
		XCTAssertNoThrow(try db.setBusyTimeout(milliseconds: Int.max))

		// Non-positive counts return no bytes
		XCTAssertEqual(try SQLite.randomBytes(count: -1), Data())
		XCTAssertEqual(try SQLite.randomBytes(count: 0), Data())
		XCTAssertEqual(try SQLite.randomBytes(count: 16).count, 16)
	}

	func testExplainChangesColumns() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a, b);")

		let statement = try db.prepare(sql: "select a, b from t1;")
		XCTAssertEqual(statement.columnCount, 2)
		XCTAssertEqual(try statement.index(ofColumn: "b"), 1)

		try statement.setExplainMode(.explainQueryPlan)
		XCTAssertEqual(statement.explainMode, .explainQueryPlan)
		// EXPLAIN QUERY PLAN returns id, parent, notused, and detail
		XCTAssertEqual(statement.columnCount, 4)
		XCTAssertEqual(try statement.index(ofColumn: "detail"), 3)
		XCTAssertThrowsError(try statement.index(ofColumn: "b"))
		var details = [String]()
		try statement.results { row in
			details.append(try row.value(named: "detail"))
		}
		XCTAssertFalse(details.isEmpty)

		try statement.reset()
		try statement.setExplainMode(.explain)
		// EXPLAIN returns addr, opcode, p1, p2, p3, p4, p5, and comment
		XCTAssertEqual(statement.columnCount, 8)

		try statement.setExplainMode(.normal)
		XCTAssertEqual(statement.explainMode, .normal)
		XCTAssertEqual(statement.columnCount, 2)
		XCTAssertEqual(try statement.index(ofColumn: "b"), 1)
	}

	func testIntegerColumnOutOfRange() throws {
		let db = try Database()

		XCTAssertThrowsError(try db.prepare(sql: "select 300;").scalar() as Int8)
		XCTAssertThrowsError(try db.prepare(sql: "select -1;").scalar() as UInt8)
		XCTAssertThrowsError(try db.prepare(sql: "select 40000;").scalar() as Int16)
		XCTAssertThrowsError(try db.prepare(sql: "select -1;").scalar() as UInt16)
		XCTAssertThrowsError(try db.prepare(sql: "select 3000000000;").scalar() as Int32)
		XCTAssertThrowsError(try db.prepare(sql: "select -1;").scalar() as UInt32)

		// Values in range still convert
		XCTAssertEqual(try db.prepare(sql: "select -128;").scalar() as Int8, -128)
		XCTAssertEqual(try db.prepare(sql: "select 255;").scalar() as UInt8, 255)

		// UInt and UInt64 round-trip through their bit patterns
		let statement = try db.prepare(sql: "select ?;")
		try statement.bind(value: UInt64.max, toParameter: 1)
		XCTAssertEqual(try statement.scalar() as UInt64, UInt64.max)
		try statement.reset()
		try statement.bind(value: UInt.max, toParameter: 1)
		XCTAssertEqual(try statement.scalar() as UInt, UInt.max)
	}

	func testConfiguration() throws {
		let db = try Database()

		for option in Database.ConfigurationOption.allCases {
			let original = try db.isEnabled(option)
			try db.setEnabled(!original, for: option)
			XCTAssertEqual(try db.isEnabled(option), !original, "\(option)")
			try db.setEnabled(original, for: option)
			XCTAssertEqual(try db.isEnabled(option), original, "\(option)")
		}

		// The option takes effect
		try db.batch(sql: "create table parent(id integer primary key); create table child(parent_id references parent(id));")
		try db.setEnabled(true, for: .foreignKeys)
		XCTAssertThrowsError(try db.execute(sql: "insert into child(parent_id) values (1);"))
		try db.setEnabled(false, for: .foreignKeys)
		try db.execute(sql: "insert into child(parent_id) values (1);")
	}

	func testLimits() throws {
		let db = try Database()
		let original = db.limit(of: .variableNumber)
		XCTAssertGreaterThan(original, 10)

		XCTAssertEqual(try db.setLimit(.variableNumber, to: 10), original)
		XCTAssertEqual(db.limit(of: .variableNumber), 10)
		XCTAssertThrowsError(try db.prepare(sql: "SELECT ?11;"))

		XCTAssertThrowsError(try db.setLimit(.variableNumber, to: -1))
		XCTAssertEqual(db.limit(of: .variableNumber), 10)
	}

	func testStatus() throws {
		let db = try Database()
		let status = try db.status(of: .schemaUsed)
		XCTAssertGreaterThanOrEqual(status.current, 0)
		XCTAssertGreaterThanOrEqual(status.highwater, 0)
	}

	func testParameterNamesInBindingErrors() throws {
		let db = try Database()
		// Parameter 1 is named, parameter 2 is anonymous, and parameter 3 is numbered
		let statement = try db.prepare(sql: "SELECT :name, ?, ?3;")

		// Strings longer than the length limit fail to bind with SQLITE_TOOBIG
		try db.setLimit(.length, to: 10)
		let tooLong = String(repeating: "x", count: 100)
		func message(_ block: () throws -> Void) -> String? {
			do {
				try block()
				return nil
			} catch let error as SQLiteError {
				return error.message
			} catch {
				return nil
			}
		}

		XCTAssertEqual(message { try statement.bind(value: tooLong, toParameter: ":name") }, "Error binding String to parameter \":name\" (1)")
		XCTAssertEqual(message { try statement.bind(value: tooLong, toParameter: 2) }, "Error binding String to parameter 2")
		XCTAssertEqual(message { try statement.bind(value: tooLong, toParameter: 3) }, "Error binding String to parameter \"?3\" (3)")
		XCTAssertEqual(message { try statement.bind(value: tooLong, toParameter: 99) }, "Error binding String to parameter 99")
	}

	func testBindNamedParameterCollections() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a, b);")

		// A homogeneous dictionary
		let values: [String: Int] = [":a": 1, ":b": 2]
		try db.execute(sql: "insert into t1(a, b) values (:a, :b);", parameters: values)

		// Ordered pairs
		let pairs: KeyValuePairs<String, String> = [":a": "x", ":b": "y"]
		try db.prepare(sql: "insert into t1(a, b) values (:a, :b);").bind(parameters: pairs).execute()

		let count: Int = try db.prepare(sql: "select count(*) from t1;").scalar()
		XCTAssertEqual(count, 2)
		let b: String = try db.prepare(sql: "select b from t1 where a = 'x';").scalar()
		XCTAssertEqual(b, "y")
	}

	func testInsert() {
		let db = try! Database()

		try! db.execute(sql: "create table t1(a text);")

		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: [1])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["feisty"])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: [2.5])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: [Data(count: 8)])

		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: [URL(fileURLWithPath: "/tmp")])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: [UUID()])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: [Date()])

		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: [DatabaseValue.null])
	}

#if canImport(ObjectiveC)
	func testSecureCodingSerialization() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")
		try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [SecureCodingPoint(x: 3, y: -4)])

		let value = try db.prepare(sql: "select a from t1;").firstRow()?.value(at: 0)
		guard case .blob = value else {
			return XCTFail("Expected a BLOB, got \(String(describing: value))")
		}

		let point: SecureCodingPoint = try db.prepare(sql: "select a from t1;").scalar()
		XCTAssertEqual(point.x, 3)
		XCTAssertEqual(point.y, -4)

		// Archives with a root object of another class are rejected
		// A class other than a property list type such as `NSString` is used, since
		// those are currently allowed by `NSKeyedUnarchiver` with a warning
		let segment = SecureCodingSegment(start: SecureCodingPoint(x: 1, y: 2), end: SecureCodingPoint(x: 3, y: 4))
		let other = try NSKeyedArchiver.archivedData(withRootObject: segment, requiringSecureCoding: true)
		XCTAssertThrowsError(try SecureCodingPoint.deserialize(from: .blob(other)))

		XCTAssertThrowsError(try SecureCodingPoint.deserialize(from: .blob(Data([1, 2, 3]))))
		XCTAssertThrowsError(try SecureCodingPoint.deserialize(from: .text("3,-4")))
	}

	func testSecureCodingSerializationWithNestedObject() throws {
		let segment = SecureCodingSegment(start: SecureCodingPoint(x: 1, y: 2), end: SecureCodingPoint(x: -3, y: 4))

		let db = try Database()
		try db.execute(sql: "create table t1(a);")
		try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [segment])

		// Only the root class is passed to the unarchiver; the nested points are
		// permitted by `decodeObject(of:forKey:)` in `init(coder:)`
		let result: SecureCodingSegment = try db.prepare(sql: "select a from t1;").scalar()
		XCTAssertEqual(result.start.x, 1)
		XCTAssertEqual(result.start.y, 2)
		XCTAssertEqual(result.end.x, -3)
		XCTAssertEqual(result.end.y, 4)

		// The nested class is not accepted as the root
		guard case let .blob(data) = segment.start.serialized() else {
			return XCTFail("Expected a BLOB")
		}
		XCTAssertThrowsError(try SecureCodingSegment.deserialize(from: .blob(data)))
	}

	func testNSNumberAndNSNull() throws {
		XCTAssertEqual(NSNumber(value: Int8(-8)).serialized(), .integer(-8))
		XCTAssertEqual(NSNumber(value: Int64.max).serialized(), .integer(.max))
		XCTAssertEqual(NSNumber(value: UInt32.max).serialized(), .integer(Int64(UInt32.max)))
		XCTAssertEqual(NSNumber(value: UInt64(Int64.max)).serialized(), .integer(.max))
		XCTAssertEqual(NSNumber(value: UInt64(Int64.max) + 1).serialized(), .float(Double(UInt64(Int64.max) + 1)))
		XCTAssertEqual(NSNumber(value: UInt64.max).serialized(), .float(Double(UInt64.max)))
		XCTAssertEqual(NSNumber(value: -1).serialized(), .integer(-1))
		XCTAssertEqual(NSNumber(value: Int64.min).serialized(), .integer(.min))
		XCTAssertEqual(NSNumber(value: true).serialized(), .integer(1))
		XCTAssertEqual(NSNumber(value: Float(1.5)).serialized(), .float(1.5))
		XCTAssertEqual(NSNumber(value: 2.25).serialized(), .float(2.25))

		XCTAssertEqual(try NSNumber.deserialize(from: .integer(42)), NSNumber(value: 42))
		XCTAssertEqual(try NSNumber.deserialize(from: .float(0.5)), NSNumber(value: 0.5))
		XCTAssertThrowsError(try NSNumber.deserialize(from: .text("42")))

		XCTAssertEqual(NSNull().serialized(), .null)
		XCTAssertNoThrow(try NSNull.deserialize(from: .null))
		XCTAssertThrowsError(try NSNull.deserialize(from: .integer(0)))

		let db = try Database()
		try db.execute(sql: "create table t1(a);")
		try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [NSNull()])
		XCTAssertEqual(try db.prepare(sql: "select a from t1;").firstRow()?.value(at: 0), DatabaseValue.null)
	}
#endif

	func testIteration() {
		let db = try! Database()

		try! db.execute(sql: "create table t1(a);")

		let rowCount = 10

		for i in 0..<rowCount {
			try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: [i]).execute()
		}

		let s = try! db.prepare(sql: "select * from t1;")
		var count = 0

		for row in s {
			for _ in row {
				XCTAssert(try! row.value(at: 0) as Int == count)
			}
			count += 1
		}

		XCTAssertEqual(count, rowCount)
	}

	func testHookContextsAreReleased() throws {
		final class Token {}

		weak var replaced: Token?
		weak var installed: Token?
		do {
			let db = try Database()
			try db.execute(sql: "create table t1(a);")

			do {
				let token = Token()
				replaced = token
				db.setCommitHook { _ = token; return true }
				db.setRollbackHook { _ = token }
				db.setUpdateHook { _, _, _, _ in _ = token }
				try db.setBusyHandler { _ in _ = token; return .fail }
			}
			XCTAssertNotNil(replaced)

			// Replacing a hook releases the previous one
			var commits = 0
			var updates = 0
			db.setCommitHook { commits += 1; return true }
			db.setUpdateHook { _, _, _, _ in updates += 1 }
			try db.setBusyTimeout(milliseconds: 10)
			XCTAssertNotNil(replaced)   // still held by the rollback hook
			db.removeRollbackHook()
			XCTAssertNil(replaced)

			// The replacement hooks are called
			try db.execute(sql: "insert into t1(a) values (1);")
			XCTAssertEqual(commits, 1)
			XCTAssertEqual(updates, 1)

			// Installed hooks are released with the database
			do {
				let token = Token()
				installed = token
				db.setRollbackHook { _ = token }
				try db.setBusyHandler { _ in _ = token; return .fail }
			}
		}
		XCTAssertNil(installed)
	}

	func testWALCommitHook() throws {
		try skipUnlessWALIsSupported()

		let url = temporaryFileURL()
		addTeardownBlock {
			try? FileManager.default.removeItem(atPath: url.path + "-wal")
			try? FileManager.default.removeItem(atPath: url.path + "-shm")
		}

		let db = try Database(url: url)
		let mode: String = try db.prepare(sql: "pragma journal_mode=wal;").scalar()
		XCTAssertEqual(mode, "wal")
		try db.execute(sql: "create table t1(a);")

		// SQLite installs its own hook for automatic checkpoints when a connection opens;
		// setting a hook must not treat SQLite's context as FeistyDB's
		var commits: [(String, Int)] = []
		var checkpointed = false
		db.setWALCommitHook { db, schema, pageCount in
			commits.append((schema, pageCount))
			// Checkpointing from inside the hook is permitted
			try db.walCheckpoint(schema: schema)
			checkpointed = true
		}

		try db.execute(sql: "insert into t1(a) values (1);")
		XCTAssertEqual(commits.count, 1)
		XCTAssertEqual(commits.first?.0, "main")
		XCTAssertGreaterThan(commits.first?.1 ?? 0, 0)
		XCTAssertTrue(checkpointed)

		// While a custom hook is installed SQLite reports automatic checkpoints as disabled
		var autocheckpoint: Int = try db.prepare(sql: "pragma wal_autocheckpoint;").scalar()
		XCTAssertEqual(autocheckpoint, 0)

		// Replacing the hook releases the previous one
		var replacementCalled = false
		db.setWALCommitHook { _, _, _ in
			replacementCalled = true
		}
		try db.execute(sql: "insert into t1(a) values (2);")
		XCTAssertTrue(replacementCalled)
		XCTAssertEqual(commits.count, 1)

		// Removing the hook leaves automatic checkpoints disabled
		replacementCalled = false
		db.removeWALCommitHook()
		autocheckpoint = try db.prepare(sql: "pragma wal_autocheckpoint;").scalar()
		XCTAssertEqual(autocheckpoint, 0)
		try db.execute(sql: "insert into t1(a) values (3);")
		XCTAssertFalse(replacementCalled)

		// Configuring automatic checkpoints replaces the hook
		replacementCalled = false
		db.setWALCommitHook { _, _, _ in
			replacementCalled = true
		}
		try db.setWALAutocheckpoint(pageCount: 1000)
		autocheckpoint = try db.prepare(sql: "pragma wal_autocheckpoint;").scalar()
		XCTAssertEqual(autocheckpoint, 1000)
		try db.execute(sql: "insert into t1(a) values (4);")
		XCTAssertFalse(replacementCalled)

		// Setting the pragma replaces the hook; removing it afterward must not crash
		db.setWALCommitHook { _, _, _ in }
		autocheckpoint = try db.prepare(sql: "pragma wal_autocheckpoint=200;").scalar()
		XCTAssertEqual(autocheckpoint, 200)
		db.removeWALCommitHook()
	}

	func testInMemoryAndTemporaryDatabases() throws {
		for db in [try Database(), try Database.temporary()] {
			try db.execute(sql: "create table t1(a);")
			try db.execute(sql: "insert into t1(a) values (1);")
			XCTAssertEqual(try db.prepare(sql: "select count(*) from t1;").scalar() as Int, 1)
			// Neither database has a file of its own
			XCTAssertThrowsError(try db.url(forSchema: "main"))
		}
	}

	func testBusyHandler() throws {
		let url = temporaryFileURL()
		let writer = try Database(url: url)
		try writer.execute(sql: "create table t1(a);")
		let other = try Database(url: url)

		var attempts = [Int]()
		try other.setBusyHandler { attempt in
			attempts.append(attempt)
			return attempt < 2 ? .retry : .fail
		}

		// Hold a write lock so the other connection is busy
		try writer.begin(type: .immediate)
		XCTAssertThrowsError(try other.execute(sql: "insert into t1(a) values (1);")) { error in
			guard case .busy = (error as? SQLiteError)?.code else {
				return XCTFail("Unexpected error \(error)")
			}
		}
		try writer.rollback()

		// The handler retried twice, then failed on its third call
		XCTAssertEqual(attempts, [0, 1, 2])

		try other.removeBusyHandler()
		try other.execute(sql: "insert into t1(a) values (1);")
	}

	func testWALCommitHookErrors() throws {
		try skipUnlessWALIsSupported()

		let url = temporaryFileURL()
		addTeardownBlock {
			try? FileManager.default.removeItem(atPath: url.path + "-wal")
			try? FileManager.default.removeItem(atPath: url.path + "-shm")
		}

		let db = try Database(url: url)
		let _: String = try db.prepare(sql: "pragma journal_mode=wal;").scalar()
		try db.execute(sql: "create table t1(a);")

		// A thrown SQLiteError's result code is reported when the statement is reset
		db.setWALCommitHook { _, _, _ in
			throw SQLiteError("Hook failed", code: SQLITE_FULL)
		}
		let statement = try db.prepare(sql: "insert into t1(a) values (1);")
		XCTAssertThrowsError(try statement.execute())
		XCTAssertThrowsError(try statement.reset()) { error in
			guard case .full = (error as? SQLiteError)?.code else {
				return XCTFail("Unexpected error \(error)")
			}
		}

		// Other errors are reported as SQLITE_ERROR
		struct HookError: Error {}
		db.setWALCommitHook { _, _, _ in
			throw HookError()
		}
		XCTAssertThrowsError(try db.execute(sql: "insert into t1(a) values (2);"))

		// An SQLiteError whose code isn't an error is reported as SQLITE_ERROR
		db.setWALCommitHook { _, _, _ in
			throw SQLiteError("Not an error", code: SQLITE_DONE)
		}
		let done = try db.prepare(sql: "insert into t1(a) values (3);")
		XCTAssertThrowsError(try done.execute())
		XCTAssertThrowsError(try done.reset()) { error in
			guard case .error = (error as? SQLiteError)?.code else {
				return XCTFail("Unexpected error \(error)")
			}
		}

		// The commits took place
		db.removeWALCommitHook()
		let count: Int = try db.prepare(sql: "select count(*) from t1;").scalar()
		XCTAssertEqual(count, 3)
		XCTAssertTrue(db.isInAutocommitMode)
	}

	func testWALCommitHookDoesNotRetainDatabase() throws {
		try skipUnlessWALIsSupported()

		let url = temporaryFileURL()
		addTeardownBlock {
			try? FileManager.default.removeItem(atPath: url.path + "-wal")
			try? FileManager.default.removeItem(atPath: url.path + "-shm")
		}

		weak var weakDatabase: Database?
		var commits = 0
		do {
			let db = try Database(url: url)
			let _: String = try db.prepare(sql: "pragma journal_mode=wal;").scalar()
			db.setWALCommitHook { db, schema, _ in
				commits += 1
				try db.walCheckpoint(schema: schema)
			}
			try db.execute(sql: "create table t1(a);")
			weakDatabase = db
		}
		XCTAssertEqual(commits, 1)
		XCTAssertNil(weakDatabase)
	}

	func testTransactionCommits() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")

		var commits = 0
		var rollbacks = 0
		db.setCommitHook { commits += 1; return true }
		db.setRollbackHook { rollbacks += 1 }

		try db.transaction { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
		}

		XCTAssertEqual(commits, 1)
		XCTAssertEqual(rollbacks, 0)
		XCTAssertTrue(db.isInAutocommitMode)

		let count: Int = try db.prepare(sql: "select count(*) from t1;").scalar()
		XCTAssertEqual(count, 1)
		XCTAssertTrue(db.isInAutocommitMode)
	}

	func testTransactionRollsBack() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")

		var commits = 0
		var rollbacks = 0
		db.setCommitHook { commits += 1; return true }
		db.setRollbackHook { rollbacks += 1 }

		try db.transaction { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
			action = .rollback
		}

		XCTAssertEqual(commits, 0)
		XCTAssertEqual(rollbacks, 1)
		XCTAssertTrue(db.isInAutocommitMode)

		let count: Int = try db.prepare(sql: "select count(*) from t1;").scalar()
		XCTAssertEqual(count, 0)
		XCTAssertTrue(db.isInAutocommitMode)
	}

	func testTransactionReturnsValue() throws {
		let db = try Database()
		let result = try db.transaction { db, action in
			try db.execute(sql: "create table t1(a);")
			try db.execute(sql: "insert into t1(a) values (1), (2), (3);")
			return db.changes
		}
		XCTAssertEqual(result, 3)
	}

	final class Item {   // deliberately not Sendable
		var value: Int
		init(value: Int) { self.value = value }
	}

	func testTransactionReturnsNonSendable() async throws {
		let db = try Database()
		let result = try db.transaction { db, action in
			let value: Int = try db.prepare(sql: "select 42;").scalar()
			action = .rollback
			return Item(value: value)
		}
		XCTAssertEqual(result.value, 42)
	}

	func testSavepointReleaseCommits() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")

		var commits = 0
		var rollbacks = 0
		db.setCommitHook { commits += 1; return true }
		db.setRollbackHook { rollbacks += 1 }

		try db.savepoint { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
		}

		XCTAssertEqual(commits, 1)
		XCTAssertEqual(rollbacks, 0)
		XCTAssertTrue(db.isInAutocommitMode)

		let count: Int = try db.prepare(sql: "select count(*) from t1;").scalar()
		XCTAssertEqual(count, 1)
		XCTAssertTrue(db.isInAutocommitMode)
	}

	func testSavepointRollsBack() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")

		var commits = 0
		var rollbacks = 0
		db.setCommitHook { commits += 1; return true }
		db.setRollbackHook { rollbacks += 1 }

		try db.savepoint { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
			action = .rollback
		}

		XCTAssertEqual(commits, 0)
		XCTAssertEqual(rollbacks, 1)
		XCTAssertTrue(db.isInAutocommitMode)

		let count: Int = try db.prepare(sql: "select count(*) from t1;").scalar()
		XCTAssertEqual(count, 0)
		XCTAssertTrue(db.isInAutocommitMode)
	}

	func testSavepointRollbackEndsTransaction() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")
		try db.savepoint { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
			action = .rollback
		}
		XCTAssertTrue(db.isInAutocommitMode)
		try db.transaction { _, _ in }
	}

	func testSavepointRollbackDoesNotInvokeCommitHook() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")
		db.setCommitHook { false }

		try db.savepoint { db, action in
			try db.execute(sql: "insert into t1(a) values (1);")
			action = .rollback
		}
		XCTAssertTrue(db.isInAutocommitMode)

		XCTAssertThrowsError(try db.savepoint { db, action in
			try db.execute(sql: "insert into t1(a) values (2);")
			action = .release
		})
		XCTAssertTrue(db.isInAutocommitMode)

		db.removeCommitHook()
		let count: Int = try db.prepare(sql: "select count(*) from t1;").scalar()
		XCTAssertEqual(count, 0)
	}

	func testIteration2() {
		let db = try! Database()

		try! db.execute(sql: "create table t1(a,b,c,d);")

		try! db.prepare(sql: "insert into t1(a,b,c,d) values (?,?,?,?);").bind(parameterValues: [1,2,3,4]).execute()
		try! db.prepare(sql: "insert into t1(a,b,c,d) values (?,?,?,?);").bind(parameterValues: ["a","b","c","d"]).execute()
		try! db.prepare(sql: "insert into t1(a,b,c,d) values (?,?,?,?);").bind(parameterValues: ["a",2,"c",4]).execute()

		do {
			let s = try! db.prepare(sql: "select * from t1 limit 1 offset 0;")
			let r = try! s.firstRow()!
			let v = [DatabaseValue](r)

			XCTAssertEqual(v, [DatabaseValue(1),DatabaseValue(2),DatabaseValue(3),DatabaseValue(4)])
		}

		do {
			let s = try! db.prepare(sql: "select * from t1 limit 1 offset 1;")
			let r = try! s.firstRow()!
			let v = [DatabaseValue](r)

			XCTAssertEqual(v, [DatabaseValue("a"),DatabaseValue("b"),DatabaseValue("c"),DatabaseValue("d")])
		}
	}

	func testEncodable() {
		let db = try! Database()

		struct TestStruct: ColumnConvertible, ParameterBindable, Codable {
			let a: Int
			let b: Float
			let c: Date
			let d: String
		}

		try! db.execute(sql: "create table t1(a);")

		let a = TestStruct(a: 1, b: 3.14, c: Date(), d: "Lu")

		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: [a])

		let b: TestStruct = try! db.prepare(sql: "select * from t1 limit 1;").scalar()

		XCTAssertEqual(a.a, b.a)
		XCTAssertEqual(a.c, b.c)
		XCTAssertEqual(a.d, b.d)

		// JSON is stored as text so SQLite's JSON functions can read it
		let type: String = try! db.prepare(sql: "select typeof(a) from t1;").scalar()
		XCTAssertEqual(type, "text")
		let d: String = try! db.prepare(sql: "select json_extract(a, '$.d') from t1;").scalar()
		XCTAssertEqual(d, "Lu")

		// JSON stored as a BLOB, as by earlier versions, can still be decoded
		let c: TestStruct = try! db.prepare(sql: "select cast(a as blob) from t1;").scalar()
		XCTAssertEqual(a.a, c.a)
		XCTAssertEqual(a.d, c.d)
	}

	func testCustomCollation() {
		let db = try! Database()

		try! db.addCollation("reversed", { (a, b) -> ComparisonResult in
			return b.compare(a)
		})

		try! db.execute(sql: "create table t1(a text);")

		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["a"])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["c"])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["z"])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["e"])

		var str = ""
		let s = try! db.prepare(sql: "select * from t1 order by a collate reversed;")
		try! s.results { row in
			let c: String = try row.value(at: 0)
			str.append(c)
		}

		XCTAssertEqual(str, "zeca")
	}

	func testCustomCollationWithInvalidUTF8() throws {
		let db = try Database()

		var compared = Set<String>()
		try db.addCollation("recording", { (a, b) -> ComparisonResult in
			compared.insert(a)
			compared.insert(b)
			return a.compare(b)
		})

		try db.execute(sql: "create table t1(a text);")
		try db.execute(sql: "insert into t1(a) values (cast(x'ff' as text)), (''), ('a');")

		let values: [String] = try db.prepare(sql: "select a from t1 order by a collate recording;").column(0)
		XCTAssertEqual(values.count, 3)
		XCTAssertTrue(compared.contains("\u{FFFD}"))
		XCTAssertTrue(compared.contains(""))
	}

	func testCustomFunction() {
		let db = try! Database()

		let rot13key: [Character: Character] = [
			"A": "N", "B": "O", "C": "P", "D": "Q", "E": "R", "F": "S", "G": "T", "H": "U", "I": "V", "J": "W", "K": "X", "L": "Y", "M": "Z",
			"N": "A", "O": "B", "P": "C", "Q": "D", "R": "E", "S": "F", "T": "G", "U": "H", "V": "I", "W": "J", "X": "K", "Y": "L", "Z": "M",
			"a": "n", "b": "o", "c": "p", "d": "q", "e": "r", "f": "s", "g": "t", "h": "u", "i": "v", "j": "w", "k": "x", "l": "y", "m": "z",
			"n": "a", "o": "b", "p": "c", "q": "d", "r": "e", "s": "f", "t": "g", "u": "h", "v": "i", "w": "j", "x": "k", "y": "l", "z": "m"]

		func rot13(_ s: String) -> String {
			return String(s.map { rot13key[$0] ?? $0 })
		}

		try! db.addFunction("rot13", arity: 1) { values in
			let value = values.first.unsafelyUnwrapped
			switch value {
			case .text(let s):
				return .text(rot13(s))
			default:
				return value
			}
		}

		try! db.execute(sql: "create table t1(a);")

		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["this"])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["is"])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["only"])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["a"])
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["test"])

		let s = try! db.prepare(sql: "select rot13(a) from t1;")
		let results = s.map { try! $0.value(at: 0) as String }

		XCTAssertEqual(results, ["guvf", "vf", "bayl", "n", "grfg"])

		try! db.removeFunction("rot13", arity: 1)
		XCTAssertThrowsError(try db.prepare(sql: "select rot13(a) from t1;"))
	}

	func testCustomAggregateFunction() throws {
		let db = try Database()

		struct IntegerSum: SQLAggregateFunction {
			var sum: Int64 = 0

			mutating func step(_ values: [DatabaseValue]) throws {
				guard case .integer(let i) = values.first.unsafelyUnwrapped else {
					throw DatabaseError("Only integer values supported")
				}
				sum += i
			}

			func final() throws -> DatabaseValue {
				.integer(sum)
			}
		}

		try db.addAggregateFunction("integer_sum", arity: 1, type: IntegerSum.self)

		try db.execute(sql: "create table t1(a, b, g);")

		// No rows
		let empty: Int64 = try db.prepare(sql: "select integer_sum(a) from t1;").scalar()
		XCTAssertEqual(empty, 0)

		for i in 0..<10 {
			try db.execute(sql: "insert into t1(a, b, g) values (?, ?, ?);", parameterValues: [i, i * 10, i % 2])
		}

		let s: Int64 = try db.prepare(sql: "select integer_sum(a) from t1;").scalar()
		XCTAssertEqual(s, 45)

		// Each aggregate is computed separately
		do {
			// The row keeps its statement active, which prevents removing the function, so release it here
			let row = try XCTUnwrap(db.prepare(sql: "select integer_sum(a), integer_sum(b) from t1;").firstRow())
			XCTAssertEqual(try row.value(at: 0) as Int64, 45)
			XCTAssertEqual(try row.value(at: 1) as Int64, 450)
		}

		let groups: [Int64] = try db.prepare(sql: "select integer_sum(a) from t1 group by g order by g;").column(0)
		XCTAssertEqual(groups, [20, 25])

		// A nested aggregate evaluated for each row while the outer aggregate is in progress
		let nested: Int64 = try db.prepare(sql: "select integer_sum(a + (select integer_sum(b) from t1 as u where u.a = t1.a)) from t1;").scalar()
		XCTAssertEqual(nested, 495)

		// An error is reported and does not affect later use
		try db.execute(sql: "insert into t1(a, b, g) values ('x', 0, 2);")
		XCTAssertThrowsError(try db.prepare(sql: "select integer_sum(a) from t1;").scalar() as Int64)
		let filtered: Int64 = try db.prepare(sql: "select integer_sum(a) from t1 where g < 2;").scalar()
		XCTAssertEqual(filtered, 45)

		try db.removeFunction("integer_sum", arity: 1)
		XCTAssertThrowsError(try db.prepare(sql: "select integer_sum(a) from t1;"))
	}

	func testCustomAggregateWindowFunction() throws {
		let db = try Database()

		struct IntegerSum: SQLAggregateWindowFunction {
			var sum: Int64 = 0

			mutating func step(_ values: [DatabaseValue]) throws {
				guard case .integer(let i) = values.first.unsafelyUnwrapped else {
					throw DatabaseError("Only integer values supported")
				}
				sum += i
			}

			mutating func inverse(_ values: [DatabaseValue]) throws {
				guard case .integer(let i) = values.first.unsafelyUnwrapped else {
					throw DatabaseError("Only integer values supported")
				}
				sum -= i
			}

			func value() throws -> DatabaseValue {
				.integer(sum)
			}

			func final() throws -> DatabaseValue {
				.integer(sum)
			}
		}

		try db.addAggregateWindowFunction("integer_sum", arity: 1, type: IntegerSum.self)

		try db.execute(sql: "create table t1(a);")

		for i in 0..<10 {
			try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [i])
		}

		let s = try db.prepare(sql: "select integer_sum(a) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) from t1;")
		let results = try s.map { try $0.value(at: 0) as Int64 }
		XCTAssertEqual(results, [1, 3, 6, 9, 12, 15, 18, 21, 24, 17])

		// Two windows in the same query are computed separately
		let statement = try db.prepare(sql: "select integer_sum(a) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), integer_sum(a) OVER (ORDER BY a ROWS BETWEEN CURRENT ROW AND CURRENT ROW) from t1;")
		var pairs = [[Int64]]()
		try statement.results { row in
			pairs.append([try row.value(at: 0), try row.value(at: 1)])
		}
		XCTAssertEqual(pairs.map { $0[0] }, [1, 3, 6, 9, 12, 15, 18, 21, 24, 17])
		XCTAssertEqual(pairs.map { $0[1] }, Array<Int64>(0..<10))

		try db.removeFunction("integer_sum", arity: 1)
		XCTAssertThrowsError(try db.prepare(sql: "select integer_sum(a) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) from t1;"))
	}

	func testAggregateWindowFunctionEmptyFrame() throws {
		let db = try Database()
		try db.addAggregateWindowFunction("counted_sum", arity: 1, type: CountedWindowSum.self)

		try db.execute(sql: "create table t1(a);")
		for i in 0..<10 {
			try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [i])
		}

		CountedWindowSum.created = 0
		CountedWindowSum.finalized = 0

		// The frame for the first row is empty, so value() is called before any step(_:)
		let values: [Int64] = try db.prepare(sql: "select counted_sum(a) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) from t1;").column(0)
		XCTAssertEqual(values, [0, 0, 1, 2, 3, 4, 5, 6, 7, 8])

		// Every instance created receives final()
		XCTAssertEqual(CountedWindowSum.created, 1)
		XCTAssertEqual(CountedWindowSum.finalized, CountedWindowSum.created)
	}

	func testFTS5() {
		let db = try! Database()
		try! db.execute(sql: "CREATE VIRTUAL TABLE email USING fts5(sender, title, body);")
		try! db.execute(sql: "SELECT * FROM email WHERE email MATCH 'fts5';")
	}

	func testCustomTokenizer() {
		let db = try! Database()

		try! db.addTokenizer("word", type: WordTokenizer.self)

		try! db.execute(sql: "create virtual table t1 USING fts5(a, tokenize = 'word');")

		try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: ["quick brown"]).execute()
		try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: ["fox"]).execute()
		try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: ["jumps over"]).execute()
		try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: ["the lazy dog"]).execute()
		try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: ["🦊🐶"]).execute()
		try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: [""]).execute()
		try! db.prepare(sql: "insert into t1(a) values (NULL);").execute()
		try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: ["quick"]).execute()
		try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: ["brown fox"]).execute()
		try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: ["jumps over the"]).execute()
		try! db.prepare(sql: "insert into t1(a) values (?);").bind(parameterValues: ["lazy dog"]).execute()

		let s = try! db.prepare(sql: "select count(*) from t1 where t1 match 'o*';")
		let count: Int = try! s.scalar()
		XCTAssertEqual(count, 2)

		let statement = try! db.prepare(sql: "select * from t1 where t1 match 'o*';")
		try! statement.results { row in
			let s: String = try row.value(at: 0)
			XCTAssert(s.starts(with: "jumps over"))
		}
	}

	func testCustomTokenizerOffsets() throws {
		let db = try Database()
		try db.addTokenizer("word", type: WordTokenizer.self)
		try db.execute(sql: "create virtual table t1 USING fts5(a, tokenize = 'word');")
		try db.execute(sql: "insert into t1(a) values ('Hello World'), ('Grüße an die Welt');")

		// highlight() uses the token offsets, so it marks the wrong text if they are incorrect
		let english: String = try db.prepare(sql: "select highlight(t1, 0, '[', ']') from t1 where t1 match 'world';").scalar()
		XCTAssertEqual(english, "Hello [World]")

		// Offsets are byte offsets into UTF-8, so non-ASCII text before the token matters
		let german: String = try db.prepare(sql: "select highlight(t1, 0, '[', ']') from t1 where t1 match 'welt';").scalar()
		XCTAssertEqual(german, "Grüße an die [Welt]")
		let umlaut: String = try db.prepare(sql: "select highlight(t1, 0, '[', ']') from t1 where t1 match 'grüße';").scalar()
		XCTAssertEqual(umlaut, "[Grüße] an die Welt")
	}

	func testCustomTokenizerOffsetsWithMalformedUTF8() throws {
		let db = try Database()
		try db.addTokenizer("word", type: WordTokenizer.self)
		try db.execute(sql: "create virtual table t1 USING fts5(a, tokenize = 'word');")

		// 0xff is a malformed one-byte sequence and 0xe2 0x82 a truncated three-byte sequence.
		// Decoding replaces each with the three-byte U+FFFD, so offsets in the decoded text differ from SQLite's.
		try db.execute(sql: "insert into t1(a) values (cast(x'ff20776f726c64' as text)), (cast(x'e28220776f726c64' as text));")

		let highlighted: [String] = try db.prepare(sql: "select highlight(t1, 0, '[', ']') from t1 where t1 match 'world' order by rowid;").column(0)
		XCTAssertEqual(highlighted, ["\u{FFFD} [world]", "\u{FFFD} [world]"])

		// The opening marker follows the original bytes: 0xff 0x20, and 0xe2 0x82 0x20
		let markerPositions: [Int] = try db.prepare(sql: "select instr(cast(highlight(t1, 0, '[', ']') as blob), cast('[' as blob)) from t1 where t1 match 'world' order by rowid;").column(0)
		XCTAssertEqual(markerPositions, [3, 4])
	}

	func testCustomTokenizerLocale() throws {
		let db = try Database()
		try db.addTokenizer("recording", type: LocaleRecordingTokenizer.self)
		try db.execute(sql: "create virtual table t1 USING fts5(a, tokenize = 'recording', locale = 1);")

		// Documents
		LocaleRecordingTokenizer.requests.removeAll()
		try db.execute(sql: "insert into t1(a) values (fts5_locale('de_DE', 'Grüße'));")
		try db.execute(sql: "insert into t1(a) values ('Hello');")
		let documentLocales = LocaleRecordingTokenizer.requests.filter { $0.reason == .document }.map(\.locale)
		XCTAssertEqual(documentLocales, ["de_DE", nil])

		// Queries
		LocaleRecordingTokenizer.requests.removeAll()
		let _: Int = try db.prepare(sql: "select count(*) from t1(fts5_locale('en_US', 'hello'));").scalar()
		let queryLocales = LocaleRecordingTokenizer.requests.filter { $0.reason == .query }.map(\.locale)
		XCTAssertEqual(queryLocales, ["en_US"])
	}

	func testCustomTokenizerColocatedTokens() throws {
		let db = try Database()
		try db.addTokenizer("synonym", type: SynonymTokenizer.self)
		try db.execute(sql: "create virtual table t1 USING fts5(a, tokenize = 'synonym');")
		try db.execute(sql: "insert into t1(a) values ('Favorite color');")

		let highlighted: String = try db.prepare(sql: "select highlight(t1, 0, '[', ']') from t1 where t1 match 'colour';").scalar()
		XCTAssertEqual(highlighted, "Favorite [color]")
	}

	func testCustomTokenizerError() throws {
		let db = try Database()
		try db.addTokenizer("failing", type: FailingTokenizer.self)
		try db.execute(sql: "create virtual table t1 USING fts5(a, tokenize = 'failing');")
		XCTAssertThrowsError(try db.execute(sql: "insert into t1(a) values ('text');"))
	}

	func testCustomTokenizerWithInvalidUTF8() throws {
		let db = try Database()
		try db.addTokenizer("recording", type: RecordingTokenizer.self)
		try db.execute(sql: "create virtual table t1 USING fts5(a, tokenize = 'recording');")

		RecordingTokenizer.texts.removeAll()
		try db.execute(sql: "insert into t1(a) values (cast(x'ff' as text));")
		XCTAssertTrue(RecordingTokenizer.texts.contains("\u{FFFD}"))
	}

	func testDatabaseBindings() {
		let db = try! Database()

		try! db.execute(sql: "create table t1(a, b);")

		for i in 0..<10 {
			try! db.prepare(sql: "insert into t1(a, b) values (?, ?);").bind(parameterValues: [i, nil]).execute()
		}

		let statement = try! db.prepare(sql: "select * from t1 where a = ?")
		try! statement.bind(value: 5, toParameter: 1)

		try! statement.results { row in
			let x: Int = try row.value(at: 0)
			let y: Int? = try row.value(named: "b")

			XCTAssertEqual(x, 5)
			XCTAssertEqual(y, nil)
		}
	}

	func testDatabaseNamedBindings() {
		let db = try! Database()

		try! db.execute(sql: "create table t1(a, b);")

		for i in 0..<10 {
			try! db.execute(sql: "insert into t1(a, b) values (:b, :a);", parameters: [":a": nil, ":b": i])
		}

		let statement = try! db.prepare(sql: "select * from t1 where a = :a")
		try! statement.bind(value: 5, toParameter: ":a")

		try! statement.results { row in
			let x: Int = try row.value(at: 0)
			let y: Int? = try row.value(at: 1)

			XCTAssertEqual(x, 5)
			XCTAssertEqual(y, nil)
		}
	}

	func testEmptyBLOBBindingRoundTrip() throws {
		let db = try Database()
		try db.execute(sql: "create table t1(a);")

		// Both binding paths must store an empty BLOB, not NULL
		try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [DatabaseValue.blob(Data())])
		try db.execute(sql: "insert into t1(a) values (?);", parameterValues: [Data()])

		let types: [String] = try db.prepare(sql: "select typeof(a) from t1;").column(0)
		XCTAssertEqual(types, ["blob", "blob"])

		// Both column-reading paths must return an empty value without crashing
		try db.prepare(sql: "select a from t1;").results { row in
			let value: DatabaseValue = try row.value(at: 0)
			XCTAssertEqual(value, .blob(Data()))
			let data: Data = try row.value(at: 0)
			XCTAssertEqual(data, Data())
		}
	}

	func testEmptyBLOBInSQLFunctions() throws {
		let db = try Database()

		// Result path: an empty .blob result must be a BLOB, not NULL
		try db.addFunction("empty_blob", arity: 0) { _ in .blob(Data()) }
		let type: String = try db.prepare(sql: "select typeof(empty_blob());").scalar()
		XCTAssertEqual(type, "blob")

		// Argument path (sqlite3_value_blob) plus result path
		try db.addFunction("echo", arity: 1) { $0[0] }
		let value: DatabaseValue = try db.prepare(sql: "select echo(x'');").scalar()
		XCTAssertEqual(value, .blob(Data()))
	}

	func testEmptyBLOBDecodableThrows() throws {
		let db = try Database()
		XCTAssertThrowsError(try db.prepare(sql: "select x'';").scalar() as DecodablePayload)
	}

	func testStatementColumns() {
		let db = try! Database()

		try! db.execute(sql: "create table t1(a, b, c);")

		for i in 0..<3 {
			try! db.prepare(sql: "insert into t1(a, b, c) values (?,?,?);").bind(parameterValues: [i, i * 3, i * 5]).execute()
		}

		let statement = try! db.prepare(sql: "select * from t1")
		let cols: [[Int]] = try! statement.columns([0,2])
		XCTAssertEqual(cols[0], [0,1,2])
		XCTAssertEqual(cols[1], [0,5,10])
	}

	func testUUIDExtension() throws {
		try SQLite.registerExtensions(.uuid)
		let db = try Database()
		let statement = try db.prepare(sql: "select uuid();")
		let s: String = try statement.scalar()
		let u = UUID(uuidString: s)
		XCTAssertEqual(u?.uuidString.lowercased(), s.lowercased())
	}

	func testAddExtensions() throws {
		// Ensure no extensions are registered for all connections
		try SQLite.unregisterExtensions(.all)

		let db = try Database()
		XCTAssertThrowsError(try db.prepare(sql: "select uuid();"))

		try db.addExtensions([.uuid, .sha3])
		let uuid: String = try db.prepare(sql: "select uuid();").scalar()
		XCTAssertNotNil(UUID(uuidString: uuid))
		let hash: Data = try db.prepare(sql: "select sha3('abc');").scalar()
		XCTAssertEqual(hash.count, 32)
		XCTAssertThrowsError(try db.prepare(sql: "select decimal_add('0.1', '0.2');"))

		// Adding an extension again is harmless
		try db.addExtensions(.all)
		let sum: String = try db.prepare(sql: "select decimal_add('0.1', '0.2');").scalar()
		XCTAssertEqual(sum, "0.3")
		let series: [Int] = try db.prepare(sql: "select value from generate_series(1, 3);").column(0)
		XCTAssertEqual(series, [1, 2, 3])

		// Extensions are added to a single connection
		let other = try Database()
		XCTAssertThrowsError(try other.prepare(sql: "select uuid();"))
	}

	func testUseAfterShutdown() throws {
		// SQLite must not be used without initialization, which is required after shutdown.
		// Shutting down requires that no database connections are open.
		try SQLite.shutdown()
		XCTAssertNoThrow(try SQLite.unregisterExtensions(.all))

		try SQLite.shutdown()
		XCTAssertEqual(try SQLite.randomBytes(count: 8).count, 8)

		try SQLite.shutdown()
		XCTAssertNoThrow(try SQLite.registerExtensions(.uuid))
		try SQLite.unregisterExtensions(.uuid)

		// Shutting down unregisters extensions, and opening a database initializes SQLite
		try SQLite.registerExtensions(.uuid)
		try SQLite.shutdown()
		let db = try Database()
		XCTAssertThrowsError(try db.prepare(sql: "select uuid();"))
	}

	func testRegisterExtensions() throws {
		// Registration is process-wide, so restore the default afterwards
		try SQLite.unregisterExtensions(.all)
		addTeardownBlock {
			try? SQLite.unregisterExtensions(.all)
		}

		let before = try Database()
		XCTAssertThrowsError(try before.prepare(sql: "select sha3('abc');"))

		// Registration applies to connections opened afterwards
		try SQLite.registerExtensions([.sha3, .decimal])
		try SQLite.registerExtensions(.sha3)
		let after = try Database()
		let hash: Data = try after.prepare(sql: "select sha3('abc');").scalar()
		XCTAssertEqual(hash.count, 32)
		let sum: String = try after.prepare(sql: "select decimal_add('0.1', '0.2');").scalar()
		XCTAssertEqual(sum, "0.3")
		XCTAssertThrowsError(try after.prepare(sql: "select uuid();"))
		XCTAssertThrowsError(try before.prepare(sql: "select sha3('abc');"))

		// Unregistering doesn't affect open connections
		try SQLite.unregisterExtensions(.sha3)
		XCTAssertNoThrow(try after.prepare(sql: "select sha3('abc');"))
		let unregistered = try Database()
		XCTAssertThrowsError(try unregistered.prepare(sql: "select sha3('abc');"))
		XCTAssertNoThrow(try unregistered.prepare(sql: "select decimal_add('0.1', '0.2');"))
	}

	func testCarrayExtension() {
		let db = try! Database()

		try! db.execute(sql: "create table animals(kind);")

		try! db.prepare(sql: "insert into animals(kind) values ('dog');").execute()
		try! db.prepare(sql: "insert into animals(kind) values ('cat');").execute()
		try! db.prepare(sql: "insert into animals(kind) values ('bird');").execute()
		try! db.prepare(sql: "insert into animals(kind) values ('hedgehog');").execute()

		let pets = [ "dog", "dragon", "hedgehog" ]
		let statement = try! db.prepare(sql: "SELECT * FROM animals WHERE kind IN carray(?1);")
		try! statement.bind(array: pets, toParameter: 1)

		let results: [String] = statement.map({try! $0.value(at: 0)})

		XCTAssertEqual([ "dog", "hedgehog" ], results)
	}

	func testVirtualTable() {
		final class NaturalNumbersModule: EponymousVirtualTableModule {
			final class Cursor: VirtualTableCursor {
				var _rowid: Int64 = 0

				func column(_ index: Int32) -> DatabaseValue {
					.integer(_rowid)
				}

				func next() {
					_rowid += 1
				}

				func rowid() -> Int64 {
					_rowid
				}

				func filter(_ arguments: [DatabaseValue], indexNumber: Int32, indexName: String?) {
					_rowid = 1
				}

				var eof: Bool {
					_rowid > 2147483647
				}
			}

			required init(database: Database, arguments: [String]) {
			}

			var declaration: String {
				"CREATE TABLE x(value)"
			}

			var options: VirtualTableModuleOptions {
				[.innocuous]
			}

			func bestIndex(_ indexInfo: inout sqlite3_index_info) -> VirtualTableModuleBestIndexResult {
				.ok
			}

			func openCursor() -> VirtualTableCursor {
				Cursor()
			}
		}

		let db = try! Database()

		try! db.addModule("natural_numbers", type: NaturalNumbersModule.self)
		let statement = try! db.prepare(sql: "SELECT value FROM natural_numbers LIMIT 5;")

		let results: [Int] = try! statement.column(0)
		XCTAssertEqual(results, [1,2,3,4,5])
	}

	func testVirtualTableErrorsReachCaller() throws {
		struct SensorError: CustomNSError {
			var errorUserInfo: [String: Any] {
				[NSLocalizedDescriptionKey: "Sensor offline"]
			}
		}

		final class FailingModule: EponymousVirtualTableModule {
			final class Cursor: VirtualTableCursor {
				func column(_ index: Int32) -> DatabaseValue { .null }
				func next() {}
				func rowid() -> Int64 { 0 }
				func filter(_ arguments: [DatabaseValue], indexNumber: Int32, indexName: String?) throws {
					throw SensorError()
				}
				var eof: Bool { true }
			}

			required init(database: Database, arguments: [String]) {}
			var declaration: String { "CREATE TABLE x(value)" }
			func bestIndex(_ indexInfo: inout sqlite3_index_info) -> VirtualTableModuleBestIndexResult { .ok }
			func openCursor() -> VirtualTableCursor { Cursor() }
		}

		final class UnavailableModule: EponymousVirtualTableModule {
			required init(database: Database, arguments: [String]) throws {
				throw DatabaseError("Module unavailable")
			}
			var declaration: String { "CREATE TABLE x(value)" }
			func bestIndex(_ indexInfo: inout sqlite3_index_info) -> VirtualTableModuleBestIndexResult { .ok }
			func openCursor() -> VirtualTableCursor { fatalError() }
		}

		let db = try Database()

		// A `CustomNSError` from a cursor method is reported through zErrMsg using its user info
		try db.addModule("failing", type: FailingModule.self)
		let statement = try db.prepare(sql: "SELECT value FROM failing;")
		XCTAssertThrowsError(try statement.column(0) as [Int]) { error in
			XCTAssertTrue(String(describing: error).contains("Sensor offline"), String(describing: error))
		}

		// A `DatabaseError` from the module initializer is reported through pzErr
		try db.addModule("unavailable", type: UnavailableModule.self)
		XCTAssertThrowsError(try db.prepare(sql: "SELECT value FROM unavailable;")) { error in
			XCTAssertTrue(String(describing: error).contains("Module unavailable"), String(describing: error))
		}
	}

	func testVirtualTableStructModule() throws {
		struct PrimesModule: EponymousVirtualTableModule {
			final class Cursor: VirtualTableCursor {
				let values: [Int64]
				var position = 0

				init(_ values: [Int64]) {
					self.values = values
				}

				func column(_ index: Int32) -> DatabaseValue {
					.integer(values[position])
				}

				func next() {
					position += 1
				}

				func rowid() -> Int64 {
					Int64(position)
				}

				func filter(_ arguments: [DatabaseValue], indexNumber: Int32, indexName: String?) {
					position = 0
				}

				var eof: Bool {
					position >= values.count
				}
			}

			let values: [Int64] = [2, 3, 5, 7]

			init(database: Database, arguments: [String]) {
			}

			var declaration: String {
				"CREATE TABLE x(value)"
			}

			func bestIndex(_ indexInfo: inout sqlite3_index_info) -> VirtualTableModuleBestIndexResult {
				.ok
			}

			func openCursor() -> VirtualTableCursor {
				Cursor(values)
			}
		}

		let db = try Database()
		try db.addModule("primes", type: PrimesModule.self)
		let primes: [Int] = try db.prepare(sql: "SELECT value FROM primes;").column(0)
		XCTAssertEqual(primes, [2, 3, 5, 7])
	}

	func testVirtualTable2() {
		/// A port of the `generate_series` sqlite3 module
		/// - seealso: https://www.sqlite.org/src/file/ext/misc/series.c
		final class SeriesModule: EponymousVirtualTableModule {
			static let valueColumn: Int32 = 0
			static let startColumn: Int32 = 1
			static let stopColumn: Int32 = 2
			static let stepColumn: Int32 = 3

			struct QueryPlan: OptionSet {
				let rawValue: Int32
				static let start = QueryPlan(rawValue: 1 << 0)
				static let stop = QueryPlan(rawValue: 1 << 1)
				static let step = QueryPlan(rawValue: 1 << 2)
				static let isDescending = QueryPlan(rawValue: 1 << 3)
			}

			final class Cursor: VirtualTableCursor {
				let module: SeriesModule
				var _rowid: Int64 = 0
				var _value: Int64 = 0
				var _min: Int64 = 0
				var _max: Int64 = 0
				var _step: Int64 = 0
				var _isDescending = false

				init(_ module: SeriesModule) {
					self.module = module
				}

				func column(_ index: Int32) -> DatabaseValue {
					switch index {
					case SeriesModule.valueColumn:		return .integer(_value)
					case SeriesModule.startColumn:		return .integer(_min)
					case SeriesModule.stopColumn:		return .integer(_max)
					case SeriesModule.stepColumn:		return .integer(_step)
					default:							return nil
					}
				}

				func next() {
					if _isDescending {
						_value -= _step
					} else {
						_value += _step
					}
					_rowid += 1
				}

				func rowid() -> Int64 {
					return _rowid
				}

				func filter(_ arguments: [DatabaseValue], indexNumber: Int32, indexName: String?) {
					_rowid = 1
					_min = 0
					_max = 0xffffffff
					_step = 1

					let queryPlan = QueryPlan(rawValue: indexNumber)
					var argumentNumber = 0
					if queryPlan.contains(.start) {
						if case let .integer(i) = arguments[argumentNumber] {
							_min = i
						}
						argumentNumber += 1
					}

					if queryPlan.contains(.stop) {
						if case let .integer(i) = arguments[argumentNumber] {
							_max = i
						}
						argumentNumber += 1
					}

					if queryPlan.contains(.step) {
						if case let .integer(i) = arguments[argumentNumber] {
							_step = max(i, 1)
						}
						argumentNumber += 1
					}

					if arguments.contains(.null) {
						_min = 1
						_max = 0
					}

					_isDescending = queryPlan.contains(.isDescending)
					_value = _isDescending ? _max : _min
					if _isDescending && _step > 0 {
						_value -= (_max - _min) % _step
					}
				}

				var eof: Bool {
					if _isDescending {
						return _value < _min
					} else {
						return _value > _max
					}
				}
			}

			required init(database: Database, arguments: [String]) {
			}

			var declaration: String {
				"CREATE TABLE x(value,start hidden,stop hidden,step hidden)"
			}

			var options: VirtualTableModuleOptions {
				return [.innocuous]
			}

			func bestIndex(_ indexInfo: inout sqlite3_index_info) -> VirtualTableModuleBestIndexResult {
				// Inputs
				let constraintCount = Int(indexInfo.nConstraint)
				let constraints = UnsafeBufferPointer<sqlite3_index_constraint>(start: indexInfo.aConstraint, count: constraintCount)

				let orderByCount = Int(indexInfo.nOrderBy)
				let orderBy = UnsafeBufferPointer<sqlite3_index_orderby>(start: indexInfo.aOrderBy, count: orderByCount)

				// Outputs
				let constraintUsage = UnsafeMutableBufferPointer<sqlite3_index_constraint_usage>(start: indexInfo.aConstraintUsage, count: constraintCount)

				var queryPlan: QueryPlan = []

				var filterArgumentCount: Int32 = 1
				for i in 0 ..< constraintCount {
					let constraint = constraints[i]

					switch constraint.iColumn {
					case SeriesModule.startColumn:
						guard constraint.usable != 0 else {
							break
						}
						guard constraint.op == SQLITE_INDEX_CONSTRAINT_EQ else {
							return .constraint
						}
						queryPlan.insert(.start)
						constraintUsage[i].argvIndex = filterArgumentCount
						filterArgumentCount += 1

					case SeriesModule.stopColumn:
						guard constraint.usable != 0 else {
							break
						}
						guard constraint.op == SQLITE_INDEX_CONSTRAINT_EQ else {
							return .constraint
						}
						queryPlan.insert(.stop)
						constraintUsage[i].argvIndex = filterArgumentCount
						filterArgumentCount += 1

					case SeriesModule.stepColumn:
						guard constraint.usable != 0 else {
							break
						}
						guard constraint.op == SQLITE_INDEX_CONSTRAINT_EQ else {
							return .constraint
						}
						queryPlan.insert(.step)
						constraintUsage[i].argvIndex = filterArgumentCount
						filterArgumentCount += 1

					default:
						break
					}
				}

				if queryPlan.contains(.start) && queryPlan.contains(.stop) {
					indexInfo.estimatedCost = 2 - (queryPlan.contains(.step) ? 1 : 0)
					indexInfo.estimatedRows = 1000
					if orderByCount == 1 {
						if orderBy[0].desc == 1 {
							queryPlan.insert(.isDescending)
						}
						indexInfo.orderByConsumed = 1
					}
				} else {
					indexInfo.estimatedRows = 2147483647
				}

				indexInfo.idxNum = queryPlan.rawValue

				return .ok
			}

			func openCursor() -> VirtualTableCursor {
				return Cursor(self)
			}
		}

		let db = try! Database()

		try! db.addModule("generate_series", type: SeriesModule.self)

		// Eponymous tables should not be available via `CREATE VIRTUAL TABLE`
		XCTAssertThrowsError(try db.execute(sql: "CREATE VIRTUAL TABLE series USING generate_series;"))

		var statement = try! db.prepare(sql: "SELECT value FROM generate_series LIMIT 5;")
		var results: [Int] = try! statement.column(0)
		XCTAssertEqual(results, [0,1,2,3,4])

		statement = try! db.prepare(sql: "SELECT value FROM generate_series(10) LIMIT 5;")
		results = try! statement.column(0)
		XCTAssertEqual(results, [10,11,12,13,14])

		statement = try! db.prepare(sql: "SELECT value FROM generate_series(10,20,1) ORDER BY value DESC LIMIT 5;")
		results = try! statement.column(0)
		XCTAssertEqual(results, [20,19,18,17,16])

		statement = try! db.prepare(sql: "SELECT value FROM generate_series(11,22,2) LIMIT 5;")
		results = try! statement.column(0)
		XCTAssertEqual(results, [11,13,15,17,19])

		// A NULL constraint produces no rows, as in SQLite's series.c
		statement = try! db.prepare(sql: "SELECT value FROM generate_series(1,NULL);")
		results = try! statement.column(0)
		XCTAssertEqual(results, [])
	}

	func testVirtualTable3() {
		let db = try! Database()

		try! db.addModule("shuffled_sequence", type: ShuffledSequenceModule.self)

		// Non-eponymous tables should not be available without `CREATE VIRTUAL TABLE`
		XCTAssertThrowsError(try db.execute(sql: "SELECT value FROM shuffled_sequence LIMIT 5;"))

		try! db.execute(sql: "CREATE VIRTUAL TABLE temp.shuffled USING shuffled_sequence(count=5);")
		var statement = try! db.prepare(sql: "SELECT value FROM shuffled;")

		var results: [Int] = statement.map({try! $0.value(at: 0)})
		// Probability of the shuffled sequence being the same as the original is 1/5! = 1/120 = 8% (?) so this isn't a good check
//		XCTAssertNotEqual(results, [1,2,3,4,5])
		XCTAssertEqual(results.sorted(), [1,2,3,4,5])

		try! db.execute(sql: "CREATE VIRTUAL TABLE temp.shuffled2 USING shuffled_sequence(start=10,count=5);")
		statement = try! db.prepare(sql: "SELECT value FROM shuffled2;")

		results = statement.map({try! $0.value(at: 0)})
//		XCTAssertNotEqual(results, [10,11,12,13,14])
		XCTAssertEqual(results.sorted(), [10,11,12,13,14])
	}

	func testVirtualTable4() {
		let tempURL = temporaryFileURL()
		let db1 = try! Database(url: tempURL)

		try! db1.addModule("shuffled_sequence", type: ShuffledSequenceModule.self)

		try! db1.execute(sql: "CREATE VIRTUAL TABLE shuffled USING shuffled_sequence(count=5);")
		var statement = try! db1.prepare(sql: "SELECT value FROM shuffled;")

		var results: [Int] = statement.map({try! $0.value(at: 0)})
		XCTAssertEqual(results.sorted(), [1,2,3,4,5])

		let db2 = try! Database(url: tempURL)

		try! db2.addModule("shuffled_sequence", type: ShuffledSequenceModule.self)

		statement = try! db2.prepare(sql: "SELECT value FROM shuffled;")

		results = statement.map({try! $0.value(at: 0)})
		XCTAssertEqual(results.sorted(), [1,2,3,4,5])
	}

#if ENABLE_PREUPDATE_HOOK
	func testPreUpdateHook() {
		let db = try! Database()

		try! db.execute(sql: "create table t1(a,b);")

		try! db.execute(sql: "insert into t1(a,b) values (?,?);", parameterValues: ["alpha","start"])
		try! db.execute(sql: "insert into t1(a,b) values (?,?);", parameterValues: ["beta",123])
		try! db.execute(sql: "insert into t1(a,b) values (?,?);", parameterValues: ["gamma","gamma value"])
		try! db.execute(sql: "insert into t1(a,b) values (?,?);", parameterValues: ["epsilon","epsilon value"])
		try! db.execute(sql: "insert into t1(a,b) values (?,?);", parameterValues: ["phi",123.456])

		db.setPreUpdateHook { change in
			guard case .insert(_) = change.changeType else {
				XCTFail("pre-update hook incorrect changeType")
				return
			}

			XCTAssertEqual(change.columnCount, 2)

			let value = try! change.newValue(at: 0)
			guard case .text(let s) = value, s == "skeleton" else {
				XCTFail("pre-update hook insert fail")
				return
			}

			// Work around a compiler warning
//			XCTAssertThrowsError(try change.oldValue(at: 0))
			XCTAssertNil(try? change.oldValue(at: 0))
		}
		try! db.execute(sql: "insert into t1(a) values (?);", parameterValues: ["skeleton"])

		db.setPreUpdateHook { change in
			guard case .update(_, _) = change.changeType else {
				XCTFail("pre-update hook incorrect changeType")
				return
			}

			var value = try! change.newValue(at: 1)
			guard case .integer(let i) = value, i == 999 else {
				XCTFail("pre-update hook update fail")
				return
			}

			value = try! change.oldValue(at: 1)
			guard case .integer(let i2) = value, i2 == 123 else {
				XCTFail("pre-update hook update fail")
				return
			}
		}
		try! db.execute(sql: "update t1 set b=999 where a='beta';")

		db.setPreUpdateHook { change in
			guard case .delete(_) = change.changeType else {
				XCTFail("pre-update hook incorrect changeType")
				return
			}

			let value = try! change.oldValue(at: 1)
			guard case .integer(let i) = value, i == 999 else {
				XCTFail("pre-update hook update fail")
				return
			}

			// Work around a compiler warning
//			XCTAssertThrowsError(try change.newValue(at: 0))
			XCTAssertNil(try? change.newValue(at: 0))
		}
		try! db.execute(sql: "delete from t1 where a='beta';")


	}
#endif

#if ENABLE_SESSION
	func testSession() {
		let db1 = try! Database()
		let db2 = try! Database()

		let sql = "CREATE TABLE birds(id integer primary key, kind);"

		try! db1.execute(sql: sql)
		try! db2.execute(sql: sql)

		let session = try! Session(database: db1, schema: "main")
		try! session.attach("birds")

		try! db1.prepare(sql: "insert into birds(kind) values ('robin');").execute()
		try! db1.prepare(sql: "insert into birds(kind) values ('cardinal');").execute()
		try! db1.prepare(sql: "insert into birds(kind) values ('finch');").execute()
		try! db1.prepare(sql: "insert into birds(kind) values ('sparrow');").execute()
		try! db1.prepare(sql: "insert into birds(kind) values ('utahraptor');").execute()

		XCTAssertFalse(session.isEmpty)

		let changes = try! session.changeset()

		try! db2.apply(changes) { conflict in
			.abort
		}

		let birds: [String] = try! db2.prepare(sql: "select kind from birds;").column(0)
		XCTAssert(birds == ["robin","cardinal","finch","sparrow","utahraptor"])

		let inverse = try! changes.inverted()

		try! db2.apply(inverse) { conflict in
			.abort
		}

		let count: Int = try! db2.prepare(sql: "select count(*) from birds;").scalar()
		XCTAssert(count == 0)
	}

	func testChangegroupAndSavedChangeset() throws {
		let db1 = try Database()
		let db2 = try Database()

		let sql = "CREATE TABLE birds(id integer primary key, kind);"
		try db1.execute(sql: sql)
		try db2.execute(sql: sql)

		let first = try Session(database: db1)
		XCTAssertTrue(first.isEmpty)
		try first.attachAll()
		try db1.execute(sql: "insert into birds(kind) values ('robin');")
		let firstChangeset = try first.changeset()

		let second = try Session(database: db1, schema: "main")
		try second.attach("birds")
		try db1.execute(sql: "insert into birds(kind) values ('finch');")
		let secondChangeset = try second.changeset()

		let group = try Changegroup()
		try group.add(firstChangeset)
		try group.add(secondChangeset)

		// A changeset can be saved and restored from its data
		let restored = Changeset(data: try group.changeset().data)

		// The iterator keeps its own copy of the changeset, so a temporary changeset may be used
		let iterator = try ChangesetIterator(Changeset(data: Data(restored.data)))
		var operationCount = 0
		while try iterator.nextOperation() != nil {
			operationCount += 1
		}
		XCTAssertEqual(operationCount, 2)

		try db2.apply(restored) { _ in
			.abort
		}

		let birds: [String] = try db2.prepare(sql: "select kind from birds order by id;").column(0)
		XCTAssertEqual(birds, ["robin", "finch"])
	}

	func testChangesetOperationsAndFilter() throws {
		let db1 = try Database()
		let db2 = try Database()

		let sql = "CREATE TABLE birds(id integer primary key, kind); CREATE TABLE fish(id integer primary key, kind);"
		try db1.batch(sql: sql)
		try db2.batch(sql: sql)

		let session = try Session(database: db1)
		try session.attachAll()
		try db1.execute(sql: "insert into birds(kind) values ('robin');")
		try db1.execute(sql: "insert into fish(kind) values ('trout');")
		let changeset = try session.changeset()

		var operations = [(table: String, changeType: Database.RowChangeType, isIndirect: Bool)]()
		try changeset.operations { operation in
			operations.append((operation.table, operation.changeType, operation.isIndirect))
			XCTAssertEqual(try operation.primaryKeyColumns(), [true, false])
		}
		XCTAssertEqual(operations.map(\.table).sorted(), ["birds", "fish"])
		XCTAssertTrue(operations.allSatisfy { $0.changeType == .insert && !$0.isIndirect })

		var inverted = [Database.RowChangeType]()
		try changeset.operations(options: .invert) { operation in
			inverted.append(operation.changeType)
		}
		XCTAssertEqual(inverted, [.delete, .delete])

		// Apply only the changes to birds
		try db2.apply(changeset, isIncluded: { $0 == "birds" }, onConflict: { _ in .abort })
		XCTAssertEqual(try db2.prepare(sql: "select count(*) from birds;").scalar() as Int, 1)
		XCTAssertEqual(try db2.prepare(sql: "select count(*) from fish;").scalar() as Int, 0)
	}
#endif

#if ENABLE_COLUMN_METADATA
	func testColumnMetadata() throws {
		let db = try Database()
		try db.execute(sql: "create table birds(id integer primary key, kind text);")

		let statement = try db.prepare(sql: "select kind as k, id + 1 from birds;")

		XCTAssertEqual(try statement.databaseName(ofColumn: 0), "main")
		XCTAssertEqual(try statement.tableName(ofColumn: 0), "birds")
		XCTAssertEqual(try statement.originName(ofColumn: 0), "kind")
		XCTAssertEqual(try statement.name(ofColumn: 0), "k")

		// An expression has no source table column
		XCTAssertThrowsError(try statement.databaseName(ofColumn: 1))
		XCTAssertThrowsError(try statement.tableName(ofColumn: 1))
		XCTAssertThrowsError(try statement.originName(ofColumn: 1))

		// Out of bounds
		XCTAssertThrowsError(try statement.originName(ofColumn: 2))
	}
#endif

	func testSQL() throws {
		let db = try Database()
		let statement = try db.prepare(sql: "select ?, :b;")
		XCTAssertEqual(statement.sql, "select ?, :b;")

		try statement.bind(value: 1, toParameter: 1)
		try statement.bind(value: "x", toParameter: ":b")
		// The original SQL text is unaffected by bound parameters
		XCTAssertEqual(statement.sql, "select ?, :b;")
		XCTAssertEqual(statement.expandedSQL, "select 1, 'x';")
	}

#if ENABLE_NORMALIZE
	func testNormalizedSQL() throws {
		let db = try Database()
		try db.execute(sql: "create table birds(id integer primary key, kind text);")

		let statement = try db.prepare(sql: "select kind from birds where id = 5 and kind = 'robin';")
		let normalized = statement.normalizedSQL

		XCTAssertFalse(normalized.isEmpty)
		// Literal values are replaced with ? in normalized SQL
		XCTAssertFalse(normalized.contains("5"))
		XCTAssertFalse(normalized.contains("robin"))
		XCTAssertTrue(normalized.contains("?"))
	}
#endif
}

// MARK: -

/// A virtual table module implementing a shuffled integer sequence
///
/// Usage:
/// ```
/// CREATE VIRTUAL TABLE temp.shuffled USING shuffled_sequence(count=10);
/// SELECT * from shuffled;
/// ```
///
/// Required parameter: count
/// Optional parameter: start
final class ShuffledSequenceModule: VirtualTableModule {
	final class Cursor: VirtualTableCursor {
		let table: ShuffledSequenceModule
		var _rowid: Int64 = 0

		init(_ table: ShuffledSequenceModule) { self.table = table }
		func column(_ index: Int32) -> DatabaseValue { .integer(Int64(table.values[Int(_rowid - 1)])) }
		func next() { _rowid += 1 }
		func rowid() -> Int64 { _rowid }
		func filter(_ arguments: [DatabaseValue], indexNumber: Int32, indexName: String?) { _rowid = 1 }

		var eof: Bool { _rowid > table.values.count }
	}

	let values: [Int]

	required init(database: Database, arguments: [String], create: Bool) throws {
		var count = 0
		var start = 1

		for argument in arguments.suffix(from: 3) {
			let parts = argument.split(separator: "=", maxSplits: 1).map { $0.trimmingCharacters(in: .whitespaces) }
			guard let key = parts.first else {
				continue
			}
			switch key {
			case "count":
				guard parts.count == 2 else {
					throw SQLiteError("Missing value for count", code: SQLITE_ERROR)
				}
				guard let value = Int(parts[1]), value > 0 else {
					throw SQLiteError("Invalid value for count", code: SQLITE_ERROR)
				}
				count = value
			case "start":
				guard parts.count == 2 else {
					throw SQLiteError("Missing value for start", code: SQLITE_ERROR)
				}
				guard let value = Int(parts[1]) else {
					throw SQLiteError("Invalid value for start", code: SQLITE_ERROR)
				}
				start = value
			default:
				continue
			}
		}

		guard count > 0 else {
			throw SQLiteError("Invalid value for count", code: SQLITE_ERROR)
		}

		values = (start ..< start + count).shuffled()
	}

	var declaration: String { "CREATE TABLE x(value)" }
	var options: VirtualTableModuleOptions { [.innocuous] }

	func bestIndex(_ indexInfo: inout sqlite3_index_info) -> VirtualTableModuleBestIndexResult { .ok }
	func openCursor() -> VirtualTableCursor { Cursor(self) }
}

private struct DecodablePayload: Codable, ColumnConvertible {
	var x: Int
}

/// An FTS5 tokenizer that records the text it is given and produces no tokens
private struct RecordingTokenizer: FTS5Tokenizer {
	nonisolated(unsafe) static var texts = [String]()

	init(arguments: [String]) {}

	func tokenize(_ text: String, reason: FTS5TokenizationReason, locale: String?, _ emit: (FTS5Token) throws -> Void) throws {
		Self.texts.append(text)
	}
}

/// An FTS5 tokenizer producing lowercase sequences of letters and digits
private struct WordTokenizer: FTS5Tokenizer {
	init(arguments: [String]) {}

	func tokenize(_ text: String, reason: FTS5TokenizationReason, locale: String?, _ emit: (FTS5Token) throws -> Void) throws {
		var index = text.startIndex
		while index < text.endIndex {
			guard text[index].isLetter || text[index].isNumber else {
				index = text.index(after: index)
				continue
			}
			let start = index
			while index < text.endIndex, text[index].isLetter || text[index].isNumber {
				index = text.index(after: index)
			}
			try emit(FTS5Token(text[start..<index].lowercased(), range: start..<index))
		}
	}
}

/// An FTS5 tokenizer that adds "colour" as a synonym for "color"
private struct SynonymTokenizer: FTS5Tokenizer {
	init(arguments: [String]) {}

	func tokenize(_ text: String, reason: FTS5TokenizationReason, locale: String?, _ emit: (FTS5Token) throws -> Void) throws {
		let words = WordTokenizer(arguments: [])
		try words.tokenize(text, reason: reason, locale: locale) { token in
			try emit(token)
			if token.text == "color" && reason == .document {
				try emit(FTS5Token("colour", range: token.range, isColocated: true))
			}
		}
	}
}

/// An FTS5 tokenizer that fails
private struct FailingTokenizer: FTS5Tokenizer {
	init(arguments: [String]) {}

	func tokenize(_ text: String, reason: FTS5TokenizationReason, locale: String?, _ emit: (FTS5Token) throws -> Void) throws {
		throw DatabaseError("Tokenizer failed")
	}
}

/// An FTS5 tokenizer that records the locale of each request and produces no tokens
private struct LocaleRecordingTokenizer: FTS5Tokenizer {
	nonisolated(unsafe) static var requests = [(reason: FTS5TokenizationReason, locale: String?)]()

	init(arguments: [String]) {}

	func tokenize(_ text: String, reason: FTS5TokenizationReason, locale: String?, _ emit: (FTS5Token) throws -> Void) throws {
		Self.requests.append((reason, locale))
	}
}

#if canImport(ObjectiveC)
/// A class serialized using the default `NSSecureCoding` keyed archive
///
/// Not `private`, so its archived class name is stable
final class SecureCodingPoint: NSObject, NSSecureCoding, DatabaseSerializable {
	static var supportsSecureCoding: Bool { true }

	let x: Int
	let y: Int

	init(x: Int, y: Int) {
		self.x = x
		self.y = y
	}

	required init?(coder: NSCoder) {
		x = coder.decodeInteger(forKey: "x")
		y = coder.decodeInteger(forKey: "y")
	}

	func encode(with coder: NSCoder) {
		coder.encode(x, forKey: "x")
		coder.encode(y, forKey: "y")
	}
}

/// A class serialized using the default `NSSecureCoding` keyed archive that contains objects of another class
///
/// Not `private`, so its archived class name is stable
final class SecureCodingSegment: NSObject, NSSecureCoding, DatabaseSerializable {
	static var supportsSecureCoding: Bool { true }

	let start: SecureCodingPoint
	let end: SecureCodingPoint

	init(start: SecureCodingPoint, end: SecureCodingPoint) {
		self.start = start
		self.end = end
	}

	required init?(coder: NSCoder) {
		guard let start = coder.decodeObject(of: SecureCodingPoint.self, forKey: "start"),
		      let end = coder.decodeObject(of: SecureCodingPoint.self, forKey: "end") else {
			return nil
		}
		self.start = start
		self.end = end
	}

	func encode(with coder: NSCoder) {
		coder.encode(start, forKey: "start")
		coder.encode(end, forKey: "end")
	}
}
#endif

/// An aggregate window function that counts the instances created and finalized.
private struct CountedWindowSum: SQLAggregateWindowFunction {
	nonisolated(unsafe) static var created = 0
	nonisolated(unsafe) static var finalized = 0

	var sum: Int64 = 0

	init() {
		Self.created += 1
	}

	mutating func step(_ values: [DatabaseValue]) throws {
		guard case .integer(let i) = values.first.unsafelyUnwrapped else {
			throw DatabaseError("Only integer values supported")
		}
		sum += i
	}

	mutating func inverse(_ values: [DatabaseValue]) throws {
		guard case .integer(let i) = values.first.unsafelyUnwrapped else {
			throw DatabaseError("Only integer values supported")
		}
		sum -= i
	}

	func value() throws -> DatabaseValue {
		.integer(sum)
	}

	func final() throws -> DatabaseValue {
		Self.finalized += 1
		return .integer(sum)
	}
}
