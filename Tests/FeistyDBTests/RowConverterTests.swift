//
// SPDX-FileCopyrightText: 2026 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import XCTest
@testable import FeistyDB

private struct Person: Equatable {
	let firstName: String
	let lastName: String?
}

extension RowConverter where T == Person {
	fileprivate static var person: RowConverter<Person> {
		RowConverter { row in
			let firstName: String = try row.value(at: 0)
			let lastName: String? = try row.value(at: 1)
			return Person(firstName: firstName, lastName: lastName)
		}
	}
}

private struct Book: RowConvertible, Equatable {
	let title: String
	let year: Int

	init(title: String, year: Int) {
		self.title = title
		self.year = year
	}

	init(row: Row) throws {
		title = try row.value(at: 0)
		year = try row.value(at: 1)
	}
}

final class RowConverterTests: XCTestCase {
	private func makeDatabase() throws -> Database {
		let db = try Database()
		try db.execute(sql: "create table person(first_name text not null, last_name text);")
		try db.execute(sql: "insert into person(first_name, last_name) values ('Ada', 'Lovelace'), ('Alan', 'Turing'), ('Grace', NULL);")
		return db
	}

	func testRowConverterIsSendable() {
		// Compile-time check: fails to build if `RowConverter` is not `Sendable`
		let _: any Sendable = RowConverter<Person>.person
	}

	func testQuery() throws {
		let db = try makeDatabase()
		let people = try db.query(.person, sql: "select first_name, last_name from person order by rowid;")
		XCTAssertEqual(people, [
			Person(firstName: "Ada", lastName: "Lovelace"),
			Person(firstName: "Alan", lastName: "Turing"),
			Person(firstName: "Grace", lastName: nil),
		])
	}

	func testQueryNoRows() throws {
		let db = try makeDatabase()
		let people = try db.query(.person, sql: "select first_name, last_name from person where 0;")
		XCTAssertEqual(people, [])
	}

	func testQueryParameterValues() throws {
		let db = try makeDatabase()
		let sql = "select first_name, last_name from person where first_name = ? or first_name = ? order by rowid;"

		// Homogeneous collection
		let people = try db.query(.person, sql: sql, parameterValues: ["Alan", "Grace"])
		XCTAssertEqual(people.map(\.firstName), ["Alan", "Grace"])

		// Heterogeneous values including nil
		let values: [ParameterBindable?] = ["Ada", nil]
		let more = try db.query(.person, sql: sql, parameterValues: values)
		XCTAssertEqual(more.map(\.firstName), ["Ada"])
	}

	func testQueryParameters() throws {
		let db = try makeDatabase()
		let sql = "select first_name, last_name from person where first_name = :first or last_name = :last order by rowid;"

		// Homogeneous dictionary
		let names: [String: String] = [":first": "Ada", ":last": "Turing"]
		let people = try db.query(.person, sql: sql, parameters: names)
		XCTAssertEqual(people.map(\.firstName), ["Ada", "Alan"])

		// Heterogeneous values including nil
		let values: [String: ParameterBindable?] = [":first": "Grace", ":last": nil]
		let more = try db.query(.person, sql: sql, parameters: values)
		XCTAssertEqual(more.map(\.firstName), ["Grace"])
	}

	func testStatementResults() throws {
		let db = try makeDatabase()
		let statement = try db.prepare(sql: "select first_name, last_name from person order by rowid;")
		var names = [String]()
		try statement.results(.person) { person in
			names.append(person.firstName)
		}
		XCTAssertEqual(names, ["Ada", "Alan", "Grace"])
	}

	func testStatementRows() throws {
		let db = try makeDatabase()
		let statement = try db.prepare(sql: "select first_name, last_name from person where last_name is not null order by rowid;")
		let people = try statement.rows(using: .person)
		XCTAssertEqual(people, [
			Person(firstName: "Ada", lastName: "Lovelace"),
			Person(firstName: "Alan", lastName: "Turing"),
		])
	}

	func testConverterErrorPropagates() throws {
		let db = try makeDatabase()
		// first_name is read as non-optional, so a NULL in column 0 must throw
		XCTAssertThrowsError(try db.query(.person, sql: "select last_name, first_name from person order by rowid;"))
	}

	func testBlockErrorPropagates() throws {
		struct StopError: Error {}
		let db = try makeDatabase()
		let statement = try db.prepare(sql: "select first_name, last_name from person order by rowid;")
		var count = 0
		XCTAssertThrowsError(try statement.results(.person) { _ in
			count += 1
			throw StopError()
		}) { error in
			XCTAssertTrue(error is StopError)
		}
		XCTAssertEqual(count, 1)
	}

	func testRowConvertibleDefault() throws {
		let db = try Database()
		try db.execute(sql: "create table book(title text not null, year integer not null);")
		try db.execute(sql: "insert into book(title, year) values ('Dune', 1965), ('Neuromancer', 1984);")

		let books = try db.query(RowConverter<Book>.default, sql: "select title, year from book order by year;")
		XCTAssertEqual(books, [
			Book(title: "Dune", year: 1965),
			Book(title: "Neuromancer", year: 1984),
		])

		let statement = try db.prepare(sql: "select title, year from book where year > ?;")
		try statement.bind(parameterValues: [1970])
		var titles = [String]()
		try statement.results(.default) { (book: Book) in
			titles.append(book.title)
		}
		XCTAssertEqual(titles, ["Neuromancer"])
	}
}
