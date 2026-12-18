// swift-tools-version:6.2
//
// SPDX-FileCopyrightText: 2020 Feisty Dog, LLC <contact@feisty-dog.com>
// SPDX-License-Identifier: MIT
//
// Part of https://github.com/feistydog/FeistyDB
//

import PackageDescription

let package = Package(
	name: "FeistyDB",
	products: [
		.library(
			name: "FeistyDB",
			targets: [
				"CFeistyDB",
				"FeistyDB",
			]),
	],
	traits: [
		.trait(
			name: "ENABLE_DATABASE_CONCURRENCY",
			description: "Includes DatabaseActor and builds SQLite in multi-thread mode (SQLITE_THREADSAFE=2). Also includes DatabaseQueue and DatabaseReadQueue on platforms where Dispatch is available."
		),
		.trait(
			name: "ENABLE_COLUMN_METADATA",
			description: "Enables column and table metadata methods on Statement"
		),
		.trait(
			name: "ENABLE_NORMALIZE",
			description: "Enables Statement.normalizedSQL"
		),
		.trait(
			name: "ENABLE_PREUPDATE_HOOK",
			description: "Enables the pre-update hook"
		),
		.trait(
			name: "ENABLE_SESSION",
			description: "Enables the pre-update hook and session extension",
			enabledTraits: [
				"ENABLE_PREUPDATE_HOOK",
			]
		),
		.default(enabledTraits: [
			"ENABLE_DATABASE_CONCURRENCY",
		]),
	],
	dependencies: [
		.package(
			url: "https://github.com/sbooth/CSQLite",
			from: "3.55.0",
			traits: [
				.defaults,
				.trait(name: "THREADSAFE_MULTITHREAD", condition: .when(traits: ["ENABLE_DATABASE_CONCURRENCY"])),
				.trait(name: "ENABLE_COLUMN_METADATA", condition: .when(traits: ["ENABLE_COLUMN_METADATA"])),
				.trait(name: "ENABLE_NORMALIZE", condition: .when(traits: ["ENABLE_NORMALIZE"])),
				.trait(name: "ENABLE_PREUPDATE_HOOK", condition: .when(traits: ["ENABLE_PREUPDATE_HOOK"])),
				.trait(name: "ENABLE_SESSION", condition: .when(traits: ["ENABLE_SESSION"])),
			])
	],
	targets: [
		.target(
			name: "CFeistyDB",
			dependencies: [
				.product(name: "CSQLite", package: "CSQLite"),
			]
		),
		.target(
			name: "FeistyDB",
			dependencies: [
				"CFeistyDB",
			]
		),
		.testTarget(
			name: "FeistyDBTests",
			dependencies: [
				"FeistyDB",
			]
		),
		.testTarget(
			name: "FeistyDBPerformanceTests",
			dependencies: [
				"FeistyDB",
			]),
	],
	swiftLanguageModes: [
		.v6,
	],
	cLanguageStandard: .gnu11
)
