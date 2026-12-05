// swift-tools-version:6.1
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
		.default(enabledTraits: []),
	],
	dependencies: [
		.package(
			url: "https://github.com/sbooth/CSQLite",
			branch: "main",
			traits: [
				.defaults,
				"THREADSAFE_MULTITHREAD",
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
