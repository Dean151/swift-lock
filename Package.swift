// swift-tools-version: 6.1
// The swift-tools-version declares the minimum version of Swift required to build this package.

import PackageDescription

let valkey: TargetDependencyCondition? = .when(traits: ["Valkey"])
let postgres: TargetDependencyCondition? = .when(traits: ["Postgres"])

let logging: Target.Dependency = .product(name: "Logging", package: "swift-log")
let tracing: Target.Dependency = .product(name: "Tracing", package: "swift-distributed-tracing")
let valkeyClient: Target.Dependency = .product(name: "Valkey", package: "valkey-swift", condition: valkey)
let postgresClient: Target.Dependency = .product(name: "PostgresNIO", package: "postgres-nio", condition: postgres)

let package = Package(
    name: "swift-lock",
    platforms: [
        // Same floor as swift-rate-limiter. Linux is unaffected by this declaration.
        .macOS(.v14),
        .iOS(.v17),
        .tvOS(.v17),
        .visionOS(.v1),
    ],
    products: [
        .library(name: "Lock", targets: ["Lock"]),
        .library(name: "LockValkey", targets: ["LockValkey"]),
        .library(name: "LockPostgres", targets: ["LockPostgres"]),
    ],
    // Off by default, so that nobody downloads a client they do not use.
    traits: [
        .trait(name: "Valkey", description: "Enables the LockValkey product"),
        .trait(name: "Postgres", description: "Enables the LockPostgres product"),
    ],
    dependencies: [
        .package(url: "https://github.com/apple/swift-distributed-tracing.git", from: "1.3.0"),
        .package(url: "https://github.com/apple/swift-log.git", from: "1.6.0"),
        .package(url: "https://github.com/swift-server/swift-service-lifecycle.git", from: "2.6.0"),
        .package(url: "https://github.com/valkey-io/valkey-swift.git", from: "1.0.0"),
        .package(url: "https://github.com/vapor/postgres-nio.git", from: "1.25.0"),
    ],
    targets: [
        .target(name: "Lock", dependencies: [logging, tracing]),
        .target(name: "LockValkey", dependencies: ["Lock", valkeyClient]),
        .target(
            name: "LockPostgres",
            dependencies: [
                "Lock", logging, postgresClient,
                .product(name: "ServiceLifecycle", package: "swift-service-lifecycle", condition: postgres),
            ]
        ),
        // Needs the `Valkey` and `Postgres` traits to do anything.
        .executableTarget(
            name: "LockDemo",
            dependencies: ["LockValkey", "LockPostgres", logging, valkeyClient, postgresClient],
            path: "Demo/LockDemo"
        ),
        .testTarget(
            name: "LockTests",
            dependencies: [
                "Lock", logging, tracing,
                .product(name: "InMemoryTracing", package: "swift-distributed-tracing"),
            ]
        ),
        // Needs the `Valkey` and `Postgres` traits to do anything.
        .testTarget(
            name: "LockStoresTests",
            dependencies: ["LockValkey", "LockPostgres", logging, valkeyClient, postgresClient]
        ),
    ],
    swiftLanguageModes: [.v6]
)
