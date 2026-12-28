//
//  MIT License
//
//  Copyright (c) 2026 Thomas Durand
//
//  Permission is hereby granted, free of charge, to any person obtaining a copy
//  of this software and associated documentation files (the "Software"), to deal
//  in the Software without restriction, including without limitation the rights
//  to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
//  copies of the Software, and to permit persons to whom the Software is
//  furnished to do so, subject to the following conditions:
//
//  The above copyright notice and this permission notice shall be included in all
//  copies or substantial portions of the Software.
//
//  THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
//  IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
//  FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
//  AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
//  LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
//  OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
//  SOFTWARE.
//

#if Valkey && Postgres
import Foundation
import LockPostgres
import LockValkey
import Logging
import PostgresNIO
import Valkey

// Plays two servers that want the same locks, in Valkey then in Postgres.
// The settings are optional. Keep them in a local, git-ignored `.env` file:
//
//     VALKEY_HOST=localhost
//     VALKEY_PORT=6379
//     POSTGRES_HOST=localhost
//     POSTGRES_PORT=5432
//     POSTGRES_PASSWORD=postgres
//
// then run `set -a; source .env; set +a; swift run --enable-all-traits LockDemo`.

let environment = ProcessInfo.processInfo.environment
let logger = Logger(label: "demo")
let start = ContinuousClock.now

func say(_ text: String) {
    let seconds = start.duration(to: .now) / .seconds(1)
    print("  \(String(format: "%5.2f", seconds))s  \(text)")
}

/// Runs the same thing on both servers.
func onBoth(
    _ servers: [LockFactory], _ body: @escaping @Sendable (String, LockFactory) async throws -> Void
) async throws {
    try await withThrowingTaskGroup(of: Void.self) { group in
        for (name, locks) in zip(["A", "B"], servers) { group.addTask { try await body(name, locks) } }
        try await group.waitForAll()
    }
}

func play(_ servers: [LockFactory]) async throws {
    print("Both start the same job, and one skips it:")
    try await onBoth(servers) { name, locks in
        guard let lock = try await locks.tryAcquire("nightly-export") else { return say("\(name) skips") }
        try await lock.hold {
            say("\(name) exports…")
            try await Task.sleep(for: .milliseconds(500))
        }
    }

    print("Both edit the same invoice, for longer than the TTL, one after the other:")
    try await onBoth(servers) { name, locks in
        try await locks.withLock("invoice:42", ttl: .seconds(1), waitingUpTo: .seconds(10)) {
            say("\(name) starts")
            try await Task.sleep(for: .milliseconds(1500))
            say("\(name) ends")
        }
    }

    print("A stops without releasing its lock, and B gets it when it expires:")
    _ = try await servers[0].tryAcquire("invoice:43", ttl: .seconds(1))
    say("A stops")
    try await servers[1].withLock("invoice:43", waitingUpTo: .seconds(10)) { say("B has the lock") }
}

func loseLock(_ locks: LockFactory, by lose: () async throws -> Void) async throws {
    do {
        try await locks.withLock("invoice:44", ttl: .seconds(3)) {
            say("A has the lock")
            try await lose()
            do {
                try await Task.sleep(for: .seconds(60))
            } catch {
                say("The task of A is cancelled")
                throw error
            }
        }
    } catch LockError.lost {
        say("A knows that the lock was lost")
    }
}

@available(macOS 15.0, *)
func runDemo() async throws {
    let valkey = ValkeyClient(
        .hostname(
            environment["VALKEY_HOST"] ?? "localhost", port: environment["VALKEY_PORT"].flatMap { Int($0) } ?? 6379
        ),
        logger: logger
    )
    let postgres = PostgresClient(
        configuration: .init(
            host: environment["POSTGRES_HOST"] ?? "localhost",
            port: environment["POSTGRES_PORT"].flatMap { Int($0) } ?? 5432,
            username: "postgres", password: environment["POSTGRES_PASSWORD"] ?? "postgres",
            database: "postgres", tls: .disable
        )
    )
    // Each has its own session, as on two servers.
    let stores = (0..<2).map { _ in PostgresAdvisoryLockStore(client: postgres, prefix: "demo:", logger: logger) }

    try await withThrowingTaskGroup(of: Void.self) { group in
        group.addTask { await valkey.run() }
        group.addTask { await postgres.run() }
        for store in stores { group.addTask { await store.run() } }
        defer { group.cancelAll() }

        print("== Valkey")
        let valkeyStore = ValkeyLockStore(client: valkey, prefix: "demo:")
        try await play((0..<2).map { _ in LockFactory(store: valkeyStore, logger: logger) })
        print("Valkey loses the key, which the next renewal finds:")
        try await loseLock(LockFactory(store: valkeyStore, logger: logger)) {
            _ = try await valkey.del(keys: ["demo:invoice:44"])
        }

        print("== Postgres")
        try await play(stores.map { LockFactory(store: $0, logger: logger) })
        print("Postgres closes the session, which is known at once:")
        try await loseLock(LockFactory(store: stores[0], logger: logger)) {
            try await postgres.query(
                """
                SELECT pg_terminate_backend(pid) FROM pg_locks, hashtextextended('demo:invoice:44', 0) AS hash
                WHERE locktype = 'advisory' AND objid::bigint = hash & 4294967295
                """
            )
        }
    }
}

do {
    if #available(macOS 15.0, *) {
        try await runDemo()
    } else {
        print("The demo needs macOS 15")
    }
} catch {
    print("Failed: \(error)")
    exit(1)
}
#else
print("Run the demo with: swift run --enable-all-traits LockDemo")
#endif
