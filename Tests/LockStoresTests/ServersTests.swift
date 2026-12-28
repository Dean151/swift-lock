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
import Testing
import Valkey

private let environment = ProcessInfo.processInfo.environment

/// Needs servers: `VALKEY_HOST` and `POSTGRES_HOST`, and optionally
/// `VALKEY_PORT` and `POSTGRES_PORT`. The password of `postgres` is `postgres`.
@Suite(.timeLimit(.minutes(1))) struct ServersTests {
    @Suite(.enabled(if: environment["VALKEY_HOST"] != nil))
    struct ValkeyTests {
        private let key = UUID().uuidString

        @available(macOS 15.0, iOS 18.0, tvOS 18.0, visionOS 2.0, *)
        private func withStore(
            _ body: (ValkeyLockStore<ValkeyClient>, ValkeyClient) async throws -> Void
        ) async throws {
            let client = ValkeyClient(
                .hostname(environment["VALKEY_HOST"]!, port: Int(environment["VALKEY_PORT"] ?? "") ?? 6379),
                logger: Logger(label: "tests")
            )
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask { await client.run() }
                defer { group.cancelAll() }
                try await body(ValkeyLockStore(client: client, prefix: "test:"), client)
            }
        }

        @available(macOS 15.0, iOS 18.0, tvOS 18.0, visionOS 2.0, *)
        @Test func behavesAsAStore() async throws {
            try await withStore { store, _ in try await expectStore(store, store, key: key) }
        }

        @available(macOS 15.0, iOS 18.0, tvOS 18.0, visionOS 2.0, *)
        @Test func onlyOneAtATime() async throws {
            try await withStore { store, _ in try await expectExclusion([LockFactory(store: store), LockFactory(store: store)], key: key) }
        }

        @available(macOS 15.0, iOS 18.0, tvOS 18.0, visionOS 2.0, *)
        @Test func releasesWhenCancelled() async throws {
            try await withStore { store, _ in try await expectReleaseWhenCancelled(store, store, key: key) }
        }

        @available(macOS 15.0, iOS 18.0, tvOS 18.0, visionOS 2.0, *)
        @Test func renewsTheTTL() async throws {
            try await withStore { store, client in
                func ttl() async throws -> Int { try await client.pttl(ValkeyKey("test:" + key)) }
                let isAcquired = try await store.acquire(key, token: "a", ttl: .seconds(10))
                #expect(isAcquired)
                #expect((5_000...10_000).contains(try await ttl()))
                #expect(try await store.renew(key, token: "a", ttl: .seconds(100)))
                #expect((90_000...100_000).contains(try await ttl()))
                #expect(try await !store.renew(key, token: "b", ttl: .seconds(1000)))
                #expect((90_000...100_000).contains(try await ttl()))
                #expect(try await store.release(key, token: "a"))
                #expect(try await ttl() == -2)
            }
        }

        @available(macOS 15.0, iOS 18.0, tvOS 18.0, visionOS 2.0, *)
        @Test func cancelsTheBodyWhenTheKeyIsLost() async throws {
            try await withStore { store, client in
                await #expect {
                    try await LockFactory(store: store).withLock(key, ttl: .seconds(1)) {
                        // As if Valkey had restarted, and another server came.
                        _ = try await client.set(ValkeyKey("test:" + key), value: "other")
                        try await Task.sleep(for: .seconds(100))
                    }
                } throws: { isLost($0) }
                #expect(try await client.get(ValkeyKey("test:" + key)).map { String($0) } == "other")
                _ = try await client.del(keys: [ValkeyKey("test:" + key)])
            }
        }
    }

    @Suite(.enabled(if: environment["POSTGRES_HOST"] != nil))
    struct PostgresTests {
        private let key = UUID().uuidString

        private func makeClient(port: Int? = nil, maximumConnections: Int = 5) -> PostgresClient {
            var configuration = PostgresClient.Configuration(
                host: port == nil ? environment["POSTGRES_HOST"]! : "127.0.0.1",
                port: port ?? Int(environment["POSTGRES_PORT"] ?? "") ?? 5432,
                username: "postgres", password: "postgres", database: "postgres", tls: .disable
            )
            configuration.options.maximumConnections = maximumConnections
            // On macOS, a client only stops once its attempts to connect end.
            configuration.options.connectTimeout = .seconds(1)
            return PostgresClient(configuration: configuration)
        }

        /// Runs two stores, each with its own session, as two servers would.
        private func withStores(
            _ body: (PostgresAdvisoryLockStore, PostgresAdvisoryLockStore, PostgresClient) async throws -> Void
        ) async throws {
            let client = makeClient()
            let stores = (0..<2).map { _ in PostgresAdvisoryLockStore(client: client, prefix: "test:") }
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask { await client.run() }
                for store in stores { group.addTask { await store.run() } }
                defer { group.cancelAll() }
                do {
                    try await body(stores[0], stores[1], client)
                } catch let error as PSQLError {
                    Issue.record("\(String(reflecting: error))")
                }
            }
        }

        /// The sessions that have the lock of `key`.
        private func owners(_ key: String, _ client: PostgresClient) async throws -> [Int] {
            let rows = try await client.query(
                """
                SELECT pid FROM pg_locks, hashtextextended(\("test:" + key), 0) AS hash
                WHERE locktype = 'advisory' AND granted
                    AND classid::bigint = (hash >> 32) & 4294967295 AND objid::bigint = hash & 4294967295
                """
            )
            var owners: [Int] = []
            for try await pid in rows.decode(Int.self) { owners.append(pid) }
            return owners
        }

        @Test func behavesAsAStore() async throws {
            try await withStores { a, b, client in
                try await expectStore(a, b, key: key)
                try await expectStore(a, a, key: key)
                #expect(try await owners(key, client).isEmpty)
            }
        }

        @Test func onlyOneAtATime() async throws {
            try await withStores { a, b, client in
                try await expectExclusion([LockFactory(store: a), LockFactory(store: b)], key: key)
                #expect(try await owners(key, client).isEmpty)
            }
        }

        @Test func releasesWhenCancelled() async throws {
            try await withStores { a, b, _ in try await expectReleaseWhenCancelled(a, b, key: key) }
        }

        @Test func neverLeavesALockWhenCancelled() async throws {
            try await withStores { a, _, client in
                let locks = LockFactory(store: a)
                try await withThrowingTaskGroup(of: Void.self) { group in
                    for index in 0..<100 {
                        group.addTask {
                            let task = Task { try await locks.withLock("\(key)-\(index % 10)") {} }
                            try await Task.sleep(for: .microseconds(index * 50))
                            task.cancel()
                            _ = await task.result
                        }
                    }
                    try await group.waitForAll()
                }
                for index in 0..<10 { #expect(try await owners("\(key)-\(index)", client).isEmpty) }
            }
        }

        @Test func cancelsTheBodyWhenTheSessionCloses() async throws {
            try await withStores { a, b, client in
                let start = ContinuousClock.now
                await #expect {
                    try await LockFactory(store: a).withLock(key, ttl: .minutes(10)) {
                        let pid = try #require(try await owners(key, client).first)
                        try await client.query("SELECT pg_terminate_backend(\(pid)::int)")
                        try await Task.sleep(for: .seconds(100))
                    }
                } throws: { isLost($0) }
                #expect(start.duration(to: .now) < .seconds(20))
                // The lock is free, and the store has a new session.
                let isAcquired = try await b.acquire(key, token: "b", ttl: .seconds(10))
                #expect(isAcquired)
                #expect(try await b.release(key, token: "b"))
                #expect(try await LockFactory(store: a).withLock(key) { true })
            }
        }

        @Test func releasesEverythingWhenItStops() async throws {
            let client = makeClient()
            let store = PostgresAdvisoryLockStore(client: client, prefix: "test:")
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask { await client.run() }
                defer { group.cancelAll() }
                let running = Task { await store.run() }
                await #expect {
                    try await LockFactory(store: store).withLock(key, ttl: .minutes(10)) {
                        running.cancel()
                        try await Task.sleep(for: .seconds(100))
                    }
                } throws: { isLost($0) }
                await running.value
                // Postgres notices the closed session a little later.
                let deadline = ContinuousClock.now + .seconds(10)
                while try await !owners(key, client).isEmpty, .now < deadline {
                    try await Task.sleep(for: .milliseconds(10))
                }
                #expect(try await owners(key, client).isEmpty)
            }
        }

        @Test func usesASingleConnection() async throws {
            let client = makeClient(maximumConnections: 2)
            let store = PostgresAdvisoryLockStore(client: client, prefix: "test:")
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask { await client.run() }
                group.addTask { await store.run() }
                try await withThrowingTaskGroup(of: Void.self) { bodies in
                    for index in 0..<20 {
                        bodies.addTask {
                            try await LockFactory(store: store).withLock("\(key)-\(index)") {
                                // Would wait forever if each lock had its own.
                                _ = try await client.query("SELECT 1").collect()
                            }
                        }
                    }
                    try await bodies.waitForAll()
                }
                group.cancelAll()
            }
        }

        @Test func reportsAServerThatDoesNotAnswer() async throws {
            let client = makeClient(port: 1)
            let store = PostgresAdvisoryLockStore(client: client, timeout: .milliseconds(300))
            await withTaskGroup(of: Void.self) { group in
                group.addTask { await client.run() }
                group.addTask { await store.run() }
                await #expect { try await LockFactory(store: store).tryAcquire(key) } throws: {
                    if case LockError.storeUnavailable = $0 { true } else { false }
                }
                group.cancelAll()
            }
        }
    }
}

private func isLost(_ error: any Error) -> Bool { if case LockError.lost = error { true } else { false } }

/// `other` can be the same store, or the one of another server.
private func expectStore(_ store: some LockStore, _ other: some LockStore, key: String) async throws {
    #expect(try await store.acquire(key, token: "a", ttl: .seconds(1)))
    #expect(try await !other.acquire(key, token: "b", ttl: .seconds(1)))
    #expect(try await !other.renew(key, token: "b", ttl: .seconds(1)))
    #expect(try await !other.release(key, token: "b"))
    #expect(try await store.release(key, token: "a"))
    #expect(try await !store.release(key, token: "a"))

    // Renewed, it lasts longer than its first TTL.
    #expect(try await store.acquire(key, token: "c", ttl: .milliseconds(500)))
    #expect(try await store.renew(key, token: "c", ttl: .seconds(3)))
    try await Task.sleep(for: .milliseconds(1700))
    #expect(try await !other.acquire(key, token: "d", ttl: .seconds(1)))
    // Then it expires.
    let lock = try await LockFactory(store: other).tryAcquire(key, waitingUpTo: .seconds(20))
    #expect(lock != nil)
    #expect(try await !store.renew(key, token: "c", ttl: .seconds(1)))
    #expect(try await !store.release(key, token: "c"))
    try await lock?.release()
}

private actor Counter {
    private(set) var total = 0
    private var running = 0
    func enter() -> Int {
        running += 1
        total += 1
        return running
    }
    func leave() { running -= 1 }
}

private func expectExclusion(_ servers: [LockFactory], key: String) async throws {
    let counter = Counter()
    try await withThrowingTaskGroup(of: Void.self) { group in
        for index in 0..<30 {
            let locks = servers[index % servers.count]
            group.addTask {
                try await locks.withLock(key, waitingUpTo: .seconds(50)) {
                    #expect(await counter.enter() == 1)
                    try await Task.sleep(for: .milliseconds(3))
                    await counter.leave()
                }
            }
        }
        try await group.waitForAll()
    }
    #expect(await counter.total == 30)
}

private func expectReleaseWhenCancelled(_ store: some LockStore, _ other: some LockStore, key: String) async throws {
    let (started, continuation) = AsyncStream<Void>.makeStream()
    let task = Task {
        try await LockFactory(store: store).withLock(key, ttl: .minutes(1)) {
            continuation.yield()
            try await Task.sleep(for: .seconds(100))
        }
    }
    for await _ in started { break }
    task.cancel()
    await #expect(throws: CancellationError.self) { try await task.value }
    #expect(try await other.acquire(key, token: "b", ttl: .seconds(1)))
    #expect(try await other.release(key, token: "b"))
}
#endif
