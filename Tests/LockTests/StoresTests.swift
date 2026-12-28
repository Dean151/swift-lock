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

import Foundation
import Testing
@testable import Lock

/// A clock that only moves when told to.
private final class ManualClock: Clock, @unchecked Sendable {
    struct Instant: InstantProtocol {
        var offset: Duration
        func advanced(by duration: Duration) -> Instant { Instant(offset: offset + duration) }
        func duration(to other: Instant) -> Duration { other.offset - offset }
        static func < (lhs: Instant, rhs: Instant) -> Bool { lhs.offset < rhs.offset }
    }

    // Only used from one task at a time.
    private(set) var now = Instant(offset: .zero)
    let minimumResolution = Duration.zero

    func advance(by duration: Duration) { now = now.advanced(by: duration) }
    func sleep(until deadline: Instant, tolerance: Duration?) async throws { now = max(now, deadline) }
}

@Suite struct InMemoryLockStoreTests {
    private let clock = ManualClock()

    @Test func expires() async {
        let store = InMemoryLockStore(clock: clock)
        #expect(await store.acquire("key", token: "a", ttl: .seconds(10)))
        clock.advance(by: .seconds(9))
        #expect(await !store.acquire("key", token: "b", ttl: .seconds(10)))
        #expect(await store.renew("key", token: "a", ttl: .seconds(10)))
        clock.advance(by: .seconds(9))
        #expect(await !store.acquire("key", token: "b", ttl: .seconds(10)))
        clock.advance(by: .seconds(1))
        #expect(await !store.renew("key", token: "a", ttl: .seconds(10)))
        #expect(await store.acquire("key", token: "b", ttl: .seconds(10)))
        #expect(await !store.release("key", token: "a"))
        #expect(await store.release("key", token: "b"))
    }

    @Test func forgetsExpiredLocks() async {
        let store = InMemoryLockStore(clock: clock)
        for index in 0..<1024 { _ = await store.acquire("\(index)", token: "a", ttl: .seconds(1)) }
        #expect(await store.count == 1024)
        clock.advance(by: .seconds(1))
        _ = await store.acquire("last", token: "a", ttl: .seconds(1))
        #expect(await store.count == 1)
    }
}

@Suite struct FileLockStoreTests {
    private let directory = NSTemporaryDirectory() + "swift-lock-\(UUID().uuidString)/nested"

    private func files() throws -> [String] { try FileManager.default.contentsOfDirectory(atPath: directory) }

    @Test func locksBetweenStores() async throws {
        // `flock` treats two open files alike, in one process or in two.
        let (a, b) = (FileLockStore(directory: directory), FileLockStore(directory: directory))
        #expect(try await a.acquire("key", token: "a", ttl: .seconds(10)))
        #expect(try await !a.acquire("key", token: "b", ttl: .seconds(10)))
        #expect(try await !b.acquire("key", token: "b", ttl: .seconds(10)))
        #expect(await !b.release("key", token: "a"))
        #expect(await a.renew("key", token: "a", ttl: .seconds(10)))
        #expect(await a.release("key", token: "a"))
        #expect(try files().isEmpty)
        #expect(try await b.acquire("key", token: "b", ttl: .seconds(10)))
    }

    @Test func releasesWithItsStore() async throws {
        let store = FileLockStore(directory: directory)
        do {
            let other = FileLockStore(directory: directory)
            #expect(try await other.acquire("key", token: "a", ttl: .seconds(10)))
            #expect(try await !store.acquire("key", token: "b", ttl: .seconds(10)))
        }
        #expect(try await store.acquire("key", token: "b", ttl: .seconds(10)))
    }

    @Test func releasesTheLocksOfADeadProcess() async throws {
        let store = FileLockStore(directory: directory)
        #expect(try await store.acquire("key", token: "a", ttl: .seconds(10)))
        let path = "\(directory)/\(FileLockStore.fileName(of: "other"))"
        let process = Process()
        process.executableURL = URL(fileURLWithPath: "/usr/bin/env")
        process.arguments = [
            "perl", "-e", "open(F, '>', $ARGV[0]); flock(F, 6) or die; $| = 1; print 'x'; sleep 100", path,
        ]
        let output = Pipe()
        process.standardOutput = output
        try process.run()
        _ = output.fileHandleForReading.readData(ofLength: 1)
        #expect(try await !store.acquire("other", token: "a", ttl: .seconds(10)))
        kill(process.processIdentifier, SIGKILL)
        process.waitUntilExit()
        #expect(try await store.acquire("other", token: "a", ttl: .seconds(10)))
    }

    @Test func expiresInItsStore() async throws {
        let store = FileLockStore(directory: directory)
        #expect(try await store.acquire("key", token: "a", ttl: .milliseconds(20)))
        try await Task.sleep(for: .milliseconds(30))
        #expect(try await store.acquire("key", token: "b", ttl: .seconds(10)))
        #expect(await !store.renew("key", token: "a", ttl: .seconds(10)))
    }

    @Test func noticesARemovedFile() async throws {
        let store = FileLockStore(directory: directory)
        #expect(try await store.acquire("key", token: "a", ttl: .seconds(10)))
        try FileManager.default.removeItem(atPath: "\(directory)/key.lock")
        #expect(await !store.renew("key", token: "a", ttl: .seconds(10)))
        #expect(await !store.release("key", token: "a"))
    }

    @Test func stressBetweenStores() async throws {
        // Files are removed and created again all the time.
        let running = Counter()
        try await withThrowingTaskGroup(of: Void.self) { group in
            for _ in 0..<8 {
                group.addTask { [directory] in
                    let locks = LockFactory(store: .files(in: directory))
                    for _ in 0..<20 {
                        try await locks.withLock("key", waitingUpTo: .seconds(50)) {
                            #expect(await running.add(1) == 1)
                            await Task.yield()
                            await running.add(-1)
                        }
                    }
                }
            }
            try await group.waitForAll()
        }
    }

    @Test func reportsAnUnusableDirectory() async throws {
        let locks = LockFactory(store: .files(in: "/dev/null/locks"))
        await #expect(throws: LockError.self) { try await locks.tryAcquire("key") }
    }

    @Test func fileNames() {
        #expect(FileLockStore.fileName(of: "invoice:42") == "invoice%3a42.lock")
        #expect(FileLockStore.fileName(of: "../A\n") == "%2e%2e%2f%41%0a.lock")
        let long = String(repeating: "é", count: 200)
        #expect(FileLockStore.fileName(of: long).utf8.count < 255)
        #expect(FileLockStore.fileName(of: long) != FileLockStore.fileName(of: long + "a"))
    }
}

actor Counter {
    private var value = 0
    @discardableResult func add(_ amount: Int) -> Int {
        value += amount
        return value
    }
}
