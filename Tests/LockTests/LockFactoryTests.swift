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

import InMemoryTracing
import Logging
import Testing
import Tracing
@testable import Lock

struct TestError: Error, CustomStringConvertible {
    var description: String { "failed for secret" }
}

/// Fails or loses its locks when told to.
private actor FakeStore: LockStore {
    enum Mode { case working, failing, hanging, failingAfterAcquiring }

    let store = InMemoryLockStore()
    private(set) var renewals = 0
    private(set) var releases = 0
    private var mode = Mode.working
    private var failuresLeft = Int.max
    private var watchers: [AsyncStream<Never>.Continuation] = []

    init(_ mode: Mode = .working) { self.mode = mode }

    func set(_ mode: Mode, times: Int = .max) {
        self.mode = mode
        failuresLeft = times
    }

    func loseSession() { watchers.forEach { $0.finish() } }

    private func fail() async throws {
        guard failuresLeft > 0 else { return }
        switch mode {
        case .working, .failingAfterAcquiring: return
        case .failing:
            failuresLeft -= 1
            throw TestError()
        case .hanging: try await Task.sleep(for: .seconds(100))
        }
    }

    func acquire(_ key: String, token: String, ttl: Duration) async throws -> Bool {
        try await fail()
        let isAcquired = await store.acquire(key, token: token, ttl: ttl)
        if mode == .failingAfterAcquiring { throw TestError() }
        return isAcquired
    }

    func renew(_ key: String, token: String, ttl: Duration) async throws -> Bool {
        try await fail()
        renewals += 1
        return await store.renew(key, token: token, ttl: ttl)
    }

    func release(_ key: String, token: String) async throws -> Bool {
        try Task.checkCancellation()
        try await fail()
        releases += 1
        return await store.release(key, token: token)
    }

    func waitUntilLost(_ key: String, token: String) async {
        let (stream, continuation) = AsyncStream<Never>.makeStream()
        watchers.append(continuation)
        for await _ in stream {}
    }
}

private final class Recorder: LogHandler, @unchecked Sendable {
    // Only written by one task at a time.
    var lines: [String] = []
    var metadata: Logger.Metadata = [:]
    var logLevel = Logger.Level.trace
    subscript(metadataKey key: String) -> Logger.Metadata.Value? {
        get { metadata[key] }
        set { metadata[key] = newValue }
    }
    func log(event: LogEvent) { lines.append("\(event.message) \(event.metadata ?? [:])") }
}

private func isBusy(_ error: any Error) -> Bool { if case LockError.busy = error { true } else { false } }
private func isLost(_ error: any Error) -> Bool { if case LockError.lost = error { true } else { false } }
private func isFailing(_ error: any Error) -> Bool {
    if case LockError.storeUnavailable = error { true } else { false }
}

private func sleepForever() async throws { try await Task.sleep(for: .seconds(100)) }

@Suite(.timeLimit(.minutes(1))) struct LockFactoryTests {
    private let store = FakeStore()
    private var locks: LockFactory { LockFactory(store: store) }

    // MARK: Acquiring

    @Test func returnsTheResultAndReleases() async throws {
        #expect(try await locks.withLock("key") { 42 } == 42)
        #expect(try await locks.withLock("key") { 43 } == 43)
        #expect(await store.releases == 2)
        #expect(await store.store.count == 0)
    }

    @Test func throwsTheErrorOfTheBodyAndReleases() async throws {
        await #expect(throws: TestError.self) { try await locks.withLock("key") { throw TestError() } }
        #expect(await store.store.count == 0)
    }

    @Test func isBusyForOthers() async throws {
        try await locks.withLock("key") {
            await #expect { try await locks.withLock("key") { Issue.record("Not alone") } } throws: { isBusy($0) }
            #expect(try await locks.tryAcquire("key") == nil)
            // Another key is not busy.
            try await locks.withLock("other") {}
        }
    }

    @Test func waitsForItsTurn() async throws {
        let lock = try #require(try await locks.tryAcquire("key"))
        async let result = locks.withLock("key", waitingUpTo: .seconds(30)) { "done" }
        try await Task.sleep(for: .milliseconds(50))
        try await lock.release()
        #expect(try await result == "done")
    }

    @Test func stopsWaiting() async throws {
        let lock = try #require(try await locks.tryAcquire("key"))
        let start = ContinuousClock.now
        await #expect { try await locks.withLock("key", waitingUpTo: .milliseconds(100)) {} } throws: { isBusy($0) }
        #expect(try await locks.tryAcquire("key", waitingUpTo: .milliseconds(100)) == nil)
        #expect(start.duration(to: .now) >= .milliseconds(200))
        try await lock.release()
    }

    @Test func canBeCancelledWhileWaiting() async throws {
        let lock = try #require(try await locks.tryAcquire("key"))
        let task = Task { [locks] in try await locks.withLock("key", waitingUpTo: .seconds(100)) {} }
        try await Task.sleep(for: .milliseconds(20))
        task.cancel()
        await #expect(throws: CancellationError.self) { try await task.value }
        try await lock.release()
    }

    @Test func onlyOneAtATime() async throws {
        let (running, count) = (Counter(), Counter())
        try await withThrowingTaskGroup(of: Void.self) { group in
            for _ in 0..<20 {
                group.addTask {
                    try await locks.withLock("key", waitingUpTo: .seconds(50)) {
                        #expect(await running.add(1) == 1)
                        try await Task.sleep(for: .milliseconds(2))
                        await running.add(-1)
                        await count.add(1)
                    }
                }
            }
            try await group.waitForAll()
        }
        #expect(await count.add(0) == 20)
    }

    @Test func reportsAFailingStore() async throws {
        await store.set(.failing)
        await #expect { try await locks.withLock("secret") {} } throws: {
            isFailing($0) && !"\($0)".contains("secret")
        }
        await #expect { try await locks.tryAcquire("secret") } throws: { isFailing($0) }
    }

    @Test func releasesWhenTheAnswerIsLost() async throws {
        await store.set(.failingAfterAcquiring)
        await #expect { try await locks.tryAcquire("key") } throws: { isFailing($0) }
        #expect(await store.store.count == 0)
    }

    // MARK: Holding

    @MainActor @Test func runsOnTheActorOfTheCaller() async throws {
        // Neither is `Sendable`, and this only compiles if it stays possible.
        final class Counter { var value = 0 }
        let counter = Counter()
        let result = try await locks.withLock("key") {
            MainActor.assertIsolated()
            await Task.yield()
            MainActor.assertIsolated()
            counter.value += 1
            return counter
        }
        #expect(result === counter && counter.value == 1)
    }

    @Test func renewsWhileTheBodyRuns() async throws {
        try await locks.withLock("key", ttl: .milliseconds(600)) {
            for _ in 0..<15 {
                try await Task.sleep(for: .milliseconds(100))
                #expect(try await locks.tryAcquire("key") == nil)
            }
        }
        #expect(await store.renewals >= 3)
        #expect(await store.store.count == 0)
    }

    @Test func cancelsTheBodyWhenTheLockIsTaken() async throws {
        await #expect {
            try await locks.withLock("key", ttl: .milliseconds(300)) {
                // As if it had expired.
                await store.store.clear()
                #expect(try await locks.tryAcquire("key", ttl: .minutes(1)) != nil)
                try await sleepForever()
            }
        } throws: { isLost($0) }
        // The lock of the other is still there.
        #expect(await store.store.count == 1)
    }

    @Test func cancelsTheBodyAsSoonAsTheStoreKnows() async throws {
        let start = ContinuousClock.now
        await #expect {
            try await locks.withLock("key", ttl: .minutes(10)) {
                try await Task.sleep(for: .milliseconds(50))
                await store.loseSession()
                try await sleepForever()
            }
        } throws: { isLost($0) }
        #expect(start.duration(to: .now) < .seconds(20))
    }

    @Test(arguments: [true, false]) func cancelsTheBodyBeforeTheExpiration(hangs: Bool) async throws {
        let start = ContinuousClock.now
        var duration = Duration.zero
        await #expect {
            try await locks.withLock("key", ttl: .seconds(2)) {
                await store.set(hangs ? .hanging : .failing)
                defer { duration = start.duration(to: .now) }
                do { try await sleepForever() } catch {
                    await store.set(.working)
                    throw error
                }
            }
        } throws: { isLost($0) }
        #expect(duration > .seconds(1.5) && duration < .seconds(2))
    }

    @Test func survivesAShortFailure() async throws {
        let recorder = Recorder()
        let locks = LockFactory(store: store, logger: Logger(label: "test") { _ in recorder })
        try await locks.withLock("secret", ttl: .milliseconds(900)) {
            await store.set(.failing, times: 2)
            try await Task.sleep(for: .milliseconds(1500))
        }
        #expect(recorder.lines.count == 2)
        #expect(recorder.lines.allSatisfy { $0.contains("TestError") && !$0.contains("secret") })
    }

    @Test func reportsALossFoundAtTheEnd() async throws {
        await #expect {
            try await locks.withLock("key", ttl: .minutes(1)) { await store.store.clear() }
        } throws: { isLost($0) }
    }

    @Test func reportsALossRatherThanTheErrorOfTheBody() async throws {
        await #expect {
            try await locks.withLock("key", ttl: .minutes(1)) {
                await store.store.clear()
                throw TestError()
            }
        } throws: { isLost($0) }
    }

    @Test func succeedsWhenOnlyTheReleaseFails() async throws {
        let recorder = Recorder()
        let locks = LockFactory(store: store, logger: Logger(label: "test") { _ in recorder })
        let result = try await locks.withLock("secret") {
            await store.set(.failing)
            return 1
        }
        #expect(result == 1)
        #expect(recorder.lines.count == 1 && !recorder.lines[0].contains("secret"))
    }

    @Test func releasesWhenCancelled() async throws {
        let (started, continuation) = AsyncStream<Void>.makeStream()
        let task = Task { [locks] in
            try await locks.withLock("key", ttl: .minutes(1)) {
                continuation.yield()
                try await sleepForever()
            }
        }
        for await _ in started { break }
        task.cancel()
        await #expect(throws: CancellationError.self) { try await task.value }
        #expect(await store.releases == 1)
        #expect(await store.store.count == 0)
    }

    @Test func keepsTheTaskLocals() async throws {
        enum Local { @TaskLocal static var value = 0 }
        let value = try await Local.$value.withValue(1) { try await locks.withLock("key") { Local.value } }
        #expect(value == 1)
    }

    // MARK: Held locks

    @Test func expiresWithoutRenewal() async throws {
        let lock = try #require(try await locks.tryAcquire("key", ttl: .milliseconds(100)))
        #expect(try await locks.tryAcquire("key") == nil)
        #expect(try await locks.tryAcquire("key", waitingUpTo: .seconds(20)) != nil)
        await #expect { try await lock.renew() } throws: { isLost($0) }
        await #expect { try await lock.release() } throws: { isLost($0) }
        await #expect { try await lock.hold { try await sleepForever() } } throws: { isLost($0) }
        #expect(await store.store.count == 1)
    }

    @Test func renewsByHand() async throws {
        let lock = try #require(try await locks.tryAcquire("key", ttl: .seconds(1)))
        for _ in 0..<4 {
            try await Task.sleep(for: .milliseconds(400))
            try await lock.renew()
        }
        try await lock.release()
        await #expect { try await lock.release() } throws: { isLost($0) }
        #expect(await store.store.count == 0)
    }

    @Test func holdsAnOldLock() async throws {
        let lock = try #require(try await locks.tryAcquire("key", ttl: .seconds(1)))
        try await Task.sleep(for: .milliseconds(700))
        try await lock.hold { try await Task.sleep(for: .milliseconds(600)) }
        #expect(await store.renewals >= 1)
        #expect(await store.store.count == 0)
    }

    @Test func reportsAFailingRelease() async throws {
        let lock = try #require(try await locks.tryAcquire("key"))
        await store.set(.failing)
        await #expect { try await lock.renew() } throws: { isFailing($0) }
        await #expect { try await lock.release() } throws: { isFailing($0) }
    }

    @Test func ttlUnits() {
        #expect(LockFactory.TTL.milliseconds(1500).duration == .seconds(1.5))
        #expect(LockFactory.TTL.minutes(2) == .seconds(120))
        #expect(LockFactory.TTL.hours(2) == .minutes(120))
        #expect(LockFactory.TTL.hours(1_000_000) == .hours(365 * 24))
    }
}

/// The tracer is global: these tests are the only ones that check spans.
@Suite(.serialized) struct TracingTests {
    @Test func spansHaveNoKeyNorDescription() async throws {
        let tracer = InMemoryTracer()
        InstrumentationSystem.bootstrap(tracer)
        let locks = LockFactory(store: InMemoryLockStore())
        // Other tests run at the same time: only looks at the spans of this one.
        let root = tracer.startSpan("root")
        await ServiceContext.$current.withValue(root.context) {
            await #expect(throws: TestError.self) {
                try await locks.withLock("secret") {
                    #expect(try await locks.tryAcquire("secret") == nil)
                    throw TestError()
                }
            }
        }
        root.end()
        let traceID = root.context.inMemorySpanContext?.traceID
        let spans = tracer.finishedSpans.filter { $0.spanContext.traceID == traceID }
        #expect(spans.map(\.operationName) == ["lock acquire", "lock acquire", "lock hold", "root"])
        #expect(spans[0].attributes["lock.acquired"]?.toSpanAttribute() == .bool(true))
        #expect(spans[1].attributes["lock.acquired"]?.toSpanAttribute() == .bool(false))
        #expect(spans[1].spanContext.parentSpanID == spans[2].spanContext.spanID)
        #expect(spans[2].attributes["error.type"]?.toSpanAttribute() == .string("TestError"))
        #expect(!"\(spans)".contains("secret"))
    }
}
