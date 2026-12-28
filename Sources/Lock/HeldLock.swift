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
import Logging
import Tracing

/// A lock that ``LockFactory/tryAcquire(_:ttl:waitingUpTo:)`` got.
///
/// It is not released when this value goes away. Use ``hold(isolation:_:)``,
/// call ``release()``, or let it expire.
public final class HeldLock: Sendable {
    private let store: any LockStore
    private let key: String
    private let token: String
    private let ttl: Duration
    private let expiration: Expiration
    private let logger: Logger

    init(
        store: any LockStore, key: String, token: String, ttl: Duration,
        expiration: ContinuousClock.Instant, logger: Logger
    ) {
        self.store = store
        self.key = key
        self.token = token
        self.ttl = ttl
        self.expiration = Expiration(expiration)
        self.logger = logger
    }

    /// Runs `body`, renews the lock in the meantime, and releases it at the end.
    ///
    /// If the lock is lost, the task of `body` is cancelled and this throws
    /// ``LockError/lost``, whatever `body` returns or throws.
    ///
    /// When the calling task is cancelled, so is the one of `body`, and the lock
    /// is not renewed anymore: `body` should stop before the TTL has passed.
    ///
    /// - Throws: ``LockError/lost`` or the error of `body`.
    public func hold<Result>(
        isolation: isolated (any Actor)? = #isolation, _ body: () async throws -> Result
    ) async throws -> Result {
        let span = startSpan("lock hold")
        defer { span.end() }
        do {
            let outcome = Outcome<Result>()
            // Not captured as the isolation of the closure, which Swift 6.1
            // would then refuse.
            let actor = isolation
            var isLost = await ServiceContext.withValue(span.context, isolation: isolation) {
                await withoutActuallyEscaping(body) { body in
                    let operation = Operation {
                        do {
                            outcome.result = .success(try await body())
                        } catch {
                            outcome.result = .failure(error)
                        }
                    }
                    return await self.runWhileRenewing(operation, on: actor)
                }
            }
            do {
                // Also finds a loss that happened since the last renewal.
                let isReleased = try await releaseShielded(store, key, token: token)
                isLost = isLost || !isReleased
            } catch {
                // `body` is done, and the lock expires by itself.
                logger.warning("Lock not released, it will expire", metadata: ["error.type": "\(type(of: error))"])
                isLost = isLost || expiration.value <= .now
            }
            if isLost { throw LockError.lost }
            return try outcome.result!.get()
        } catch {
            span.fail(error)
            throw error
        }
    }

    /// Makes the lock last for its whole TTL again.
    ///
    /// - Throws: ``LockError/lost`` if the lock is already lost,
    ///   ``LockError/storeUnavailable(_:)`` or a `CancellationError`.
    public func renew() async throws {
        do {
            guard try await tryRenewing() else { throw LockError.lost }
        } catch {
            throw LockError.wrapping(error)
        }
    }

    /// Releases the lock, even if the task is cancelled.
    ///
    /// - Throws: ``LockError/lost`` if the lock was lost before that, or
    ///   ``LockError/storeUnavailable(_:)``. It then expires by itself.
    public func release() async throws {
        let isReleased: Bool
        do {
            isReleased = try await releaseShielded(store, key, token: token)
        } catch {
            throw LockError.storeUnavailable(error)
        }
        guard isReleased else { throw LockError.lost }
    }

    // MARK: Holding

    private enum Event: Sendable {
        case finished, lost, stoppedRenewing
    }

    /// Returns whether the lock was lost before the end of `operation`.
    private func runWhileRenewing(_ operation: Operation, on actor: (any Actor)?) async -> Bool {
        await withTaskGroup(of: Event.self) { group in
            // Only a child task can be cancelled without cancelling the caller.
            group.addTask {
                await operation.run(isolation: actor)
                return .finished
            }
            group.addTask { await self.renewUntilLost() ? .lost : .stoppedRenewing }
            var isLost = false
            for await event in group {
                switch event {
                case .finished:
                    group.cancelAll()
                case .lost where !isLost:
                    logger.warning("Lock lost, its task is cancelled")
                    isLost = true
                    group.cancelAll()
                case .lost, .stoppedRenewing:
                    break
                }
            }
            return isLost
        }
    }

    /// Returns `true` when the lock is lost, or `false` if the task is cancelled
    /// before that.
    private func renewUntilLost() async -> Bool {
        await withTaskGroup(of: Bool.self) { group in
            group.addTask { await self.renewRegularly() }
            group.addTask {
                await self.store.waitUntilLost(self.key, token: self.token)
                return !Task.isCancelled
            }
            defer { group.cancelAll() }
            return await group.next()!
        }
    }

    private func renewRegularly() async -> Bool {
        // Gives up a little before the expiration, to let the task stop.
        let margin = ttl / 10
        var delay = ttl / 3
        // The lock can be older than this call.
        if expiration.value - ttl * 2 / 3 < .now { delay = .zero }
        while true {
            let limit = expiration.value - margin
            do {
                try await Task.sleep(until: min(.now + delay, limit), tolerance: .zero, clock: .continuous)
            } catch {
                return false
            }
            let remaining = ContinuousClock.now.duration(to: limit)
            guard remaining > .zero else { return true }
            do {
                let isRenewed = try await withTimeout(min(remaining, ttl / 4)) { try await self.tryRenewing() }
                guard isRenewed else { return !Task.isCancelled }
                delay = ttl / 3
            } catch {
                if Task.isCancelled { return false }
                logger.warning(
                    "Lock not renewed, trying again until it expires", metadata: ["error.type": "\(type(of: error))"]
                )
                delay = ttl / 20
            }
        }
    }

    private func tryRenewing() async throws -> Bool {
        let start = ContinuousClock.now
        guard try await store.renew(key, token: token, ttl: ttl) else { return false }
        expiration.value = start + ttl
        return true
    }
}

/// When a lock expires, unless it is renewed.
private final class Expiration: @unchecked Sendable {
    /// Protects the value. `Mutex` would need macOS 15.
    private let lock = NSLock()
    private var instant: ContinuousClock.Instant

    init(_ instant: ContinuousClock.Instant) { self.instant = instant }

    var value: ContinuousClock.Instant {
        get { lock.withLock { instant } }
        set { lock.withLock { instant = newValue } }
    }
}

/// Written by a child task, and only read once it has finished.
private final class Outcome<Value>: @unchecked Sendable {
    var result: Result<Value, any Error>?
}

/// Takes a closure to a child task.
///
/// It does not have to be `Sendable`: its caller waits for the child task, so
/// nothing else uses what it captures in the meantime.
private struct Operation: @unchecked Sendable {
    let body: () async -> Void

    init(_ body: @escaping () async -> Void) { self.body = body }

    func run(isolation: isolated (any Actor)?) async { await body() }
}

/// Releases a lock even if the current task is cancelled.
///
/// Clients refuse to work for a cancelled task, and a child task would be
/// cancelled too. This one is not a child, but it is always waited for, and
/// never for long.
func releaseShielded(_ store: any LockStore, _ key: String, token: String) async throws -> Bool {
    try await Task {
        try await withTimeout(.seconds(5)) { try await store.release(key, token: token) }
    }.value
}

/// The store did not answer in time.
struct LockTimeoutError: Error {}

private func withTimeout<Value: Sendable>(
    _ timeout: Duration, _ operation: @escaping @Sendable () async throws -> Value
) async throws -> Value {
    try await withThrowingTaskGroup(of: Value.self) { group in
        group.addTask { try await operation() }
        group.addTask {
            try await Task.sleep(for: timeout)
            throw LockTimeoutError()
        }
        defer { group.cancelAll() }
        return try await group.next()!
    }
}
