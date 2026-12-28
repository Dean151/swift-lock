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

public import Logging
import Tracing

/// Makes sure that only one instance runs a job, or edits a record, at a time.
///
/// ```swift
/// let locks = LockFactory(store: ValkeyLockStore(client: valkey))
///
/// try await locks.withLock("invoice:\(invoiceID)", ttl: .seconds(30)) {
///     try await generateInvoice(invoiceID)
/// }
/// ```
///
/// Locks are not reentrant: a task that already has a lock cannot get it again.
///
/// Stores can keep keys as they are. Never put a secret in them.
///
/// Logs, errors and spans never contain keys. Trying to get a lock is a
/// `lock acquire` span, and holding it while a closure runs is a `lock hold`
/// span.
public struct LockFactory: Sendable {
    private let store: any LockStore
    private let logger: Logger

    /// - Parameters:
    ///   - store: Where the locks are kept.
    ///   - logger: Logs what errors do not say, such as a renewal that will be
    ///     tried again. Nothing is logged by default.
    public init(store: some LockStore, logger: Logger = .lockDisabled) {
        self.store = store
        self.logger = logger
    }

    /// Runs `body` with the lock of `key`, renews it in the meantime, and
    /// releases it at the end.
    ///
    /// If the lock is lost, the task of `body` is cancelled and this throws
    /// ``LockError/lost``, whatever `body` returns or throws. A `body` that
    /// ignores the cancellation keeps running without the lock.
    ///
    /// When the calling task is cancelled, so is the one of `body`, and the lock
    /// is not renewed anymore: `body` should stop before the TTL has passed.
    ///
    /// - Parameters:
    ///   - key: What to lock.
    ///   - ttl: How long the lock survives if this process stops. It does not
    ///     limit how long `body` can run.
    ///   - wait: How long to wait for a busy lock. By default, the store is
    ///     only asked once. The time that the store takes to answer can be
    ///     added to it.
    ///   - isolation: The actor to run `body` on, which is the one of the caller.
    ///   - body: What to run with the lock.
    /// - Throws: A ``LockError``, the error of `body`, or a `CancellationError`.
    public func withLock<Result>(
        _ key: String,
        ttl: TTL = .seconds(30),
        waitingUpTo wait: Duration = .zero,
        isolation: isolated (any Actor)? = #isolation,
        _ body: () async throws -> Result
    ) async throws -> Result {
        guard let lock = try await acquire(key, ttl: ttl, waitingUpTo: wait) else { throw LockError.busy }
        return try await lock.hold(isolation: isolation, body)
    }

    /// Gets the lock of `key`, or returns `nil` if it is busy.
    ///
    /// ```swift
    /// if let lock = try await locks.tryAcquire("nightly-export") {
    ///     try await lock.hold { try await export() }
    /// }
    /// ```
    ///
    /// The lock is only renewed during ``HeldLock/hold(isolation:_:)``.
    ///
    /// - Parameters:
    ///   - key: What to lock.
    ///   - ttl: How long the lock lasts if it is not renewed.
    ///   - wait: How long to wait for a busy lock. By default, the store is
    ///     only asked once.
    /// - Throws: ``LockError/storeUnavailable(_:)`` or a `CancellationError`.
    public func tryAcquire(
        _ key: String, ttl: TTL = .seconds(30), waitingUpTo wait: Duration = .zero
    ) async throws -> HeldLock? {
        try await acquire(key, ttl: ttl, waitingUpTo: wait)
    }

    private func acquire(_ key: String, ttl: TTL, waitingUpTo wait: Duration) async throws -> HeldLock? {
        let span = startSpan("lock acquire", ofKind: .client)
        defer { span.end() }
        do {
            let lock = try await ServiceContext.withValue(span.context) {
                try await poll(key, ttl: ttl.duration, waitingUpTo: wait)
            }
            span.attributes["lock.acquired"] = lock != nil
            return lock
        } catch {
            span.fail(error)
            throw error
        }
    }

    private func poll(_ key: String, ttl: Duration, waitingUpTo wait: Duration) async throws -> HeldLock? {
        let token = makeToken()
        let deadline = ContinuousClock.now + wait
        var delay = Duration.milliseconds(10)
        while true {
            try Task.checkCancellation()
            // The store starts to count later than this: the lock is never
            // believed to last longer than it does.
            let start = ContinuousClock.now
            do {
                if try await store.acquire(key, token: token, ttl: ttl) {
                    let lock = HeldLock(
                        store: store, key: key, token: token, ttl: ttl, expiration: start + ttl, logger: logger
                    )
                    if Task.isCancelled { throw CancellationError() }
                    return lock
                }
            } catch {
                // The store may have given the lock, even if its answer is lost.
                _ = try? await releaseShielded(store, key, token: token)
                throw LockError.wrapping(error)
            }
            let remaining = ContinuousClock.now.duration(to: deadline)
            guard remaining > .zero else { return nil }
            // Random, so that those who wait do not all ask at the same time.
            try await Task.sleep(for: min(remaining, delay * Double.random(in: 0.5...1)), tolerance: .zero)
            delay = min(delay * 2, .milliseconds(250))
        }
    }
}

extension LockFactory {
    /// How long a lock lasts if it is not renewed.
    public struct TTL: Sendable, Hashable {
        public let duration: Duration

        /// - Parameter duration: At least a millisecond. Durations are limited
        ///   to a year.
        public init(_ duration: Duration) {
            precondition(duration >= .milliseconds(1), "The TTL of a lock must be at least a millisecond")
            self.duration = min(duration, .seconds(365 * 86_400))
        }

        public static func milliseconds(_ count: Int) -> TTL { TTL(.milliseconds(count)) }
        public static func seconds(_ count: Int) -> TTL { TTL(.seconds(count)) }
        public static func minutes(_ count: Int) -> TTL { TTL(.seconds(count) * 60) }
        public static func hours(_ count: Int) -> TTL { TTL(.seconds(count) * 3600) }
    }
}

/// Why a lock could not be used.
///
/// The description never contains keys, so it can be logged.
public enum LockError: Error, Sendable {
    /// Someone else has the lock, and still had it after the maximum wait.
    case busy
    /// The lock was acquired, then lost before it was released: it expired, or
    /// the store forgot it, or could not be reached for too long. Someone else
    /// may have had it in the meantime.
    case lost
    /// The store failed, with its own error. Nobody knows if the lock is free.
    case storeUnavailable(any Error)

    /// Clients have their own errors for a cancellation, but it is not a failure.
    static func wrapping(_ error: any Error) -> any Error {
        if error is CancellationError || Task.isCancelled { return CancellationError() }
        return error as? LockError ?? .storeUnavailable(error)
    }
}

extension LockError: CustomStringConvertible {
    public var description: String {
        switch self {
        case .busy: "The lock is busy"
        case .lost: "The lock was lost"
        case .storeUnavailable(let error): "The store failed with \(type(of: error))"
        }
    }
}

extension Logger {
    /// The default logger of the library, which discards everything.
    public static var lockDisabled: Logger {
        Logger(label: "swift-lock", factory: { _ in SwiftLogNoOpLogHandler() })
    }
}

extension Span {
    /// By itself, `withSpan` would record the description of errors, which can
    /// contain anything.
    func fail(_ error: any Error) {
        attributes["error.type"] =
            switch error as? LockError {
            case .busy: "busy"
            case .lost: "lost"
            case .storeUnavailable: "storeUnavailable"
            case nil: "\(type(of: error))"
            }
        setStatus(SpanStatus(code: .error))
    }
}

/// 128 random bits, so that nobody else ever has the same token.
private func makeToken() -> String {
    (0..<2).map { _ in String(UInt64.random(in: .min ... .max), radix: 36) }.joined(separator: "-")
}
