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

/// Keeps locks in the memory of the process.
///
/// It is for tests and servers with a single instance: other processes do not
/// see these locks.
public actor InMemoryLockStore: LockStore {
    private struct Slot {
        var token: String
        var expiration: Duration
    }

    private static let minimumSweepThreshold = 1024

    private let now: @Sendable () -> Duration
    private var slots: [String: Slot] = [:]
    private var sweepThreshold = minimumSweepThreshold

    /// - Parameter clock: Measures the time. Tests can use one they control.
    public init(clock: some Clock<Duration> = ContinuousClock()) {
        let origin = clock.now
        now = { origin.duration(to: clock.now) }
    }

    public func acquire(_ key: String, token: String, ttl: Duration) -> Bool {
        let now = now()
        if let slot = slots[key], slot.expiration > now { return false }
        slots[key] = Slot(token: token, expiration: now + ttl)
        sweepIfNeeded(at: now)
        return true
    }

    public func renew(_ key: String, token: String, ttl: Duration) -> Bool {
        guard isHeld(key, token: token) else { return false }
        slots[key]?.expiration = now() + ttl
        return true
    }

    public func release(_ key: String, token: String) -> Bool {
        guard isHeld(key, token: token) else { return false }
        slots[key] = nil
        return true
    }

    private func isHeld(_ key: String, token: String) -> Bool {
        slots[key].map { $0.token == token && $0.expiration > now() } ?? false
    }

    /// Removes the expired locks each time their number has doubled.
    private func sweepIfNeeded(at now: Duration) {
        guard slots.count > sweepThreshold else { return }
        slots = slots.filter { $0.value.expiration > now }
        sweepThreshold = max(Self.minimumSweepThreshold, slots.count * 2)
    }

    /// The number of locks in memory.
    var count: Int { slots.count }
    /// Loses all the locks, for tests.
    func clear() { slots = [:] }
}

extension LockStore where Self == InMemoryLockStore {
    /// Keeps locks in the memory of the process.
    public static var memory: InMemoryLockStore { InMemoryLockStore() }
}
