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

/// Where locks are kept.
///
/// Conform your own type to use another database.
///
/// Each attempt to get a lock has its own random token. Only the one that got
/// the lock can renew or release it.
///
/// All functions must return soon after their task is cancelled.
public protocol LockStore: Sendable {
    /// Takes the lock of `key`, unless someone has it. Must be atomic.
    ///
    /// - Parameters:
    ///   - key: What to lock.
    ///   - token: What identifies the new owner.
    ///   - ttl: How long the lock lasts if it is not renewed.
    /// - Returns: Whether the lock was taken.
    func acquire(_ key: String, token: String, ttl: Duration) async throws -> Bool

    /// Makes the lock last for `ttl` from now, if `token` still has it. Must be
    /// atomic.
    ///
    /// - Returns: Whether `token` still has the lock.
    func renew(_ key: String, token: String, ttl: Duration) async throws -> Bool

    /// Frees the lock, if `token` still has it. Must be atomic.
    ///
    /// - Returns: Whether `token` still had the lock.
    func release(_ key: String, token: String) async throws -> Bool

    /// Returns when `token` does not have the lock anymore, or when the task is
    /// cancelled.
    ///
    /// For stores that know it before the next renewal. By default, waits for
    /// the cancellation.
    func waitUntilLost(_ key: String, token: String) async
}

extension LockStore {
    public func waitUntilLost(_ key: String, token: String) async {
        while !Task.isCancelled { try? await Task.sleep(for: .seconds(86_400)) }
    }
}
