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

#if Valkey
@_exported import Lock
public import Valkey

/// Keeps locks in Valkey, or Redis 2.6.12 and later.
///
/// Each lock is a key with a random token, which expires by itself. Valkey
/// measures the time, so the clocks of the servers do not matter.
///
/// A lock can be given twice if Valkey loses its key: when it restarts, evicts
/// it, or is replaced by a replica that did not have it yet.
@available(macOS 15.0, iOS 18.0, tvOS 18.0, visionOS 2.0, *)
public struct ValkeyLockStore<Client: ValkeyClientProtocol>: LockStore {
    private let client: Client
    private let prefix: String

    /// - Parameters:
    ///   - client: A `ValkeyClient`, a `ValkeyClusterClient` or a connection.
    ///     Clients only answer while they run.
    ///   - prefix: What the keys start with in Valkey.
    public init(client: Client, prefix: String = "lock:") {
        self.client = client
        self.prefix = prefix
    }

    public func acquire(_ key: String, token: String, ttl: Duration) async throws -> Bool {
        try await client.set(
            ValkeyKey(prefix + key), value: token, condition: .nx, expiration: .milliseconds(ttl.milliseconds)
        ) != nil
    }

    public func renew(_ key: String, token: String, ttl: Duration) async throws -> Bool {
        try await run(renewScript, key: key, arguments: [token, "\(ttl.milliseconds)"])
    }

    public func release(_ key: String, token: String) async throws -> Bool {
        try await run(releaseScript, key: key, arguments: [token])
    }

    private func run(_ script: String, key: String, arguments: [String]) async throws -> Bool {
        try await client.eval(script: script, keys: [ValkeyKey(prefix + key)], args: arguments).decode(as: Int.self) == 1
    }
}

// Reading the token and changing the key must be a single step: in between, the
// lock could expire and go to someone else.

private let renewScript = """
    if redis.call('GET', KEYS[1]) == ARGV[1] then
        return redis.call('PEXPIRE', KEYS[1], ARGV[2])
    end
    return 0
    """

private let releaseScript = """
    if redis.call('GET', KEYS[1]) == ARGV[1] then
        return redis.call('DEL', KEYS[1])
    end
    return 0
    """

extension Duration {
    fileprivate var milliseconds: Int {
        let (seconds, attoseconds) = components
        return max(1, Int(seconds) * 1000 + Int(attoseconds / 1_000_000_000_000_000))
    }
}
#endif
