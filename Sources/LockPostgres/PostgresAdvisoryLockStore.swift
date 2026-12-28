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

#if Postgres
@_exported import Lock
public import Logging
public import PostgresNIO
public import ServiceLifecycle

/// Uses the advisory locks of Postgres 11 and later. No table is needed.
///
/// These locks belong to a session. This store takes one connection of the
/// client while it runs, and uses it for all its locks: they do not take the
/// connections that your queries need.
///
/// ```swift
/// let store = PostgresAdvisoryLockStore(client: postgres)
/// let services = ServiceGroup(services: [postgres, store], logger: logger)
/// ```
///
/// If the connection closes, Postgres releases all the locks of this store, and
/// their tasks are cancelled at once.
///
/// Postgres itself does not expire these locks: this store releases those that
/// are not renewed, up to a second late. If the machine of the store disappears
/// from the network, Postgres notices after about 25 seconds.
///
/// PgBouncer must be in session mode, because the other modes share sessions.
public actor PostgresAdvisoryLockStore: LockStore, Service {
    private enum Action: Sendable {
        case acquire(ttl: Duration)
        case renew(ttl: Duration)
        case release
    }

    private struct Request {
        let id: Int
        let action: Action
        let key: String
        let token: String
        let reply: AsyncStream<Result<Bool, any Error>>.Continuation
    }

    private struct Slot {
        var token: String
        var expiration: ContinuousClock.Instant
        /// Finished when the lock is lost.
        var watchers: [AsyncStream<Never>.Continuation] = []
    }

    private let client: PostgresClient
    private let prefix: String
    private let timeout: Duration
    private let logger: Logger

    private var isRunning = false
    /// Handled one by one, in the task of `run()`: if they were in the task of
    /// the caller, its cancellation could leave a lock that nobody releases.
    private var requests: [Request] = []
    private var lastID = 0
    /// The token of the request that Postgres is answering.
    private var currentToken: String?
    /// Tells the task of `run()` that there is something to do.
    private var wakeup: AsyncStream<Void>.Continuation?
    /// The locks of the current session.
    private var slots: [String: Slot] = [:]

    /// - Parameters:
    ///   - client: The client, which must run too.
    ///   - prefix: What the keys start with. Only their hash is sent to the
    ///     table of locks of Postgres, which the whole database shares.
    ///   - timeout: How long Postgres can take to answer, or to accept the
    ///     connection, before it is considered as failing.
    ///   - logger: Logs the failures of the connection. Nothing is logged by
    ///     default.
    public init(
        client: PostgresClient, prefix: String = "lock:", timeout: Duration = .seconds(10),
        logger: Logger = .lockDisabled
    ) {
        self.client = client
        self.prefix = prefix
        self.timeout = timeout
        self.logger = logger
    }

    /// Keeps the connection open, until the task is cancelled or the service
    /// shuts down. All the locks are then released.
    ///
    /// Locks cannot be acquired while this does not run.
    public func run() async {
        precondition(!isRunning, "This store is already running")
        isRunning = true
        defer { isRunning = false }
        await cancelWhenGracefulShutdown { await self.keepSession() }
    }

    public func acquire(_ key: String, token: String, ttl: Duration) async throws -> Bool {
        try await perform(.acquire(ttl: ttl), key: key, token: token)
    }

    public func renew(_ key: String, token: String, ttl: Duration) async throws -> Bool {
        guard mayHold(key, token: token) else { return false }
        return try await perform(.renew(ttl: ttl), key: key, token: token)
    }

    public func release(_ key: String, token: String) async throws -> Bool {
        guard mayHold(key, token: token) else { return false }
        return try await perform(.release, key: key, token: token)
    }

    public func waitUntilLost(_ key: String, token: String) async {
        guard slots[key]?.token == token else { return }
        let (stream, continuation) = AsyncStream<Never>.makeStream()
        slots[key]?.watchers.append(continuation)
        for await _ in stream {}
    }

    /// Avoids to wait for a session only to learn that the lock is lost.
    private func mayHold(_ key: String, token: String) -> Bool {
        slots[key]?.token == token || currentToken == token
    }

    // MARK: Requests

    private func perform(_ action: Action, key: String, token: String) async throws -> Bool {
        let (replies, reply) = AsyncStream<Result<Bool, any Error>>.makeStream()
        lastID += 1
        let id = lastID
        requests.append(Request(id: id, action: action, key: key, token: token, reply: reply))
        wakeup?.yield()
        // Without a connection, requests must not accumulate.
        defer { requests.removeAll { $0.id == id } }
        return try await withThrowingTaskGroup(of: Bool.self) { [timeout] group in
            group.addTask {
                for await result in replies { return try result.get() }
                throw CancellationError()
            }
            group.addTask {
                try await Task.sleep(for: timeout)
                throw PostgresAdvisoryLockError.timeout
            }
            defer { group.cancelAll() }
            return try await group.next()!
        }
    }

    private func handle(_ request: Request, on connection: PostgresConnection) async throws -> Bool {
        let (key, token) = (request.key, request.token)
        // Postgres would give again a lock that this session already has.
        switch request.action {
        case .acquire(let ttl):
            guard slots[key] == nil else { return false }
            do {
                guard try await query("SELECT pg_try_advisory_lock(hashtextextended(\(prefix + key), 0))", on: connection) else {
                    return false
                }
            } catch {
                if !connection.isClosed { _ = try? await unlock(key, on: connection) }
                throw error
            }
            slots[key] = Slot(token: token, expiration: .now + ttl)
            return true
        case .renew(let ttl):
            guard slots[key]?.token == token else { return false }
            // The lock lasts as long as the session: checks that it still works.
            _ = try await query("SELECT true", on: connection)
            slots[key]?.expiration = .now + ttl
            return true
        case .release:
            guard slots[key]?.token == token else { return false }
            let isReleased = try await unlock(key, on: connection)
            forget(key)
            return isReleased
        }
    }

    private func forget(_ key: String) {
        for watcher in slots.removeValue(forKey: key)?.watchers ?? [] { watcher.finish() }
    }

    // MARK: Session

    private func keepSession() async {
        while !Task.isCancelled {
            do {
                try await client.withConnection { connection in
                    try await self.serve(on: connection)
                }
                if !Task.isCancelled { logger.warning("Connection of the locks closed, they are lost") }
            } catch {
                if Task.isCancelled { return }
                logger.warning("Connection of the locks failed", metadata: ["error.type": "\(type(of: error))"])
                try? await Task.sleep(for: .milliseconds(500))
            }
        }
    }

    /// Handles requests until the connection closes or the task is cancelled.
    private func serve(on connection: PostgresConnection) async throws {
        let (wakeups, wakeup) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
        connection.closeFuture.whenComplete { _ in wakeup.finish() }
        do {
            try await withTaskCancellationHandler {
                // Closes the session if the network is down, even if this
                // process does not say anything.
                _ = try await query(
                    """
                    SELECT set_config('tcp_keepalives_idle', '10', false) IS NOT NULL
                        AND set_config('tcp_keepalives_interval', '5', false) IS NOT NULL
                        AND set_config('tcp_keepalives_count', '3', false) IS NOT NULL
                    """,
                    on: connection
                )
                self.wakeup = wakeup
                await withTaskGroup(of: Void.self) { group in
                    group.addTask {
                        while (try? await Task.sleep(for: .seconds(1))) != nil { wakeup.yield() }
                    }
                    wakeup.yield()
                    for await _ in wakeups { await handleRequests(on: connection) }
                    group.cancelAll()
                }
            } onCancel: {
                connection.close()
            }
        } catch {
            await endSession(connection)
            throw error
        }
        await endSession(connection)
    }

    private func handleRequests(on connection: PostgresConnection) async {
        for (key, slot) in slots where slot.expiration <= .now && !connection.isClosed {
            // Tried again at the next wake-up if it fails.
            if (try? await unlock(key, on: connection)) != nil { forget(key) }
        }
        while !connection.isClosed, !requests.isEmpty {
            let request = requests.removeFirst()
            currentToken = request.token
            defer { currentToken = nil }
            do {
                request.reply.yield(.success(try await handle(request, on: connection)))
            } catch {
                request.reply.yield(.failure(error))
            }
        }
    }

    /// The connection does not go back to the client with locks or settings.
    private func endSession(_ connection: PostgresConnection) async {
        wakeup = nil
        try? await connection.close()
        for key in slots.keys { forget(key) }
    }

    // MARK: Queries

    private func unlock(_ key: String, on connection: PostgresConnection) async throws -> Bool {
        try await query("SELECT pg_advisory_unlock(hashtextextended(\(prefix + key), 0))", on: connection)
    }

    /// Closes the connection if Postgres does not answer in time: its state is
    /// then unknown.
    private func query(_ query: PostgresQuery, on connection: PostgresConnection) async throws -> Bool {
        try await withThrowingTaskGroup(of: Void.self) { [timeout] group in
            group.addTask {
                try await Task.sleep(for: timeout)
                try await connection.close()
            }
            defer { group.cancelAll() }
            // The client could log the keys.
            let rows = try await connection.query(query, logger: .lockDisabled)
            var result: Bool?
            for try await value in rows.decode(Bool.self) { result = value }
            guard let result else { throw PostgresAdvisoryLockError.noRow }
            return result
        }
    }
}

public enum PostgresAdvisoryLockError: Error, Sendable {
    /// Postgres did not answer in time, or the store does not run.
    case timeout
    /// Postgres did not return anything, which should never happen.
    case noRow
}
#endif
