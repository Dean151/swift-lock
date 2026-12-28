# swift-lock

[![](https://img.shields.io/endpoint?url=https%3A%2F%2Fswiftpackageindex.com%2Fapi%2Fpackages%2FDean151%2Fswift-lock%2Fbadge%3Ftype%3Dswift-versions)](https://swiftpackageindex.com/Dean151/swift-lock)
[![](https://img.shields.io/endpoint?url=https%3A%2F%2Fswiftpackageindex.com%2Fapi%2Fpackages%2FDean151%2Fswift-lock%2Fbadge%3Ftype%3Dplatforms)](https://swiftpackageindex.com/Dean151/swift-lock)

One instance at a time runs a job or edits a record, across processes and
machines, in Swift.

- **One call**: `withLock` gets the lock, renews it while your code runs, and
  always releases it.
- **Lost locks**: your code is cancelled if its lock is lost.
- **Clear errors**: a busy lock, a lost lock and a failing store are not the same.
- **Memory, files, Valkey or Postgres**: use the server you already have.
- **Any framework, or none**: nothing depends on Vapor or Hummingbird.

## Products

| Product | Contains | Trait |
| --- | --- | --- |
| `Lock` | `LockFactory`, `InMemoryLockStore`, `FileLockStore` | |
| `LockValkey` | `ValkeyLockStore` | `Valkey` |
| `LockPostgres` | `PostgresAdvisoryLockStore` | `Postgres` |

## Requirements

- Swift **6.1** or later (Swift 6 language mode)
- Linux, macOS 14+, iOS 17+, tvOS 17+, visionOS 1+
- `LockValkey` needs Valkey, or Redis 2.6.12 and later, and macOS 15+, iOS 18+,
  tvOS 18+ or visionOS 2+, like valkey-swift
- `LockPostgres` needs Postgres 11 or later

## Installation

```swift
dependencies: [
    .package(
        url: "https://github.com/Dean151/swift-lock.git", from: "0.1.0",
        traits: ["Valkey"]
    ),
],
targets: [
    .target(
        name: "MyServer",
        dependencies: [
            .product(name: "Lock", package: "swift-lock"),
            .product(name: "LockValkey", package: "swift-lock"),
        ]
    ),
]
```

Without their trait, `LockValkey` and `LockPostgres` are empty.

## Usage

```swift
import Lock
import LockValkey

let locks = LockFactory(store: ValkeyLockStore(client: valkey))

try await locks.withLock("invoice:\(invoiceID)", ttl: .seconds(30)) {
    try await generateInvoice(invoiceID)
}
```

- The TTL, 30 seconds by default, is how long the lock survives if the server
  stops. It does not limit your code: the lock is renewed every third of it.
- If the lock is busy, `withLock` throws at once. To wait for it, add
  `waitingUpTo: .seconds(5)`. Those who wait are not served in order.
- The closure runs on the actor of the caller, and can use what is not
  `Sendable`.
- Locks are not reentrant: the closure must not wait for the same key.

**Never put a secret in a key**: stores can keep them as they are.

### Jobs

When all your servers start the same job, one runs it and the others skip it:

```swift
if let lock = try await locks.tryAcquire("nightly-export") {
    try await lock.hold { try await export() }
}
```

`hold` renews the lock and releases it at the end, like `withLock`. Without it,
the lock expires after its TTL, unless you call `renew()` or `release()`.

If the job is short, a server whose clock is late could start it after the end of
the first one. Keep the lock for longer than this difference:

```swift
if let lock = try await locks.tryAcquire("nightly-export", ttl: .minutes(10)) {
    try await export()
    // Not released: it expires by itself.
}
```

## Errors

| `LockError` | Means | You can |
| --- | --- | --- |
| `.busy` | Someone else has the lock | Skip, or try later |
| `.lost` | Your code had the lock, then lost it | Check what was done, and try again |
| `.storeUnavailable` | The store failed, with its error | Try again, or fail |

`tryAcquire` returns `nil` instead of `.busy`. `withLock` also throws the errors
of your closure.

If the store fails while your code runs, the renewal is tried again. A tenth of
the TTL before the lock expires, your code is cancelled, and `withLock` throws
`.lost`.

## What a lock does not guarantee

A lock avoids doing the same work twice. **It cannot make it impossible**:

- **Pauses**: if the process, or its virtual machine, is paused for longer than
  the TTL, someone else gets the lock. Your code only knows it once it resumes,
  and may have time to do something in between.
- **Requests on their way**: what your code already sent can arrive after the
  lock has expired.
- **Cancellation**: it is cooperative. Code that ignores it keeps running.
- **Failover**: Valkey copies its keys to its replicas a little later, so a
  replica that takes over may not know a lock. Postgres does not copy advisory
  locks at all. A Valkey that restarts or evicts keys can forget locks too.

When doing it twice would be harmful, such as charging a customer, let the
database refuse it as well: a unique constraint, or a version number that each
update checks.

If the task that called `withLock` is cancelled, its lock is not renewed anymore.
Your code should stop before the TTL has passed.

## Stores

### Memory

`.memory` is for tests, and servers with a single instance. Tests can control the
time with `InMemoryLockStore(clock:)`.

### Files

```swift
let store = FileLockStore(directory: "/var/lock/my-server")
```

For the processes of a single machine, with `flock`. The system releases the
locks of a process that stops, and a paused process keeps its own. In return, a
lock that is not released only expires for the store that has it: other processes
wait until this one stops, or uses the store again.

### Valkey

```swift
let store = ValkeyLockStore(client: valkey)
```

Takes a `ValkeyClient`, a `ValkeyClusterClient` or a connection. Each lock is a
key with a random token, and scripts make sure that only its owner can renew or
release it. Use the `noeviction` policy, or Valkey can remove locks when its
memory is full.

This uses a single server, or a single node of a cluster. It is not Redlock.

### Postgres

```swift
import LockPostgres

let store = PostgresAdvisoryLockStore(client: postgres)
let services = ServiceGroup(services: [postgres, store], logger: logger)
```

Uses advisory locks, without any table. **The store must run**, in a
`ServiceGroup` or with `run()` in a task group.

- Advisory locks belong to a connection. The store takes one from your client for
  as long as it runs, and uses it for all its locks: count one more in the
  maximum of your pool.
- If this connection closes, all the locks of the store are lost, and your code
  is cancelled at once.
- Postgres does not expire these locks: the store does, up to a second late. If
  the whole machine disappears, Postgres releases them after about 25 seconds,
  whatever the TTL.
- A paused process keeps its locks as long as its connection. Your code is still
  cancelled if the pause was longer than the TTL.
- PgBouncer must be in session mode.

### Your own

Conform a type to `LockStore`.

## Logs and traces

- Pass a `logger` to know when a renewal or a release fails. Nothing is logged by
  default.
- `lock acquire` and `lock hold` are spans of
  [swift-distributed-tracing](https://github.com/apple/swift-distributed-tracing).
- Logs, errors and spans never contain keys.

## Demo

The `LockDemo` target plays two servers that want the same locks, in Valkey then
in Postgres:

```sh
docker run -d --rm -p 6379:6379 valkey/valkey:8-alpine
docker run -d --rm -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17-alpine
swift run --enable-all-traits LockDemo
```

To use other servers, put their settings in a git-ignored `.env` file (see
`Demo/LockDemo/main.swift`).

## Contributions

Issues and PRs welcome. Run every test, servers included, with:

```sh
docker run -d --rm -p 6379:6379 valkey/valkey:8-alpine
docker run -d --rm -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17-alpine
VALKEY_HOST=localhost POSTGRES_HOST=localhost swift test --enable-all-traits
```

Without these variables, the tests of Valkey and Postgres are skipped.

## License

[MIT](LICENSE) © Thomas Durand.
