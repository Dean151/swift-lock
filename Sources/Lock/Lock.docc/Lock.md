# ``Lock``

Make sure that only one instance runs a job, or edits a record, at a time.

## Overview

A ``LockFactory`` gets the lock of a key, renews it while a closure runs, and always releases it. If the lock is lost, the closure is cancelled.

```swift
import Lock

let locks = LockFactory(store: .memory)

try await locks.withLock("invoice:\(invoiceID)", ttl: .seconds(30)) {
    try await generateInvoice(invoiceID)
}
```

``InMemoryLockStore`` is for a single process, and ``FileLockStore`` for those of a single machine. The `LockValkey` and `LockPostgres` products of the package are for several machines.

## What a lock does not guarantee

A lock avoids doing the same work twice. It cannot make it impossible, because the closure can keep running for a moment after its lock has expired:

- The process can be paused, by the system or a virtual machine, for longer than the TTL. It does not know it until it resumes.
- A request that was already sent, for example to a database, can arrive after the expiration.
- A closure that ignores the cancellation of its task is not stopped.

The store can also forget a lock, for example when a replica replaces a server before it knew the lock.

When doing it twice would be harmful, let the database refuse the second one too, with a unique constraint or a version number that each update checks.

## Topics

### Locking

- ``LockFactory``
- ``HeldLock``
- ``LockError``

### Storing

- ``InMemoryLockStore``
- ``FileLockStore``
- ``FileLockError``
- ``LockStore``
