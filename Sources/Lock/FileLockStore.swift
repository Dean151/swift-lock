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

/// Locks files with `flock`, for the processes of a single machine.
///
/// The system releases the locks of a process that stops, whatever the reason.
/// Until then, a lock that is not renewed only expires when this store is used
/// again: other processes cannot take it.
///
/// Use a local directory. Network file systems do not all support `flock`.
public actor FileLockStore: LockStore {
    private struct Slot {
        var token: String
        /// The lock lasts as long as this file is open.
        var descriptor: Int32
        var expiration: ContinuousClock.Instant
    }

    private let directory: String
    private var slots: [String: Slot] = [:]

    /// - Parameter directory: Where to create a file per lock. It is created if
    ///   it is missing. Do not put anything else in it.
    public init(directory: String) {
        self.directory = directory
    }

    deinit {
        for slot in slots.values { close(slot.descriptor) }
    }

    public func acquire(_ key: String, token: String, ttl: Duration) throws -> Bool {
        for (key, slot) in slots where slot.expiration <= .now { free(key, slot) }
        guard slots[key] == nil else { return false }
        try FileManager.default.createDirectory(atPath: directory, withIntermediateDirectories: true)
        let path = path(of: key)
        while true {
            // Closed in the programs that this process may start.
            let descriptor = open(path, O_CREAT | O_RDWR | O_CLOEXEC, 0o600)
            guard descriptor >= 0 else { throw FileLockError(code: errno) }
            guard flock(descriptor, LOCK_EX | LOCK_NB) == 0 else {
                let code = errno
                close(descriptor)
                if code == EWOULDBLOCK { return false }
                if code == EINTR { continue }
                throw FileLockError(code: code)
            }
            // The previous owner may have removed the file since it was opened.
            guard isFile(descriptor, at: path) else {
                close(descriptor)
                continue
            }
            slots[key] = Slot(token: token, descriptor: descriptor, expiration: .now + ttl)
            return true
        }
    }

    public func renew(_ key: String, token: String, ttl: Duration) -> Bool {
        // If someone removed the file, others can already lock a new one.
        guard let slot = slots[key], slot.token == token, isFile(slot.descriptor, at: path(of: key)) else {
            return false
        }
        slots[key]?.expiration = .now + ttl
        return true
    }

    public func release(_ key: String, token: String) -> Bool {
        guard let slot = slots[key], slot.token == token else { return false }
        return free(key, slot)
    }

    /// - Returns: Whether the lock was still valid.
    @discardableResult
    private func free(_ key: String, _ slot: Slot) -> Bool {
        let path = path(of: key)
        let isValid = isFile(slot.descriptor, at: path)
        // Removed before it is unlocked, or it could be the file of another.
        if isValid { unlink(path) }
        close(slot.descriptor)
        slots[key] = nil
        return isValid
    }

    private func isFile(_ descriptor: Int32, at path: String) -> Bool {
        var opened = stat()
        var current = stat()
        return fstat(descriptor, &opened) == 0 && stat(path, &current) == 0
            && opened.st_ino == current.st_ino && opened.st_dev == current.st_dev
    }

    private func path(of key: String) -> String { "\(directory)/\(Self.fileName(of: key))" }

    /// Escapes what file systems may not support, or not distinguish, such as
    /// uppercase letters.
    static func fileName(of key: String) -> String {
        var name = ""
        for byte in key.utf8 {
            switch byte {
            case UInt8(ascii: "a")...UInt8(ascii: "z"), UInt8(ascii: "0")...UInt8(ascii: "9"),
                UInt8(ascii: "-"), UInt8(ascii: "_"):
                name.unicodeScalars.append(Unicode.Scalar(byte))
            default:
                name += "%" + (byte < 16 ? "0" : "") + String(byte, radix: 16)
            }
        }
        // Names are limited to 255 bytes. Two long keys with the same hash would
        // only be locked together.
        if name.utf8.count > 200 {
            let hash = key.utf8.reduce(0xcbf2_9ce4_8422_2325 as UInt64) { ($0 ^ UInt64($1)) &* 0x100_0000_01b3 }
            name = name.prefix(180) + "+" + String(hash, radix: 16)
        }
        return name + ".lock"
    }
}

/// The system refused to open or lock a file.
public struct FileLockError: Error, Sendable {
    /// The `errno` of the system.
    public let code: Int32
}

extension LockStore where Self == FileLockStore {
    /// Locks files with `flock`, for the processes of a single machine.
    ///
    /// - Parameter directory: Where to create a file per lock.
    public static func files(in directory: String) -> FileLockStore {
        FileLockStore(directory: directory)
    }
}
