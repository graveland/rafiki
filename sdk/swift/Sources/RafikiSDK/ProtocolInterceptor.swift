// SPDX-License-Identifier: Apache-2.0

import Connect
import Foundation

/// The daemon's API level from the latest response, or nil before one. Shared
/// between `RafikiClient` and its interceptor so a caller can read it while
/// calls and streams run concurrently.
final class APILevelBox: @unchecked Sendable {
    private let lock = NSLock()
    private var level: Int?

    var value: Int? { lock.withLock { level } }

    func record(_ level: Int) { lock.withLock { self.level = level } }
}

/// Adds the credential, the protocol epoch and the client API level to every
/// request, records the daemon's API level, and refuses a response from a
/// daemon on another epoch or below the minimum API level. It is the only
/// place any of those happens.
final class ProtocolInterceptor: UnaryInterceptor, StreamInterceptor, @unchecked Sendable {
    private let token: String?
    private let levels: APILevelBox

    init(token: String?, levels: APILevelBox) {
        self.token = token
        self.levels = levels
    }

    private func stamped(_ headers: Headers) -> Headers {
        var headers = headers
        headers[RafikiProtocol.header.lowercased()] = [String(RafikiProtocol.epoch)]
        headers[RafikiProtocol.apiLevelHeader.lowercased()] = [String(RafikiProtocol.apiLevel)]
        if let token { headers["authorization"] = ["Bearer \(token)"] }
        return headers
    }

    func handleUnaryRawRequest(
        _ request: HTTPRequest<Data?>,
        proceed: @escaping @Sendable (Result<HTTPRequest<Data?>, ConnectError>) -> Void
    ) {
        proceed(
            .success(
                HTTPRequest(
                    url: request.url, headers: stamped(request.headers), message: request.message,
                    method: request.method, trailers: request.trailers,
                    idempotencyLevel: request.idempotencyLevel)))
    }

    func handleUnaryRawResponse(
        _ response: HTTPResponse, proceed: @escaping @Sendable (HTTPResponse) -> Void
    ) {
        // No tracing info means no HTTP response at all: a transport failure,
        // which says nothing about the daemon's versions.
        guard response.tracingInfo != nil else { return proceed(response) }
        let ok = response.code == .ok
        if let level = Self.daemonLevel(response.headers, ok: ok) {
            levels.record(level)
        }
        guard let refusal = Self.refusal(response.headers, ok: ok) else {
            return proceed(response)
        }
        proceed(
            HTTPResponse(
                code: refusal.code, headers: response.headers, message: nil,
                trailers: response.trailers, error: refusal, tracingInfo: response.tracingInfo))
    }

    func handleStreamStart(
        _ request: HTTPRequest<Void>,
        proceed: @escaping @Sendable (Result<HTTPRequest<Void>, ConnectError>) -> Void
    ) {
        proceed(
            .success(
                HTTPRequest(
                    url: request.url, headers: stamped(request.headers), message: (),
                    method: request.method, trailers: request.trailers,
                    idempotencyLevel: request.idempotencyLevel)))
    }

    func handleStreamRawResult(
        _ result: StreamResult<Data>, proceed: @escaping @Sendable (StreamResult<Data>) -> Void
    ) {
        if case .headers(let headers) = result {
            levels.record(Self.apiLevel(headers).level)
            if let refusal = Self.refusal(headers, ok: true) {
                return proceed(.complete(code: refusal.code, error: refusal, trailers: nil))
            }
        }
        proceed(result)
    }

    /// The daemon's level for a response that carried an HTTP response: the
    /// parsed header, or the base level when it was absent on a success. A
    /// non-ok response with no header came from a proxy, not the daemon, and
    /// records nothing.
    static func daemonLevel(_ headers: Headers, ok: Bool) -> Int? {
        let (level, present) = apiLevel(headers)
        if !present && !ok { return nil }
        return level
    }

    /// A response's Rafiki-Api-Level header as (level, present). No header is
    /// the base level and not present. Exactly one value must be a positive
    /// decimal integer up to 2^31-1 and parses to itself; anything else
    /// (including more than one value) is 0, below every minimum.
    static func apiLevel(_ headers: Headers) -> (level: Int, present: Bool) {
        guard let values = headers[RafikiProtocol.apiLevelHeader.lowercased()] else {
            return (RafikiProtocol.baseAPILevel, false)
        }
        guard values.count == 1 else { return (0, true) }
        return (parseAPILevel(values[0]), true)
    }

    static func parseAPILevel(_ raw: String) -> Int {
        guard !raw.isEmpty,
            raw.utf8.allSatisfy({ $0 >= 48 && $0 <= 57 }),
            let level = Int(raw),
            level > 0,
            level <= Int(Int32.max)
        else { return 0 }
        return level
    }

    /// A present but different epoch is always a mismatch. An absent one is a
    /// mismatch only on success: a proxy's own 502 has no epoch either, and
    /// must stay retryable. The same rule covers the API level: a present
    /// level below the minimum is a refusal, while an absent one on a non-ok
    /// response came from a proxy.
    static func refusal(_ headers: Headers, ok: Bool) -> ConnectError? {
        let peer = headers[RafikiProtocol.header.lowercased()]?.first
        if peer != String(RafikiProtocol.epoch) {
            if peer == nil && !ok { return nil }
            return ConnectError(
                code: .failedPrecondition, message: "protocol mismatch",
                exception: EpochMismatch(daemon: peer.flatMap { Int($0) }), metadata: headers)
        }
        let (level, present) = apiLevel(headers)
        if level < RafikiProtocol.minDaemonLevel {
            if !present && !ok { return nil }
            return ConnectError(
                code: .failedPrecondition,
                message:
                    "daemon speaks rafiki API level \(level); this client requires at least \(RafikiProtocol.minDaemonLevel); upgrade the daemon",
                exception: APILevelMismatch(daemon: level), metadata: headers)
        }
        return nil
    }
}

/// Carried as a `ConnectError`'s exception until `RafikiError` reads it.
struct EpochMismatch: Error { let daemon: Int? }

/// Carried as a `ConnectError`'s exception until `RafikiError` reads it. The
/// daemon's level is always known: an absent header is the base level.
struct APILevelMismatch: Error { let daemon: Int }
