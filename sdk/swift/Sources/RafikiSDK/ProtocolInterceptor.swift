// SPDX-License-Identifier: Apache-2.0

import Connect
import Foundation

/// Adds the credential and the protocol epoch to every request, and refuses a
/// response from a daemon on another epoch. It is the only place either
/// happens.
final class ProtocolInterceptor: UnaryInterceptor, StreamInterceptor, @unchecked Sendable {
    private let token: String?
    init(token: String?) { self.token = token }

    private func stamped(_ headers: Headers) -> Headers {
        var headers = headers
        headers[RafikiProtocol.header.lowercased()] = [String(RafikiProtocol.epoch)]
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
        // which says nothing about the daemon's epoch.
        guard response.tracingInfo != nil,
            let refusal = Self.refusal(response.headers, ok: response.code == .ok)
        else { return proceed(response) }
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
        if case .headers(let headers) = result, let refusal = Self.refusal(headers, ok: true) {
            return proceed(.complete(code: refusal.code, error: refusal, trailers: nil))
        }
        proceed(result)
    }

    /// A present but different epoch is always a mismatch. An absent one is a
    /// mismatch only on success: a proxy's own 502 has no epoch either, and
    /// must stay retryable.
    static func refusal(_ headers: Headers, ok: Bool) -> ConnectError? {
        let peer = headers[RafikiProtocol.header.lowercased()]?.first
        if peer == String(RafikiProtocol.epoch) { return nil }
        if peer == nil && !ok { return nil }
        return ConnectError(
            code: .failedPrecondition, message: "protocol mismatch",
            exception: EpochMismatch(daemon: peer.flatMap { Int($0) }), metadata: headers)
    }
}

/// Carried as a `ConnectError`'s exception until `RafikiError` reads it.
struct EpochMismatch: Error { let daemon: Int? }
