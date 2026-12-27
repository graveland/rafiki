// SPDX-License-Identifier: Apache-2.0

import Foundation
import Network
import SwiftProtobuf

@testable import RafikiSDK

/// A loopback HTTP server that answers each request from a closure. Every
/// response is `Connection: close` with no length, so ending the body and
/// closing the connection are the same thing.
final class StubServer: @unchecked Sendable {
    struct Request: Sendable {
        let method: String  // the RPC name, the path's last component
        let headers: [String: String]  // names lowercased
        let body: Data
        /// Decodes a unary body, or a stream's single enveloped message.
        func message<M: Message>(_: M.Type = M.self) throws -> M {
            let streaming = headers["content-type"]?.hasPrefix("application/connect+") == true
            return try M(serializedBytes: streaming ? body.dropFirst(5) : body)
        }
    }

    enum Tail: Sendable {
        case end  // an end-of-stream envelope, then close
        case eof  // close with no end-of-stream envelope
        case silent  // keep the connection open, say nothing more
    }

    struct Answer: Sendable {
        var status = 200
        var headers: [String: String] = [
            "Rafiki-Protocol": String(RafikiProtocol.epoch),
            "Rafiki-Api-Level": String(RafikiProtocol.apiLevel),
            "Date": "Thu, 24 Dec 2026 12:00:00 GMT",
        ]
        var body = Data()
        var close = true

        static func unary<M: Message>(_ message: M) throws -> Answer {
            var answer = Answer()
            answer.headers["Content-Type"] = "application/proto"
            answer.body = try message.serializedData()
            return answer
        }

        static func stream<M: Message>(_ messages: [M], _ tail: Tail) throws -> Answer {
            var answer = Answer()
            answer.headers["Content-Type"] = "application/connect+proto"
            for message in messages { answer.body += envelope(0, try message.serializedData()) }
            if tail == .end { answer.body += envelope(2, Data("{}".utf8)) }
            answer.close = tail != .silent
            return answer
        }

        /// A Connect error body, with an optional `google.rpc.ErrorInfo` reason.
        static func error(_ status: Int, code: String, reason: String? = nil) throws -> Answer {
            var answer = Answer(status: status)
            answer.headers["Content-Type"] = "application/json"
            var object: [String: Any] = ["code": code, "message": code]
            if let reason {
                let info = Google_Rpc_ErrorInfo.with { $0.reason = reason }
                object["details"] = [
                    [
                        "type": "google.rpc.ErrorInfo",
                        "value": try info.serializedData().base64EncodedString(),
                    ]
                ]
            }
            answer.body = try JSONSerialization.data(withJSONObject: object)
            return answer
        }

        /// A proxy's own error page: HTML, and no epoch header.
        static func proxyError(_ status: Int) -> Answer {
            Answer(
                status: status, headers: ["Content-Type": "text/html"], body: Data("<html>".utf8))
        }

        static func envelope(_ flags: UInt8, _ body: Data) -> Data {
            var length = UInt32(body.count).bigEndian
            return Data([flags]) + Data(bytes: &length, count: 4) + body
        }
    }

    private let listener: NWListener
    private let queue = DispatchQueue(label: "stub")
    private let handler: @Sendable (Request) throws -> Answer
    private let lock = NSLock()
    private var seen: [Request] = []
    private var closedByPeer = 0

    var requests: [Request] { lock.withLock { seen } }
    /// Connections the client closed while the server was holding them open.
    var abandoned: Int { lock.withLock { closedByPeer } }

    init(_ handler: @escaping @Sendable (Request) throws -> Answer) async throws {
        self.handler = handler
        let parameters = NWParameters.tcp
        parameters.requiredLocalEndpoint = .hostPort(host: "127.0.0.1", port: .any)
        listener = try NWListener(using: parameters)
        listener.newConnectionHandler = { [weak self] in self?.accept($0) }
        await withCheckedContinuation { (ready: CheckedContinuation<Void, Never>) in
            listener.stateUpdateHandler = { [listener] state in
                if case .ready = state {
                    listener.stateUpdateHandler = nil
                    ready.resume()
                }
            }
            listener.start(queue: queue)
        }
    }

    deinit { listener.cancel() }

    var url: URL { URL(string: "http://127.0.0.1:\(listener.port!.rawValue)")! }

    private func accept(_ connection: NWConnection) {
        connection.start(queue: queue)
        read(connection, Data())
    }

    private func read(_ connection: NWConnection, _ buffer: Data) {
        connection.receive(minimumIncompleteLength: 1, maximumLength: 1 << 20) { data, _, done, error in
            let buffer = buffer + (data ?? Data())
            if let request = Self.parse(buffer) {
                self.lock.withLock { self.seen.append(request) }
                self.answer(connection, request)
            } else if !done && error == nil {
                self.read(connection, buffer)
            }
        }
    }

    private static func parse(_ buffer: Data) -> Request? {
        guard let end = buffer.range(of: Data("\r\n\r\n".utf8)),
            let head = String(data: buffer[..<end.lowerBound], encoding: .utf8)
        else { return nil }
        let lines = head.components(separatedBy: "\r\n")
        var headers: [String: String] = [:]
        for line in lines.dropFirst() {
            guard let colon = line.firstIndex(of: ":") else { continue }
            headers[line[..<colon].lowercased()] =
                line[line.index(after: colon)...].trimmingCharacters(in: .whitespaces)
        }
        let body = Data(buffer[end.upperBound...])
        guard body.count >= Int(headers["content-length"] ?? "0")! else { return nil }
        let path = lines[0].split(separator: " ")[1]
        return Request(method: String(path.split(separator: "/").last ?? ""), headers: headers, body: body)
    }

    private func answer(_ connection: NWConnection, _ request: Request) {
        let answer = (try? handler(request)) ?? .proxyError(500)
        var head = "HTTP/1.1 \(answer.status) Stub\r\nConnection: close\r\n"
        for (name, value) in answer.headers { head += "\(name): \(value)\r\n" }
        connection.send(
            content: Data((head + "\r\n").utf8) + answer.body,
            // Only the final message half-closes the connection, which is what
            // ends a body that has no length.
            contentContext: answer.close ? .finalMessage : .defaultMessage,
            isComplete: answer.close,
            completion: .contentProcessed { _ in })
        guard !answer.close else { return }
        connection.receive(minimumIncompleteLength: 1, maximumLength: 1) { _, _, _, _ in
            self.lock.withLock { self.closedByPeer += 1 }
            connection.cancel()
        }
    }
}

/// Polls until `condition` holds; false after `timeout`.
func eventually(_ timeout: Duration = .seconds(5), _ condition: () -> Bool) async -> Bool {
    let deadline = ContinuousClock.now + timeout
    while ContinuousClock.now < deadline {
        if condition() { return true }
        try? await Task.sleep(for: .milliseconds(10))
    }
    return condition()
}
