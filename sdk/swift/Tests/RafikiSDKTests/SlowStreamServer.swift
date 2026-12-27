// SPDX-License-Identifier: Apache-2.0

import Foundation
import Network

@testable import RafikiSDK

/// A loopback server that sends a stream's headers and then its response body
/// in timed pieces. Used to drive a slow stream across an idle window.
final class SlowStreamServer: @unchecked Sendable {
    private let listener: NWListener
    private let queue = DispatchQueue(label: "slow-stream-stub")
    private let sendQueue = DispatchQueue(label: "slow-stream-send")
    private let body: Data
    private let pieces: Int
    private let interval: TimeInterval
    private let delay: TimeInterval
    private let lock = NSLock()
    private var seen = 0

    var requests: Int { lock.withLock { seen } }

    init(body: Data, pieces: Int, interval: TimeInterval, delay: TimeInterval = 0) async throws {
        self.body = body
        self.pieces = pieces
        self.interval = interval
        self.delay = delay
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
        connection.receive(minimumIncompleteLength: 1, maximumLength: 1 << 20) {
            [weak self] data, _, done, error in
            guard let self else { return }
            let buffer = buffer + (data ?? Data())
            if Self.requestComplete(buffer) {
                self.lock.withLock { self.seen += 1 }
                self.answer(connection)
            } else if !done && error == nil {
                self.read(connection, buffer)
            }
        }
    }

    private static func requestComplete(_ buffer: Data) -> Bool {
        guard let end = buffer.range(of: Data("\r\n\r\n".utf8)),
            let head = String(data: buffer[..<end.lowerBound], encoding: .utf8)
        else { return false }
        var length = 0
        for line in head.components(separatedBy: "\r\n").dropFirst() {
            guard let colon = line.firstIndex(of: ":") else { continue }
            if line[..<colon].lowercased() == "content-length" {
                let value = line[line.index(after: colon)...].trimmingCharacters(in: .whitespaces)
                length = Int(value) ?? 0
            }
        }
        return buffer.count - end.upperBound >= length
    }

    private func answer(_ connection: NWConnection) {
        let delay = self.delay
        sendQueue.async { [weak self] in
            if delay > 0 { Thread.sleep(forTimeInterval: delay) }
            self?.sendResponse(connection)
        }
    }

    private func sendResponse(_ connection: NWConnection) {
        var head = "HTTP/1.1 200 OK\r\nConnection: close\r\n"
        head += "Content-Type: application/connect+proto\r\n"
        head += "Rafiki-Protocol: \(RafikiProtocol.epoch)\r\n"
        head += "Rafiki-Api-Level: \(RafikiProtocol.apiLevel)\r\n"
        head += "Date: Thu, 24 Dec 2026 12:00:00 GMT\r\n\r\n"
        let pieces = max(1, self.pieces)
        var chunks: [Data] = []
        for index in 0..<pieces {
            let start = body.count * index / pieces
            let end = body.count * (index + 1) / pieces
            chunks.append(body.subdata(in: start..<end))
        }
        let firstDone = DispatchSemaphore(value: 0)
        connection.send(
            content: Data(head.utf8) + chunks[0],
            contentContext: .defaultMessage,
            isComplete: false,
            completion: .contentProcessed { _ in
                withExtendedLifetime(connection) {}
                firstDone.signal()
            })
        _ = firstDone.wait(timeout: .now() + 5)
        for index in 1..<pieces {
            if interval > 0 { Thread.sleep(forTimeInterval: interval) }
            let done = DispatchSemaphore(value: 0)
            connection.send(
                content: chunks[index],
                contentContext: .defaultMessage,
                isComplete: false,
                completion: .contentProcessed { _ in
                    withExtendedLifetime(connection) {}
                    done.signal()
                })
            _ = done.wait(timeout: .now() + 5)
        }
        connection.cancel()
    }
}
