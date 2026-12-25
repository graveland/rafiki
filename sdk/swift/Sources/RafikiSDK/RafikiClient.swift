// SPDX-License-Identifier: Apache-2.0

import Connect
import Foundation

/// One item of a server stream.
public enum StreamItem<Message: Sendable>: Sendable {
    /// The daemon accepted the stream. `serverTime` is its own clock, to the
    /// second, if it sent one.
    case opened(serverTime: Date?)
    case message(Message)
}

/// A connection to one daemon.
///
/// Nothing here retries. `RafikiClient.follow` is the one thing that re-opens.
public final class RafikiClient: Sendable {
    public let baseURL: URL
    /// The generated clients. Prefer `call`, which turns a failure into a
    /// thrown `RafikiError`.
    public let control: Rafiki_V1_ControlClient
    public let login: Rafiki_V1_LoginClient
    private let transport: HTTPTransport

    /// `baseURL` is `https://host[:port][/prefix]`, or `http://` to a loopback
    /// host. Cleartext to anywhere else would send the token in the open, so
    /// it is refused.
    public init(baseURL: URL, token: String?, unaryTimeout: TimeInterval = 30) throws {
        guard let host = baseURL.host(), !host.isEmpty, baseURL.query() == nil,
            baseURL.fragment() == nil, baseURL.user() == nil
        else {
            throw RafikiError(.invalidURL, message: "\(baseURL) is not a server address")
        }
        let loopback = ["127.0.0.1", "::1", "localhost"].contains(host)
        guard baseURL.scheme == "https" || (baseURL.scheme == "http" && loopback) else {
            throw RafikiError(
                .invalidURL, message: "\(baseURL) must use https, or http to this machine")
        }
        self.baseURL = baseURL
        let token = token.flatMap { $0.isEmpty ? nil : $0 }
        transport = HTTPTransport(unaryTimeout: unaryTimeout)
        let client = ProtocolClient(
            httpClient: transport,
            config: ProtocolClientConfig(
                host: baseURL.absoluteString, networkProtocol: .connect, codec: ProtoCodec(),
                interceptors: [InterceptorFactory { _ in ProtocolInterceptor(token: token) }]))
        control = Rafiki_V1_ControlClient(client: client)
        login = Rafiki_V1_LoginClient(client: client)
    }

    /// Cancels every open call and stream. The client is unusable afterwards.
    public func shutdown() { transport.invalidate() }

    /// Makes one unary Control call:
    /// `try await client.call { await $0.getChild(request: request) }`.
    public func call<Output>(
        _ rpc: (Rafiki_V1_ControlClient) async -> ResponseMessage<Output>
    ) async throws -> Output {
        try Self.unwrap(await rpc(control))
    }

    /// Makes one Login call. Login needs no credential.
    public func callLogin<Output>(
        _ rpc: (Rafiki_V1_LoginClient) async -> ResponseMessage<Output>
    ) async throws -> Output {
        try Self.unwrap(await rpc(login))
    }

    static func unwrap<Output>(_ response: ResponseMessage<Output>) throws -> Output {
        switch response.result {
        case .success(let message): return message
        case .failure(let error):
            if error.code == .canceled { throw CancellationError() }
            throw RafikiError(error)
        }
    }

    /// Opens one server stream. It ends by throwing `RafikiError`: `.idle`
    /// after `idle` with nothing received, `.unavailable` when the connection
    /// drops. A stream the daemon closes deliberately finishes without an
    /// error. Ending the iteration cancels the request.
    public func stream<Input: Sendable, Output>(
        _ request: Input, idle: Duration,
        open: (Rafiki_V1_ControlClient) -> any ServerOnlyAsyncStreamInterface<Input, Output>
    ) -> AsyncThrowingStream<StreamItem<Output>, Error> {
        let source = open(control)
        let results = source.results()
        return AsyncThrowingStream { continuation in
            let activity = Activity()
            let reader = Task {
                do { try source.send(request) } catch {
                    continuation.finish(throwing: error)
                    return
                }
                for await result in results {
                    activity.touch()
                    switch result {
                    case .headers(let headers):
                        continuation.yield(.opened(serverTime: headers["date"]?.first.flatMap(httpDate)))
                    case .message(let message):
                        continuation.yield(.message(message))
                    case .complete(let code, let error, _):
                        if code == .ok {
                            continuation.finish()
                        } else {
                            let error =
                                error as? ConnectError
                                ?? ConnectError(code: code, message: error?.localizedDescription)
                            continuation.finish(throwing: RafikiError(error))
                        }
                    }
                }
            }
            // The continuous clock keeps counting while the device sleeps, so
            // a stream that died during suspension is re-opened on waking.
            let watchdog = Task {
                while !Task.isCancelled {
                    let deadline = activity.last.advanced(by: idle)
                    if deadline <= .now {
                        continuation.finish(throwing: RafikiError(.idle, message: "stream idle"))
                        return
                    }
                    try? await Task.sleep(until: deadline, clock: .continuous)
                }
            }
            continuation.onTermination = { _ in
                watchdog.cancel()
                reader.cancel()
                // connect-swift only closes the send side when its reader
                // goes away, which leaves the request open.
                source.cancel()
            }
        }
    }
}

private final class Activity: @unchecked Sendable {
    private let lock = NSLock()
    private var at = ContinuousClock.now
    var last: ContinuousClock.Instant { lock.withLock { at } }
    func touch() { lock.withLock { at = .now } }
}

/// Parses an HTTP `Date` header (IMF-fixdate).
func httpDate(_ text: String) -> Date? {
    let formatter = DateFormatter()
    formatter.locale = Locale(identifier: "en_US_POSIX")
    formatter.timeZone = TimeZone(identifier: "GMT")
    formatter.dateFormat = "EEE, dd MMM yyyy HH:mm:ss 'GMT'"
    return formatter.date(from: text)
}
