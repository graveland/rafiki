// SPDX-License-Identifier: Apache-2.0

import Connect
import Foundation

/// One item of a server stream.
public enum StreamItem<Message: Sendable>: Sendable {
    /// The daemon accepted the stream. `serverTime` is its own clock, to the
    /// second, if it sent one.
    ///
    /// URLSession delivers response headers only together with the first body
    /// byte, so `.opened` arrives with the first message. A stream that stays
    /// quiet yields no item until the idle error instead.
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
    private let apiLevels: APILevelBox

    /// The daemon's API level from the latest response, or nil before the
    /// first one. Safe to read while calls and streams run.
    public var daemonAPILevel: Int? { apiLevels.value }

    /// `baseURL` is `https://host[:port][/prefix]`, or `http://` to a loopback
    /// host. Cleartext to anywhere else would send the token in the open, so
    /// it is refused.
    public init(baseURL: URL, token: String?, unaryTimeout: TimeInterval = 30) throws {
        guard let host = baseURL.host(), !host.isEmpty, baseURL.query() == nil,
            baseURL.fragment() == nil, baseURL.user() == nil
        else {
            throw RafikiError(
                .invalidURL, message: "\(Self.displayAddress(baseURL)) is not a server address")
        }
        let loopback = ["127.0.0.1", "::1", "localhost"].contains(host)
        guard baseURL.scheme == "https" || (baseURL.scheme == "http" && loopback) else {
            throw RafikiError(
                .invalidURL,
                message: "\(Self.displayAddress(baseURL)) must use https, or http to this machine")
        }
        self.baseURL = baseURL
        let token = token.flatMap { $0.isEmpty ? nil : $0 }
        transport = HTTPTransport(unaryTimeout: unaryTimeout)
        let levels = APILevelBox()
        apiLevels = levels
        let client = ProtocolClient(
            httpClient: transport,
            config: ProtocolClientConfig(
                host: baseURL.absoluteString, networkProtocol: .connect, codec: ProtoCodec(),
                interceptors: [
                    InterceptorFactory { _ in ProtocolInterceptor(token: token, levels: levels) }
                ]))
        control = Rafiki_V1_ControlClient(client: client)
        login = Rafiki_V1_LoginClient(client: client)
    }

    /// The address without credentials, query or fragment, for error messages.
    /// An address with no host has no safe part to show.
    private static func displayAddress(_ url: URL) -> String {
        guard let host = url.host(), !host.isEmpty else { return "the address" }
        var components = URLComponents()
        components.scheme = url.scheme
        components.host = host
        components.port = url.port
        components.path = url.path()
        return components.string ?? "the address"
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
            if error.code == .canceled && Task.isCancelled { throw CancellationError() }
            throw RafikiError(error)
        }
    }

    /// Opens one server stream. It ends by throwing `RafikiError`: `.idle`
    /// after `idle` with nothing received, `.unavailable` when the connection
    /// drops. A stream the daemon closes deliberately finishes without an
    /// error. Releasing the stream cancels the request; a stream kept alive
    /// after the loop keeps the request open and buffers its events.
    ///
    /// `.opened` follows the first message rather than a quiet open: URLSession
    /// delivers response headers only with the first body byte. A stream that
    /// sends nothing yields no `.opened` before its idle error.
    public func stream<Input: Sendable, Output>(
        _ request: Input, idle: Duration,
        open: (Rafiki_V1_ControlClient) -> any ServerOnlyAsyncStreamInterface<Input, Output>
    ) -> AsyncThrowingStream<StreamItem<Output>, Error> {
        let activity = Activity()
        let source = transport.attachingActivity({ activity.touch() }, { open(control) })
        let results = source.results()
        return AsyncThrowingStream { continuation in
            let canceller = TaskCanceller()
            continuation.onTermination = { _ in
                canceller.cancel()
                // connect-swift only closes the send side when its reader
                // goes away, which leaves the request open.
                source.cancel()
            }
            let reader = Task {
                // Keep the client and its transport alive for as long as the
                // stream runs.
                let client = self
                do { try source.send(request) } catch {
                    continuation.finish(throwing: error)
                    withExtendedLifetime(client) {}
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
                withExtendedLifetime(client) {}
            }
            canceller.add(reader)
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
            canceller.add(watchdog)
        }
    }
}

/// Cancels tasks added to it, including a task added after `cancel()`.
final class TaskCanceller: @unchecked Sendable {
    private let lock = NSLock()
    private var cancelled = false
    private var tasks: [Task<Void, Never>] = []

    func add(_ task: Task<Void, Never>) {
        let cancel = lock.withLock { () -> Bool in
            if cancelled { return true }
            tasks.append(task)
            return false
        }
        if cancel { task.cancel() }
    }

    func cancel() {
        let tasks = lock.withLock { () -> [Task<Void, Never>] in
            cancelled = true
            let pending = tasks
            self.tasks = []
            return pending
        }
        for task in tasks { task.cancel() }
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
