// SPDX-License-Identifier: Apache-2.0

import Connect
import Foundation

/// The HTTP client under every rafiki call.
///
/// It replaces connect-swift's `URLSessionHTTPClient` for three reasons: that
/// one delivers and decodes every response on the main queue, it leaves a
/// server stream's request open when the reader goes away, and it sends the
/// request body through a bound stream pair, which a server stream does not
/// need because its request is a single message.
///
/// Client and bidirectional streaming are not supported: rafiki's control
/// plane has neither.
final class HTTPTransport: NSObject, HTTPClientInterface, @unchecked Sendable {
    /// A stream's only deadline is the idle window its reader applies. This
    /// value just has to be longer than any such window.
    static let streamRequestTimeout: TimeInterval = 24 * 60 * 60

    private let lock = NSLock()
    private var streams: [Int: StreamEntry] = [:]
    private var invalidated = false
    private let unaryTimeout: TimeInterval
    private var session: URLSession!

    private static let activityKey = "rafiki.stream.activity"

    init(unaryTimeout: TimeInterval, configuration: URLSessionConfiguration = .ephemeral) {
        self.unaryTimeout = unaryTimeout
        super.init()
        let queue = OperationQueue()
        queue.name = "rafiki.http"
        queue.maxConcurrentOperationCount = 1
        // Every open stream holds one HTTP/1.1 connection, and the default of
        // six per host would leave unary calls waiting behind them.
        configuration.httpMaximumConnectionsPerHost = 32
        configuration.timeoutIntervalForResource = 7 * 24 * 60 * 60
        configuration.waitsForConnectivity = false
        configuration.urlCache = nil
        configuration.httpCookieStorage = nil
        session = URLSession(
            configuration: configuration, delegate: Delegate(self), delegateQueue: queue)
    }

    /// Cancels every request and releases the session. Later calls and streams
    /// answer with a canceled error instead of touching the invalidated
    /// session.
    func invalidate() {
        let session = lock.withLock { () -> URLSession? in
            if invalidated { return nil }
            invalidated = true
            return self.session
        }
        session?.invalidateAndCancel()
    }

    deinit { session.invalidateAndCancel() }

    /// Runs `body` with `touch` attached to the stream created on this thread
    /// during the call. connect-swift creates its HTTP stream synchronously
    /// while a stream opens, so the next stream created here is the one being
    /// opened.
    func attachingActivity<T>(_ touch: @escaping @Sendable () -> Void, _ body: () -> T) -> T {
        let box = StreamActivityBox(touch)
        let dictionary = Thread.current.threadDictionary
        let previous = dictionary[Self.activityKey]
        dictionary[Self.activityKey] = box
        defer {
            if let previous {
                dictionary[Self.activityKey] = previous
            } else {
                dictionary.removeObject(forKey: Self.activityKey)
            }
        }
        return body()
    }

    @discardableResult
    func unary(
        request: HTTPRequest<Data?>,
        onMetrics: @escaping @Sendable (HTTPMetrics) -> Void,
        onResponse: @escaping @Sendable (HTTPResponse) -> Void
    ) -> Cancelable {
        let prepared = urlRequest(request, body: request.message, timeout: unaryTimeout)
        let task = lock.withLock { () -> URLSessionDataTask? in
            guard !invalidated else { return nil }
            return session.dataTask(with: prepared) { data, response, error in
                if let error {
                    let mapped = Self.connectError(error, streaming: false)
                    onResponse(
                        HTTPResponse(
                            code: mapped.code, headers: [:], message: nil, trailers: [:],
                            error: mapped, tracingInfo: nil))
                    return
                }
                guard let response = response as? HTTPURLResponse else {
                    let failure = ConnectError(code: .unknown, message: "not an HTTP response")
                    onResponse(
                        HTTPResponse(
                            code: .unknown, headers: [:], message: nil, trailers: [:],
                            error: failure, tracingInfo: nil))
                    return
                }
                onResponse(
                    HTTPResponse(
                        code: Code.fromHTTPStatus(response.statusCode),
                        headers: Self.headers(response), message: data, trailers: [:], error: nil,
                        tracingInfo: .init(httpStatus: response.statusCode)))
            }
        }
        guard let task else {
            onResponse(
                HTTPResponse(
                    code: .canceled, headers: [:], message: nil, trailers: [:],
                    error: ConnectError(code: .canceled, message: "the client was shut down"),
                    tracingInfo: nil))
            return Cancelable {}
        }
        task.resume()
        return Cancelable { task.cancel() }
    }

    func stream(
        request: HTTPRequest<Data?>, responseCallbacks: ResponseCallbacks
    ) -> RequestCallbacks<Data> {
        let pending = PendingStream(callbacks: responseCallbacks)
        let touch = (Thread.current.threadDictionary[Self.activityKey] as? StreamActivityBox)?.take()
        return RequestCallbacks(
            cancel: { pending.cancel() },
            sendData: { pending.append($0) },
            sendClose: { [weak self] in
                guard let self, let body = pending.takeBody() else { return }
                let prepared = self.urlRequest(
                    request, body: body, timeout: Self.streamRequestTimeout)
                let task = self.lock.withLock { () -> URLSessionDataTask? in
                    guard !self.invalidated else { return nil }
                    let task = self.session.dataTask(with: prepared)
                    self.streams[task.taskIdentifier] = StreamEntry(
                        callbacks: responseCallbacks, touch: touch)
                    return task
                }
                guard let task else {
                    responseCallbacks.receiveClose(
                        .canceled, [:],
                        ConnectError(code: .canceled, message: "the client was shut down"))
                    return
                }
                pending.start(task)
            })
    }

    private func urlRequest(
        _ request: HTTPRequest<Data?>, body: Data?, timeout: TimeInterval
    ) -> URLRequest {
        var out = URLRequest(url: request.url)
        out.httpMethod = request.method.rawValue
        out.httpBody = body
        out.timeoutInterval = timeout
        for (name, values) in request.headers {
            out.setValue(values.joined(separator: ","), forHTTPHeaderField: name)
        }
        return out
    }

    fileprivate func received(_ response: URLResponse, task: Int) {
        guard let entry = lock.withLock({ streams[task] }),
            let response = response as? HTTPURLResponse
        else { return }
        entry.touch?()
        let headers = Self.headers(response)
        guard response.statusCode != 200 else {
            return entry.callbacks.receiveResponseHeaders(headers)
        }
        // The headers are not passed on: connect-swift would report a proxy's
        // HTML 502 as an unexpected content type with the code `unknown`,
        // hiding that the daemon is only restarting.
        lock.withLock { _ = streams.removeValue(forKey: task) }
        let code = Code.fromHTTPStatus(response.statusCode)
        entry.callbacks.receiveClose(
            code, [:],
            ConnectError(
                code: code, message: "HTTP \(response.statusCode)", metadata: headers))
    }

    fileprivate func received(_ data: Data, task: Int) {
        let entry = lock.withLock { streams[task] }
        entry?.touch?()
        entry?.callbacks.receiveResponseData(data)
    }

    fileprivate func completed(_ error: Error?, task: Int) {
        guard let entry = lock.withLock({ streams.removeValue(forKey: task) }) else { return }
        if let error {
            let mapped = Self.connectError(error, streaming: true)
            entry.callbacks.receiveClose(mapped.code, [:], mapped)
        } else {
            // A finished Connect stream ends with an end-of-stream envelope,
            // which has already completed the reader. Reaching this first
            // means the body was cut short.
            entry.callbacks.receiveClose(
                .unavailable, [:],
                ConnectError(
                    code: .unavailable,
                    message: "stream closed without an end-of-stream message"))
        }
    }

    static func headers(_ response: HTTPURLResponse) -> Headers {
        var out = Headers()
        for (name, value) in response.allHeaderFields {
            guard let name = name as? String, let value = value as? String else { continue }
            let key = name.lowercased()
            // An HTTP date contains a comma that separates nothing.
            out[key] =
                key == "date"
                ? [value]
                : value.split(separator: ",").map {
                    $0.trimmingCharacters(in: .whitespaces)
                }
        }
        return out
    }

    /// Certificate and policy failures do not go away on retry. Every other
    /// transport failure might.
    static func connectError(_ error: Error, streaming: Bool) -> ConnectError {
        let code: Code
        switch (error as? URLError)?.code {
        case .cancelled: code = .canceled
        case .timedOut: code = streaming ? .unavailable : .deadlineExceeded
        case .serverCertificateHasBadDate, .serverCertificateUntrusted,
            .serverCertificateHasUnknownRoot, .serverCertificateNotYetValid,
            .clientCertificateRejected, .clientCertificateRequired,
            .appTransportSecurityRequiresSecureConnection, .badURL, .unsupportedURL:
            code = .unknown
        default: code = .unavailable
        }
        return ConnectError(code: code, message: error.localizedDescription, exception: error)
    }
}

/// One open server stream's response callbacks and idle-clock touch.
private struct StreamEntry: Sendable {
    let callbacks: ResponseCallbacks
    let touch: (@Sendable () -> Void)?
}

/// Holds the activity touch for the stream connect-swift creates during an
/// `open` call on this thread.
private final class StreamActivityBox: NSObject, @unchecked Sendable {
    private let lock = NSLock()
    private var touch: (@Sendable () -> Void)?

    init(_ touch: @escaping @Sendable () -> Void) {
        self.touch = touch
        super.init()
    }

    func take() -> (@Sendable () -> Void)? {
        lock.withLock {
            let taken = touch
            touch = nil
            return taken
        }
    }
}

/// A server stream before and after its one request message is complete.
private final class PendingStream: @unchecked Sendable {
    private let lock = NSLock()
    private let callbacks: ResponseCallbacks
    private var body = Data()
    private var sent = false
    private var cancelled = false
    private var task: URLSessionDataTask?

    init(callbacks: ResponseCallbacks) { self.callbacks = callbacks }

    func append(_ data: Data) { lock.withLock { body.append(data) } }

    /// The body the first time it is asked for; nil after that or once
    /// cancelled, because the reader's end also closes the send side.
    func takeBody() -> Data? {
        lock.withLock {
            if sent || cancelled { return nil }
            sent = true
            return body
        }
    }

    func start(_ task: URLSessionDataTask) {
        let cancelled = lock.withLock {
            self.task = task
            return self.cancelled
        }
        task.resume()
        if cancelled { task.cancel() }
    }

    /// Cancels the stream. Before a task exists, the cancel is reported to the
    /// response callbacks on a fresh task, so a caller whose own task is
    /// cancelled still delivers the close.
    func cancel() {
        let outcome: (task: URLSessionDataTask?, deliver: Bool) = lock.withLock {
            if self.cancelled { return (self.task, false) }
            self.cancelled = true
            if self.task == nil && !self.sent { return (nil, true) }
            return (self.task, false)
        }
        if outcome.deliver {
            let callbacks = self.callbacks
            Task.detached {
                callbacks.receiveClose(
                    .canceled, [:],
                    ConnectError(code: .canceled, message: "the stream was cancelled"))
            }
        }
        outcome.task?.cancel()
    }
}

/// URLSession retains its delegate until invalidated, so the delegate must not
/// retain the transport.
private final class Delegate: NSObject, URLSessionDataDelegate, @unchecked Sendable {
    private weak var transport: HTTPTransport?
    init(_ transport: HTTPTransport) { self.transport = transport }

    func urlSession(
        _ session: URLSession, dataTask: URLSessionDataTask, didReceive response: URLResponse,
        completionHandler: @escaping (URLSession.ResponseDisposition) -> Void
    ) {
        transport?.received(response, task: dataTask.taskIdentifier)
        completionHandler(.allow)
    }

    /// The daemon never redirects, and following one would send the token to
    /// whatever host it names.
    func urlSession(
        _ session: URLSession, task: URLSessionTask,
        willPerformHTTPRedirection response: HTTPURLResponse, newRequest request: URLRequest,
        completionHandler: @escaping (URLRequest?) -> Void
    ) {
        completionHandler(nil)
    }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
        transport?.received(data, task: dataTask.taskIdentifier)
    }

    func urlSession(
        _ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?
    ) {
        transport?.completed(error, task: task.taskIdentifier)
    }
}
