// SPDX-License-Identifier: Apache-2.0

import Connect
import Foundation
import SwiftProtobuf

/// How `RafikiClient.follow` waits and retries.
///
/// `idle`, `initialBackoff` and `maxBackoff` must be greater than zero. A
/// nonpositive value ends the follow stream with `.other(.invalidArgument)`.
public struct FollowPolicy: Sendable {
    /// The idle window of each open. A stream quiet for this long is re-opened
    /// at once, without an `interrupted` item. Must be greater than zero.
    public var idle: Duration = .seconds(30)
    /// The first retry's delay after an interruption; each consecutive one
    /// doubles it, up to `maxBackoff`, with +/- 20% jitter. Must be greater
    /// than zero.
    public var initialBackoff: Duration = .milliseconds(500)
    /// The cap on the retry delay. Must be greater than zero.
    public var maxBackoff: Duration = .seconds(30)
    /// Consecutive failures allowed before giving up. nil retries forever. An
    /// event received resets the count.
    public var maxRetries: Int? = nil

    public init() {}
}

extension FollowPolicy {
    /// The first setting that is not greater than zero, if any.
    func invalidSetting() -> RafikiError? {
        if idle <= .zero {
            return RafikiError(
                .other(.invalidArgument), message: "FollowPolicy.idle must be greater than zero")
        }
        if initialBackoff <= .zero {
            return RafikiError(
                .other(.invalidArgument),
                message: "FollowPolicy.initialBackoff must be greater than zero")
        }
        if maxBackoff <= .zero {
            return RafikiError(
                .other(.invalidArgument),
                message: "FollowPolicy.maxBackoff must be greater than zero")
        }
        return nil
    }
}

/// One item of a followed stream.
public enum Followed: Sendable {
    /// An event, in the order the daemon sent it.
    case event(Rafiki_V1_Event)
    /// The stream broke and will re-open after `retryIn`. Only retained
    /// durable events can be replayed. `attempt` counts consecutive
    /// interruptions since the last event.
    case interrupted(attempt: Int, cause: RafikiError, retryIn: Duration)
}

extension RafikiClient {
    /// Follow `request`'s events, re-opening the stream across idle windows,
    /// dropped connections and daemon restarts.
    ///
    /// `request.cursor` seeds the first open; leave it unset to start live. A
    /// live `child` subject first reads the child's `latestOrdinal` and opens
    /// from there because a child subject the cursor does not name replays
    /// from its oldest retained event. Any other subject makes one `ListRoutes`
    /// call before its first open to take a replay floor from the response's
    /// `Date` header; the first open carries no cursor, and every re-open
    /// carries that floor plus the ordinals yielded so far, even when
    /// `.opened` never arrived. A nonpositive policy value ends the stream
    /// with `.other(.invalidArgument)`.
    ///
    /// The returned stream and its follower live until the stream is released
    /// or the task iterating it is cancelled. Breaking out of the iteration
    /// while the stream value is still held keeps the follower running and
    /// buffering events.
    public func follow(
        _ request: Rafiki_V1_StreamEventsRequest, policy: FollowPolicy = FollowPolicy()
    ) -> AsyncThrowingStream<Followed, Error> {
        AsyncThrowingStream { continuation in
            let task = Task {
                do {
                    var runner = FollowRunner(client: self, request: request, policy: policy)
                    try await runner.run(continuation)
                } catch is CancellationError {
                    // The caller stopped iterating; there is nothing to report.
                } catch {
                    continuation.finish(throwing: error)
                    return
                }
                continuation.finish()
            }
            continuation.onTermination = { _ in task.cancel() }
        }
    }
}

private struct FollowRunner {
    let client: RafikiClient
    let policy: FollowPolicy
    /// The caller's request with its cursor taken out: subject, tier, types.
    var request: Rafiki_V1_StreamEventsRequest
    /// The caller supplied a cursor, so the first open replays from it.
    let callerCursor: Bool
    let initialCursor: Rafiki_V1_EventCursor?
    let callerFloor: Google_Protobuf_Timestamp?
    /// child -> highest ordinal yielded or seeded.
    var ordinals: [String: Int32]
    /// The latest server time this follower is known to have been connected
    /// at: its last open's `Date`, or a later event's `ts`.
    var connected: Google_Protobuf_Timestamp?
    /// The replay floor from the pre-open `ListRoutes` call, for a subject
    /// with no caller cursor and no single live child.
    var unaryFloor: Google_Protobuf_Timestamp?
    /// An open has succeeded, so the cursor is this follower's from now on.
    var opened = false
    /// The first open has been sent; every later open is a re-open.
    var firstOpenSent = false
    var backoff: Backoff
    var delay: Duration?

    init(client: RafikiClient, request: Rafiki_V1_StreamEventsRequest, policy: FollowPolicy) {
        var request = request
        let cursor = request.hasCursor ? request.cursor : nil
        request.clearCursor()
        self.client = client
        self.request = request
        self.policy = policy
        self.callerCursor = cursor != nil
        self.initialCursor = cursor
        if let cursor, cursor.hasFloor {
            self.callerFloor = cursor.floor
        } else {
            self.callerFloor = nil
        }
        self.ordinals = cursor?.ordinals ?? [:]
        self.connected = nil
        self.unaryFloor = nil
        self.backoff = Backoff(initial: policy.initialBackoff, max: policy.maxBackoff)
    }

    mutating func run(_ continuation: AsyncThrowingStream<Followed, Error>.Continuation) async throws {
        if let error = policy.invalidSetting() { throw error }
        while true {
            if Task.isCancelled { throw CancellationError() }
            if let wait = delay {
                delay = nil
                try await Task.sleep(for: wait)
                if Task.isCancelled { throw CancellationError() }
            }
            let wire: Rafiki_V1_StreamEventsRequest
            do {
                wire = try await wireRequest()
            } catch let error as RafikiError {
                if error.kind == .idle { continue }
                let item = try interrupt(error)
                continuation.yield(item)
                continue
            }
            firstOpenSent = true
            var cause: RafikiError?
            var reopenNow = false
            do {
                let items = client.stream(wire, idle: policy.idle) { $0.streamEvents() }
                for try await item in items {
                    if Task.isCancelled { throw CancellationError() }
                    switch item {
                    case .opened(let serverTime):
                        opened = true
                        if let serverTime { advance(Self.timestamp(from: serverTime)) }
                    case .message(let event):
                        observe(event)
                        backoff.reset()
                        continuation.yield(.event(event))
                    }
                }
                if Task.isCancelled { throw CancellationError() }
                // The daemon closed the stream cleanly: it is shutting down,
                // and the follower outlives it.
                cause = RafikiError(.unavailable, message: "the daemon ended the stream")
            } catch let error as RafikiError {
                if error.kind == .idle {
                    reopenNow = true
                } else {
                    cause = error
                }
            }
            if let cause {
                let item = try interrupt(cause)
                continuation.yield(item)
            }
            if reopenNow { continue }
        }
    }

    /// The cursor for the next open. Before any open has succeeded it is the
    /// caller's own, or derived from the child's latest ordinal; a subject
    /// with neither starts live on its first open and floors later opens from
    /// the unary `Date` probe. After one it names every child yielded so far
    /// and floors replay at the last time this follower was connected.
    private mutating func cursor() async throws -> Rafiki_V1_EventCursor? {
        if !opened {
            if callerCursor { return initialCursor }
            if let child = liveChild {
                if ordinals[child] == nil {
                    let response = try await client.call {
                        await $0.getChild(request: .with { $0.childID = child })
                    }
                    let latest =
                        response.hasChild && response.child.hasLatestOrdinal
                        ? response.child.latestOrdinal : -1
                    ordinals[child] = latest
                }
            } else if !firstOpenSent {
                unaryFloor = try await probeFloor()
                return nil
            }
        }
        var cursor = Rafiki_V1_EventCursor()
        cursor.ordinals = ordinals
        if let floor = connected ?? callerFloor ?? unaryFloor {
            cursor.floor = floor
        }
        return cursor
    }

    /// One unary call for a subject with no cursor and no single child, whose
    /// response `Date` header is the replay floor for later opens.
    private mutating func probeFloor() async throws -> Google_Protobuf_Timestamp? {
        let response = await client.control.listRoutes(
            request: Rafiki_V1_ListRoutesRequest())
        _ = try RafikiClient.unwrap(response)
        guard let date = response.headers["date"]?.first.flatMap(httpDate) else { return nil }
        return Self.timestamp(from: date)
    }

    private mutating func wireRequest() async throws -> Rafiki_V1_StreamEventsRequest {
        var request = request
        if let cursor = try await cursor() {
            request.cursor = cursor
        }
        return request
    }

    /// The subject's child, when the subject is one child.
    private var liveChild: String? {
        guard request.hasSubject, case .child(let child)? = request.subject.scope else { return nil }
        return child
    }

    private mutating func observe(_ event: Rafiki_V1_Event) {
        if event.hasOrdinal {
            ordinals[event.childID] = max(ordinals[event.childID] ?? event.ordinal, event.ordinal)
        }
        if event.hasTs {
            advance(event.ts)
        }
    }

    private mutating func advance(_ at: Google_Protobuf_Timestamp) {
        if let current = connected {
            let later =
                at.seconds > current.seconds
                || (at.seconds == current.seconds && at.nanos > current.nanos)
            if later { connected = at }
        } else {
            connected = at
        }
    }

    /// An interruption: retried if the daemon may come back, else terminal.
    private mutating func interrupt(_ cause: RafikiError) throws -> Followed {
        guard cause.kind == .unavailable else { throw cause }
        let retryIn = backoff.next()
        let attempt = backoff.failures
        if let max = policy.maxRetries, attempt > max { throw cause }
        delay = retryIn
        return .interrupted(attempt: attempt, cause: cause, retryIn: retryIn)
    }

    /// The `Date` of an open's headers as a wire timestamp, to the second.
    private static func timestamp(from date: Date) -> Google_Protobuf_Timestamp {
        let interval = date.timeIntervalSince1970
        let seconds = Int64(interval.rounded(.down))
        var nanos = Int32(((interval - Double(seconds)) * 1_000_000_000).rounded())
        var stamp = Google_Protobuf_Timestamp()
        stamp.seconds = seconds
        if nanos >= 1_000_000_000 {
            stamp.seconds += 1
            nanos = 0
        }
        stamp.nanos = nanos
        return stamp
    }
}
