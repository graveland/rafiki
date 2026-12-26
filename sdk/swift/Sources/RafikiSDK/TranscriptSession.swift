// SPDX-License-Identifier: Apache-2.0

import Connect
import Observation
import SwiftProtobuf

/// Opens one child's transcript, follows its live events and pages older
/// history on request.
@MainActor @Observable
public final class TranscriptSession {
    public enum Phase: Equatable, Sendable {
        case stopped
        /// Reading history. What is held is drawn and may be out of date.
        case refreshing
        /// The last open was not refused. A network path that silently drops
        /// packets looks the same as a quiet stream, so an app should watch
        /// the network path and call `start()` when it changes.
        case live
        case reconnecting(attempt: Int)
        case failed(RafikiError)
    }

    public let childID: String
    public private(set) var transcript: Transcript
    public private(set) var child: Rafiki_V1_ChildSummary?
    public private(set) var phase: Phase
    public private(set) var isLoadingOlder: Bool

    private let client: RafikiClient
    private let policy: FollowPolicy
    private var backoff: Backoff
    private var task: Task<Void, Never>?
    /// The highest compaction boundary ordinal already answered with a history
    /// re-read. A replayed boundary at or below it is dropped: history has it.
    private var boundaryOrdinal: Int32?

    public init(
        client: RafikiClient, childID: String, held: [Rafiki_V1_Event] = [],
        policy: FollowPolicy = FollowPolicy()
    ) {
        self.client = client
        self.childID = childID
        self.transcript = Transcript(held: held)
        self.child = nil
        self.phase = .stopped
        self.isLoadingOlder = false
        self.policy = policy
        self.backoff = Backoff(initial: policy.initialBackoff, max: policy.maxBackoff)
    }

    isolated deinit {
        task?.cancel()
    }

    /// Opens the transcript, or brings it up to date. Safe to call at any time;
    /// it replaces whatever is running. Call it when the app returns to the
    /// foreground and when the Mac wakes: a stream that slept re-opens by itself,
    /// but replay cannot return events the daemon has expired.
    public func start() {
        task?.cancel()
        task = nil
        phase = .refreshing
        let link = SessionLink(self)
        let client = self.client
        let childID = self.childID
        let policy = self.policy
        task = Task { @MainActor in
            await SessionRunner.run(
                link: link, client: client, childID: childID, policy: policy)
        }
    }

    public func stop() {
        task?.cancel()
        task = nil
        transcript.dropPartial()
        phase = .stopped
    }

    /// Loads one older page. Does nothing when there is none or one is loading.
    public func loadOlder() async throws {
        guard transcript.hasOlder, !isLoadingOlder, let bound = transcript.oldest else {
            return
        }
        isLoadingOlder = true
        defer { isLoadingOlder = false }
        let childID = self.childID
        let events = try await SessionCalls.history(
            client: client, childID: childID, limit: SessionRunner.pageLimit, before: bound)
        try Task.checkCancellation()
        if transcript.oldest != bound {
            return
        }
        for event in events {
            guard event.hasTs, SessionRunner.isStrictlyBefore(event.ts, bound) else {
                throw RafikiError(
                    .other(.internalError), message: "the daemon ignored the page bound")
            }
        }
        let reachesStart =
            events.count < Int(SessionRunner.pageLimit) || !(events.first?.hasTs ?? false)
        transcript.prepend(events, reachesStart: reachesStart)
    }

    fileprivate func markRefreshing() { phase = .refreshing }

    fileprivate func markLive() { phase = .live }

    fileprivate func markFailed(_ error: RafikiError) {
        transcript.dropPartial()
        phase = .failed(error)
    }

    fileprivate func applyChild(_ response: Rafiki_V1_GetChildResponse) -> Int32 {
        let summary = response.hasChild ? response.child : nil
        child = summary
        guard let summary, summary.hasLatestOrdinal else { return -1 }
        return summary.latestOrdinal
    }

    /// Applies one live event. Returns true when it is a compaction boundary,
    /// which re-reads history instead.
    fileprivate func receive(_ event: Rafiki_V1_Event) -> Bool {
        backoff.reset()
        if case .compactionBoundary? = event.payload {
            guard event.hasOrdinal else { return true }
            if let boundaryOrdinal, event.ordinal <= boundaryOrdinal {
                return false
            }
            boundaryOrdinal = event.ordinal
            return true
        }
        if transcript.hasOlder, let oldest = transcript.oldest, event.hasTs,
            SessionRunner.isStrictlyBefore(event.ts, oldest)
        {
            return false
        }
        transcript.apply(event)
        return false
    }

    fileprivate func replaceTail(with page: [Rafiki_V1_Event], reachesStart: Bool) -> Bool {
        transcript.replaceTail(with: page, reachesStart: reachesStart)
    }

    fileprivate func replaceAll(with page: [Rafiki_V1_Event], reachesStart: Bool) {
        transcript.replaceAll(with: page, reachesStart: reachesStart)
    }

    /// Drops the partial block, arms the wait and reports the new attempt.
    fileprivate func beginReconnect(streamWasLive: Bool) -> Duration {
        transcript.dropPartial()
        if streamWasLive { backoff.reset() }
        let wait = backoff.next()
        phase = .reconnecting(attempt: backoff.failures)
        return wait
    }
}

/// The unary calls, kept out of the main actor so their request closures are
/// not isolated to it.
private enum SessionCalls {
    static func child(client: RafikiClient, childID: String) async throws
        -> Rafiki_V1_GetChildResponse
    {
        try await client.call { control in
            await control.getChild(request: .with { $0.childID = childID })
        }
    }

    static func history(
        client: RafikiClient, childID: String, limit: Int32, before: Google_Protobuf_Timestamp?
    ) async throws -> [Rafiki_V1_Event] {
        let response = try await client.call { control in
            await control.getHistory(
                request: .with {
                    $0.childID = childID
                    $0.limit = limit
                    if let before { $0.before = before }
                })
        }
        return response.events
    }
}

/// A weak link the session task holds, so the task never keeps the session
/// alive across an await.
@MainActor
private final class SessionLink {
    weak var session: TranscriptSession?

    init(_ session: TranscriptSession) {
        self.session = session
    }
}

@MainActor
private enum SessionRunner {
    static let pageLimit: Int32 = 128
    private static let liveGrace: Duration = .seconds(30)
    /// Consecutive `.notFound` or `.permissionDenied` errors retried after a
    /// completed refresh before the session fails.
    private static let missingRetryLimit = 5

    private enum Exit {
        case reconnect
        case boundary
    }

    static func run(
        link: SessionLink, client: RafikiClient, childID: String, policy: FollowPolicy
    ) async {
        if let error = policy.invalidSetting() {
            link.session?.markFailed(error)
            return
        }
        do {
            try await drive(link: link, client: client, childID: childID, policy: policy)
        } catch {
            // Cancelling the task is the way drive exits by throwing.
        }
    }

    private static func drive(
        link: SessionLink, client: RafikiClient, childID: String, policy: FollowPolicy
    ) async throws {
        var liveSince: ContinuousClock.Instant?
        var completedRefresh = false
        var missingFailures = 0
        while true {
            try Task.checkCancellation()
            do {
                guard let session = link.session else { return }
                session.markRefreshing()
            }
            let latest: Int32
            do {
                latest = try await refresh(link: link, client: client, childID: childID)
            } catch let error as RafikiError {
                try Task.checkCancellation()
                var retry = isRetryable(error)
                if !retry {
                    retry = retryMissing(
                        error, completedRefresh: completedRefresh, failures: &missingFailures)
                }
                if !retry {
                    link.session?.markFailed(error)
                    return
                }
                guard let wait = link.session?.beginReconnect(streamWasLive: false) else {
                    return
                }
                try await Task.sleep(for: wait)
                continue
            }
            completedRefresh = true
            missingFailures = 0
            try Task.checkCancellation()
            do {
                guard let session = link.session else { return }
                session.markLive()
            }
            liveSince = ContinuousClock.now
            let request = followRequest(childID: childID, latest: latest)
            // The session owns reconnect and backoff, so the follower must not
            // end the session on a retry limit of its own.
            var followPolicy = policy
            followPolicy.maxRetries = nil
            var exit = Exit.reconnect
            do {
                follow: for try await item in client.follow(request, policy: followPolicy) {
                    try Task.checkCancellation()
                    switch item {
                    case .event(let event):
                        var boundary = false
                        do {
                            guard let session = link.session else { return }
                            boundary = session.receive(event)
                        }
                        if boundary {
                            exit = .boundary
                            break follow
                        }
                    case .interrupted:
                        exit = .reconnect
                        break follow
                    }
                }
            } catch is CancellationError {
                return
            } catch let error as RafikiError {
                try Task.checkCancellation()
                if !retryMissing(
                    error, completedRefresh: completedRefresh, failures: &missingFailures)
                {
                    link.session?.markFailed(error)
                    return
                }
            } catch {
                try Task.checkCancellation()
                link.session?.markFailed(
                    RafikiError(.other(.unknown), message: error.localizedDescription))
                return
            }
            try Task.checkCancellation()
            if exit == .boundary {
                liveSince = nil
                continue
            }
            let wasLive: Bool
            if let since = liveSince {
                wasLive = ContinuousClock.now - since >= liveGrace
            } else {
                wasLive = false
            }
            liveSince = nil
            guard let wait = link.session?.beginReconnect(streamWasLive: wasLive) else {
                return
            }
            try await Task.sleep(for: wait)
        }
    }

    /// Reads the child, then its newest history page, paging backwards until
    /// the transcript accepts a page. Returns the ordinal to follow from: the
    /// child's latest one, or -1 when the child has no conversation. It gets one
    /// with its first message, so its transcript is empty until then, and every
    /// event the daemon has retained is still to be drawn.
    private static func refresh(
        link: SessionLink, client: RafikiClient, childID: String
    ) async throws -> Int32 {
        let childResponse = try await SessionCalls.child(client: client, childID: childID)
        try Task.checkCancellation()
        let latest: Int32
        do {
            guard let session = link.session else { throw CancellationError() }
            latest = session.applyChild(childResponse)
        }
        var page: [Rafiki_V1_Event]
        do {
            page = try await SessionCalls.history(
                client: client, childID: childID, limit: pageLimit, before: nil)
        } catch let error as RafikiError where error.kind == .other(.notFound) {
            try Task.checkCancellation()
            link.session?.replaceAll(with: [], reachesStart: true)
            return -1
        }
        try Task.checkCancellation()
        var reachesStart = pageReachesStart(page)
        var applied = false
        do {
            guard let session = link.session else { throw CancellationError() }
            applied = session.replaceTail(with: page, reachesStart: reachesStart)
        }
        if !applied {
            for _ in 0..<3 {
                guard let first = page.first, first.hasTs else { break }
                let older = try await SessionCalls.history(
                    client: client, childID: childID, limit: pageLimit, before: first.ts)
                try Task.checkCancellation()
                page = older + page
                reachesStart = pageReachesStart(older)
                do {
                    guard let session = link.session else { throw CancellationError() }
                    applied = session.replaceTail(with: page, reachesStart: reachesStart)
                }
                if applied { break }
            }
        }
        if !applied {
            do {
                guard let session = link.session else { throw CancellationError() }
                session.replaceAll(with: page, reachesStart: reachesStart)
            }
        }
        return latest
    }

    private static func pageReachesStart(_ events: [Rafiki_V1_Event]) -> Bool {
        events.count < Int(pageLimit) || !(events.first?.hasTs ?? false)
    }

    private static func followRequest(childID: String, latest: Int32)
        -> Rafiki_V1_StreamEventsRequest
    {
        var request = Rafiki_V1_StreamEventsRequest()
        var subject = Rafiki_V1_EventSubject()
        subject.child = childID
        request.subject = subject
        request.tier = .all
        var cursor = Rafiki_V1_EventCursor()
        cursor.ordinals = [childID: latest]
        request.cursor = cursor
        return request
    }

    private static func isRetryable(_ error: RafikiError) -> Bool {
        error.kind == .unavailable || error.kind == .other(.deadlineExceeded)
    }

    private static func isMissing(_ error: RafikiError) -> Bool {
        error.kind == .other(.notFound) || error.kind == .other(.permissionDenied)
    }

    /// Counts a `.notFound` or `.permissionDenied` error against the bounded
    /// retry budget. A first open fails at once; once a refresh has completed,
    /// up to `missingRetryLimit` consecutive such errors go to `.reconnecting`
    /// and the next one fails. A successful refresh resets the count.
    private static func retryMissing(
        _ error: RafikiError, completedRefresh: Bool, failures: inout Int
    ) -> Bool {
        guard completedRefresh, isMissing(error), failures < missingRetryLimit else {
            return false
        }
        failures += 1
        return true
    }

    static func isStrictlyBefore(
        _ lhs: Google_Protobuf_Timestamp, _ rhs: Google_Protobuf_Timestamp
    ) -> Bool {
        lhs.seconds < rhs.seconds
            || (lhs.seconds == rhs.seconds && lhs.nanos < rhs.nanos)
    }
}
