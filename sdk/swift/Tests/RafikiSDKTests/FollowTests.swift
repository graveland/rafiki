// SPDX-License-Identifier: Apache-2.0

import Foundation
import Testing

@testable import RafikiSDK

private typealias Answer = @Sendable () throws -> StubServer.Answer

/// Answers each StreamEvents call with the next scripted answer, repeating the
/// last one.
private final class Script: @unchecked Sendable {
    private let lock = NSLock()
    private var index = 0
    private let answers: [Answer]

    init(_ answers: [Answer]) { self.answers = answers }

    func next() throws -> StubServer.Answer {
        let chosen = lock.withLock {
            defer { index += 1 }
            return index
        }
        return try answers[min(chosen, answers.count - 1)]()
    }
}

private final class Counter: @unchecked Sendable {
    private let lock = NSLock()
    private var count = 0

    func increment() { lock.withLock { count += 1 } }
    var value: Int { lock.withLock { count } }
}

/// Holds a stub answer in flight until the test opens the gate.
private final class Gate: @unchecked Sendable {
    private let release = DispatchSemaphore(value: 0)

    func hold() { _ = release.wait(timeout: .now() + 5) }
    func open() { release.signal() }
}

private func childAnswer(latestOrdinal: Int32?) throws -> StubServer.Answer {
    var child = Rafiki_V1_ChildSummary()
    if let latestOrdinal { child.latestOrdinal = latestOrdinal }
    return try StubServer.Answer.unary(
        Rafiki_V1_GetChildResponse.with { $0.child = child })
}

/// A stub that answers the Nth StreamEvents call with `answers[N]` (the last
/// one repeats), answers ListRoutes with an empty unary response carrying the
/// stub's default Date header, and answers GetChild with `latestOrdinal`,
/// recording every request.
private func scripted(_ answers: [Answer], latestOrdinal: Int32? = nil) async throws -> StubServer {
    let script = Script(answers)
    return try await StubServer { request in
        if request.method == "ListRoutes" {
            return try StubServer.Answer.unary(Rafiki_V1_ListRoutesResponse())
        }
        if request.method == "GetChild" {
            return try childAnswer(latestOrdinal: latestOrdinal)
        }
        return try script.next()
    }
}

private func quick(
    _ idleMilliseconds: Int = 5_000, initial: Duration = .milliseconds(10),
    max: Duration = .milliseconds(40), maxRetries: Int? = nil
) -> FollowPolicy {
    var policy = FollowPolicy()
    policy.idle = .milliseconds(idleMilliseconds)
    policy.initialBackoff = initial
    policy.maxBackoff = max
    policy.maxRetries = maxRetries
    return policy
}

private func allEvents() -> Rafiki_V1_StreamEventsRequest {
    var request = Rafiki_V1_StreamEventsRequest()
    var subject = Rafiki_V1_EventSubject()
    subject.scope = .all(true)
    request.subject = subject
    return request
}

private func childEvents(_ childID: String) -> Rafiki_V1_StreamEventsRequest {
    var request = Rafiki_V1_StreamEventsRequest()
    var subject = Rafiki_V1_EventSubject()
    subject.scope = .child(childID)
    request.subject = subject
    return request
}

private func event(_ childID: String, _ ordinal: Int32) -> Rafiki_V1_Event {
    var event = Rafiki_V1_Event()
    event.childID = childID
    event.ordinal = ordinal
    return event
}

/// An event an hour after the stub's Date, so its ts is later than the Date
/// the stub sends and a test can tell which one set the floor.
private func futureEvent(_ childID: String, _ ordinal: Int32) -> Rafiki_V1_Event {
    var event = event(childID, ordinal)
    event.ts.seconds = 1_798_113_600 + 3600 + Int64(ordinal)
    event.ts.nanos = 0
    return event
}

private func streamRequests(_ server: StubServer) -> [StubServer.Request] {
    server.requests.filter { $0.method == "StreamEvents" }
}

private func streamRequest(_ server: StubServer, _ index: Int) throws -> Rafiki_V1_StreamEventsRequest {
    try streamRequests(server)[index].message(Rafiki_V1_StreamEventsRequest.self)
}

private func nextItem(
    _ iterator: inout AsyncThrowingStream<Followed, Error>.Iterator
) async throws -> Followed {
    guard let item = try await iterator.next() else {
        throw RafikiError(.other(.unknown), message: "the follower ended")
    }
    return item
}

private func event(from item: Followed) throws -> Rafiki_V1_Event {
    guard case .event(let event) = item else {
        throw RafikiError(.other(.unknown), message: "expected an event")
    }
    return event
}

private func interruption(
    from item: Followed
) throws -> (attempt: Int, cause: RafikiError, retryIn: Duration) {
    guard case .interrupted(let attempt, let cause, let retryIn) = item else {
        throw RafikiError(.other(.unknown), message: "expected an interruption")
    }
    return (attempt, cause, retryIn)
}

private func nanos(_ duration: Duration) -> Int64 {
    let (seconds, attoseconds) = duration.components
    return seconds * 1_000_000_000 + attoseconds / 1_000_000_000
}

@Suite struct FollowTests {
    /// A truncated stream is an interruption: the re-open carries a cursor
    /// naming every child yielded and a floor at the newest server time seen.
    @Test func aTruncatedStreamReopensFromItsCursor() async throws {
        let server = try await scripted([
            { try .stream([futureEvent("c_1", 1), futureEvent("c_1", 2)], .eof) },
            { try .stream([futureEvent("c_1", 5)], .silent) },
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick()).makeAsyncIterator()

        let first = try event(from: try await nextItem(&iterator))
        #expect(first.ordinal == 1)
        let second = try event(from: try await nextItem(&iterator))
        #expect(second.ordinal == 2)
        let secondTS = second.ts
        let interrupted = try interruption(from: try await nextItem(&iterator))
        #expect(interrupted.attempt == 1)
        #expect(interrupted.cause.kind == .unavailable)
        #expect(interrupted.retryIn <= .milliseconds(12))
        let reopened = try event(from: try await nextItem(&iterator))
        #expect(reopened.ordinal == 5)

        let firstRequest = try streamRequest(server, 0)
        #expect(!firstRequest.hasCursor)
        let cursor = try streamRequest(server, 1).cursor
        #expect(cursor.ordinals["c_1"] == 2)
        #expect(cursor.hasFloor)
        #expect(cursor.floor.seconds == secondTS.seconds)
        #expect(cursor.floor.nanos == secondTS.nanos)
    }

    /// Re-opening after an idle window is silent, and the re-open carries the
    /// floor from the unary Date probe even though `.opened` never arrived: a
    /// headers-only stream sends no body byte, so URLSession withholds its
    /// response headers.
    @Test func anIdleWindowReopensSilently() async throws {
        let server = try await scripted([
            { try .stream([Rafiki_V1_Event](), .silent) },
            { try .stream([event("c_1", 5)], .silent) },
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick(150)).makeAsyncIterator()

        let first = try event(from: try await nextItem(&iterator))
        #expect(first.ordinal == 5)

        let requests = streamRequests(server)
        #expect(requests.count == 2)
        let firstRequest = try requests[0].message(Rafiki_V1_StreamEventsRequest.self)
        #expect(!firstRequest.hasCursor)
        let cursor = try requests[1].message(Rafiki_V1_StreamEventsRequest.self).cursor
        #expect(cursor.hasFloor)
        #expect(cursor.floor.seconds == 1_798_113_600)
        #expect(cursor.floor.nanos == 0)
    }

    /// A first open that fails before any header still re-opens with the floor
    /// from the unary Date probe and the ordinals yielded so far.
    @Test func aFailedFirstOpenReopensWithTheUnaryFloor() async throws {
        let server = try await scripted([
            { .proxyError(503) },
            { try .stream([event("c_1", 1)], .silent) },
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick()).makeAsyncIterator()

        let interrupted = try interruption(from: try await nextItem(&iterator))
        #expect(interrupted.cause.kind == .unavailable)
        let reopened = try event(from: try await nextItem(&iterator))
        #expect(reopened.ordinal == 1)

        let first = try streamRequest(server, 0)
        #expect(!first.hasCursor)
        let cursor = try streamRequest(server, 1).cursor
        #expect(cursor.hasFloor)
        #expect(cursor.floor.seconds == 1_798_113_600)
        #expect(cursor.floor.nanos == 0)
        #expect(cursor.ordinals.isEmpty)
    }

    /// A failed Date probe goes through the normal interruption path.
    @Test func aFailedDateProbeIsRetried() async throws {
        let routes = Script([
            { .proxyError(503) },
            { try StubServer.Answer.unary(Rafiki_V1_ListRoutesResponse()) },
        ])
        let streams = Script([{ try .stream([event("c_1", 1)], .silent) }])
        let server = try await StubServer { request in
            if request.method == "ListRoutes" { return try routes.next() }
            return try streams.next()
        }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick()).makeAsyncIterator()

        let interrupted = try interruption(from: try await nextItem(&iterator))
        #expect(interrupted.attempt == 1)
        #expect(interrupted.cause.kind == .unavailable)
        let first = try event(from: try await nextItem(&iterator))
        #expect(first.ordinal == 1)
        #expect(server.requests.filter { $0.method == "ListRoutes" }.count == 2)
        #expect(try !streamRequest(server, 0).hasCursor)
    }

    /// A terminal Date probe error ends the stream with that error.
    @Test func aTerminalDateProbeErrorEndsTheStream() async throws {
        let server = try await StubServer { request in
            if request.method == "ListRoutes" {
                return try StubServer.Answer.error(401, code: "unauthenticated")
            }
            return try StubServer.Answer.stream([Rafiki_V1_Event](), .silent)
        }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick()).makeAsyncIterator()

        do {
            _ = try await nextItem(&iterator)
            Issue.record("expected an unauthenticated error")
        } catch let error as RafikiError {
            #expect(error.kind == .unauthenticated)
        }
        #expect(server.requests.filter { $0.method == "ListRoutes" }.count == 1)
        #expect(streamRequests(server).isEmpty)
    }

    /// Settings that are not greater than zero end the stream before any
    /// request.
    @Test func nonpositivePolicyValuesAreRefused() async throws {
        let server = try await scripted([{ try .stream([Rafiki_V1_Event](), .silent) }])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        let cases: [(String, (inout FollowPolicy) -> Void)] = [
            ("idle zero", { $0.idle = .zero }),
            ("idle negative", { $0.idle = .milliseconds(-1) }),
            ("initialBackoff zero", { $0.initialBackoff = .zero }),
            ("initialBackoff negative", { $0.initialBackoff = .milliseconds(-1) }),
            ("maxBackoff zero", { $0.maxBackoff = .zero }),
            ("maxBackoff negative", { $0.maxBackoff = .milliseconds(-1) }),
        ]
        for (name, configure) in cases {
            var followPolicy = quick()
            configure(&followPolicy)
            do {
                for try await _ in client.follow(allEvents(), policy: followPolicy) {
                    Issue.record("\(name): expected an invalidArgument error")
                }
                Issue.record("\(name): expected an invalidArgument error")
            } catch let error as RafikiError {
                #expect(error.kind == .other(.invalidArgument), "\(name)")
            } catch {
                Issue.record("\(name): unexpected error \(error)")
            }
        }
        #expect(server.requests.isEmpty)
    }

    /// A daemon shutting down ends its streams cleanly; the follower outlives it.
    @Test func aCleanEndReopens() async throws {
        let server = try await scripted([
            { try .stream([event("c_1", 1)], .end) },
            { try .stream([event("c_1", 2)], .silent) },
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick()).makeAsyncIterator()

        let first = try event(from: try await nextItem(&iterator))
        #expect(first.ordinal == 1)
        let interrupted = try interruption(from: try await nextItem(&iterator))
        #expect(interrupted.cause.kind == .unavailable)
        #expect(interrupted.cause.message == "the daemon ended the stream")
        let second = try event(from: try await nextItem(&iterator))
        #expect(second.ordinal == 2)
    }

    /// A proxy's own error page is retried like any dropped connection.
    @Test func aProxyErrorIsRetried() async throws {
        let server = try await scripted([
            { .proxyError(502) },
            { try .stream([event("c_1", 1)], .silent) },
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick()).makeAsyncIterator()

        let interrupted = try interruption(from: try await nextItem(&iterator))
        #expect(interrupted.attempt == 1)
        #expect(interrupted.cause.kind == .unavailable)
        let next = try event(from: try await nextItem(&iterator))
        #expect(next.ordinal == 1)
        #expect(streamRequests(server).count == 2)
    }

    /// An error no retry can fix is yielded once and ends the stream.
    @Test func aTerminalErrorEndsTheStream() async throws {
        let server = try await scripted([
            { try .error(401, code: "unauthenticated") }
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick()).makeAsyncIterator()

        do {
            _ = try await nextItem(&iterator)
            Issue.record("expected an unauthenticated error")
        } catch let error as RafikiError {
            #expect(error.kind == .unauthenticated)
        }
        #expect(streamRequests(server).count == 1)
        try await Task.sleep(for: .milliseconds(200))
        #expect(streamRequests(server).count == 1)
    }

    /// maxRetries bounds consecutive failures; the last one is thrown.
    /// Backoff doubles per attempt.
    @Test func retriesGiveUpAfterMaxRetries() async throws {
        let server = try await scripted([
            { .proxyError(503) }
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick(maxRetries: 2)).makeAsyncIterator()

        var delays: [Duration] = []
        for attempt in 1...2 {
            let interrupted = try interruption(from: try await nextItem(&iterator))
            #expect(interrupted.attempt == attempt)
            delays.append(interrupted.retryIn)
        }
        do {
            _ = try await nextItem(&iterator)
            Issue.record("expected the follower to give up")
        } catch let error as RafikiError {
            #expect(error.kind == .unavailable)
        }
        #expect(streamRequests(server).count == 3)
        #expect(delays[1] > delays[0])
    }

    /// An event resets the failure count, so a later interruption starts over.
    @Test func anEventResetsTheFailureCount() async throws {
        let server = try await scripted([
            { .proxyError(503) },
            { try .stream([event("c_1", 1)], .eof) },
            { try .stream([Rafiki_V1_Event](), .silent) },
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick()).makeAsyncIterator()

        var attempts: [Int?] = []
        for _ in 0..<3 {
            switch try await nextItem(&iterator) {
            case .interrupted(let attempt, _, _): attempts.append(attempt)
            case .event: attempts.append(nil)
            }
        }
        #expect(attempts == [1, nil, 1])
    }

    /// A live child subject opens from the child's latest ordinal: an unnamed
    /// child subject replays from its oldest retained event.
    @Test func aLiveChildOpensFromItsLatestOrdinal() async throws {
        let server = try await scripted(
            [{ try .stream([event("c_1", 8)], .silent) }], latestOrdinal: 7)
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(childEvents("c_1"), policy: quick()).makeAsyncIterator()

        let first = try event(from: try await nextItem(&iterator))
        #expect(first.ordinal == 8)
        let cursor = try streamRequest(server, 0).cursor
        #expect(cursor.ordinals["c_1"] == 7)
        #expect(!cursor.hasFloor)
    }

    /// An unset latest ordinal means -1, because 0 is a real ordinal.
    @Test func aChildWithNoEventsOpensFromMinusOne() async throws {
        let server = try await scripted(
            [{ try .stream([event("c_1", 0)], .silent) }], latestOrdinal: nil)
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(childEvents("c_1"), policy: quick()).makeAsyncIterator()

        _ = try await nextItem(&iterator)
        let cursor = try streamRequest(server, 0).cursor
        #expect(cursor.ordinals["c_1"] == -1)
        #expect(!cursor.hasFloor)
    }

    /// A caller's cursor seeds the first open unchanged, with no GetChild or
    /// ListRoutes.
    @Test func aCallerCursorSeedsTheFirstOpen() async throws {
        let server = try await scripted([
            { try .stream([Rafiki_V1_Event](), .silent) }
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var request = allEvents()
        var cursor = Rafiki_V1_EventCursor()
        cursor.ordinals = ["c_9": 4]
        cursor.floor.seconds = 1_700_000_000
        request.cursor = cursor

        let stream = client.follow(request, policy: quick())
        let arrivals = Counter()
        let consumer = Task {
            do { for try await _ in stream { arrivals.increment() } } catch {}
        }
        #expect(await eventually { !streamRequests(server).isEmpty })
        try await Task.sleep(for: .milliseconds(200))
        #expect(arrivals.value == 0)
        #expect(server.requests.allSatisfy { $0.method != "GetChild" })
        #expect(server.requests.allSatisfy { $0.method != "ListRoutes" })
        let first = try streamRequest(server, 0)
        #expect(first.hasCursor)
        #expect(first.cursor.ordinals == ["c_9": 4])
        #expect(first.cursor.hasFloor)
        #expect(first.cursor.floor.seconds == 1_700_000_000)
        #expect(first.cursor.floor.nanos == 0)
        consumer.cancel()
    }

    /// A caller's cursor floor lasts into a re-open when no server time was
    /// seen: the first open carries no Date header and no event timestamp.
    @Test func aCallerCursorFloorSurvivesAReopen() async throws {
        let server = try await scripted([
            {
                var answer = try StubServer.Answer.stream([event("c_1", 1)], .eof)
                answer.headers["Date"] = nil
                return answer
            },
            { try .stream([event("c_1", 2)], .silent) },
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var request = allEvents()
        var cursor = Rafiki_V1_EventCursor()
        cursor.ordinals = ["c_9": 4]
        cursor.floor.seconds = 1_700_000_000
        request.cursor = cursor
        var iterator = client.follow(request, policy: quick()).makeAsyncIterator()

        let first = try event(from: try await nextItem(&iterator))
        #expect(first.ordinal == 1)
        let interrupted = try interruption(from: try await nextItem(&iterator))
        #expect(interrupted.cause.kind == .unavailable)
        let second = try event(from: try await nextItem(&iterator))
        #expect(second.ordinal == 2)

        let firstRequest = try streamRequest(server, 0).cursor
        #expect(firstRequest.ordinals == ["c_9": 4])
        #expect(firstRequest.hasFloor)
        #expect(firstRequest.floor.seconds == 1_700_000_000)
        let reopened = try streamRequest(server, 1).cursor
        #expect(reopened.ordinals == ["c_1": 1, "c_9": 4])
        #expect(reopened.hasFloor)
        #expect(reopened.floor.seconds == 1_700_000_000)
        #expect(reopened.floor.nanos == 0)
    }

    /// A GetChild failure is an interruption: the retry reads latestOrdinal
    /// and opens from it.
    @Test func aGetChildFailureIsRetried() async throws {
        let getChild = Script([
            { .proxyError(503) },
            { try childAnswer(latestOrdinal: 7) },
        ])
        let streams = Script([
            { try .stream([event("c_1", 8)], .silent) }
        ])
        let server = try await StubServer { request in
            if request.method == "GetChild" { return try getChild.next() }
            return try streams.next()
        }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(childEvents("c_1"), policy: quick()).makeAsyncIterator()

        let interrupted = try interruption(from: try await nextItem(&iterator))
        #expect(interrupted.attempt == 1)
        #expect(interrupted.cause.kind == .unavailable)
        let first = try event(from: try await nextItem(&iterator))
        #expect(first.ordinal == 8)
        #expect(server.requests.filter { $0.method == "GetChild" }.count == 2)
        let cursor = try streamRequest(server, 0).cursor
        #expect(cursor.ordinals["c_1"] == 7)
        #expect(!cursor.hasFloor)
    }

    /// An all-subject stream opens with no cursor at all.
    @Test func anAllSubjectOpensWithoutACursor() async throws {
        let server = try await scripted([
            { try .stream([event("c_1", 1)], .silent) }
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(allEvents(), policy: quick()).makeAsyncIterator()

        _ = try await nextItem(&iterator)
        let first = try streamRequest(server, 0)
        #expect(!first.hasCursor)
        #expect(server.requests.first?.method == "ListRoutes")
        #expect(server.requests.allSatisfy { $0.method != "GetChild" })
    }

    /// Leaving during the backoff sleep stops the follower.
    @Test func leavingDuringBackoffStops() async throws {
        let server = try await scripted([
            { .proxyError(503) }
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        let policy = quick(
            5_000, initial: .milliseconds(100), max: .milliseconds(100))
        for try await item in client.follow(allEvents(), policy: policy) {
            if case .interrupted = item { break }
        }
        try await Task.sleep(for: .milliseconds(400))
        #expect(streamRequests(server).count == 1)
    }

    /// Shutting the client down during backoff ends the follower with a
    /// canceled error and makes no further request.
    @Test func shutdownDuringBackoffEndsTheFollower() async throws {
        let server = try await scripted([
            { .proxyError(503) }
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        let policy = quick(
            5_000, initial: .milliseconds(1000), max: .milliseconds(1000))
        var iterator = client.follow(allEvents(), policy: policy).makeAsyncIterator()

        let interrupted = try interruption(from: try await nextItem(&iterator))
        #expect(interrupted.attempt == 1)
        client.shutdown()
        do {
            _ = try await nextItem(&iterator)
            Issue.record("expected the follower to fail with a canceled error")
        } catch let error as RafikiError {
            #expect(error.kind == .other(.canceled))
        }
        #expect(streamRequests(server).count == 1)
        try await Task.sleep(for: .milliseconds(250))
        #expect(streamRequests(server).count == 1)
    }

    /// Shutting the client down while GetChild is in flight ends the follower
    /// with a terminal canceled error rather than a silent clean finish.
    @Test func shutdownDuringGetChildEndsTheFollower() async throws {
        let gate = Gate()
        let server = try await StubServer { request in
            if request.method == "GetChild" {
                gate.hold()
                return try childAnswer(latestOrdinal: 7)
            }
            return try StubServer.Answer.stream([Rafiki_V1_Event](), .silent)
        }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var iterator = client.follow(childEvents("c_1"), policy: quick()).makeAsyncIterator()

        #expect(await eventually { server.requests.contains { $0.method == "GetChild" } })
        defer { gate.open() }
        client.shutdown()
        gate.open()
        do {
            _ = try await nextItem(&iterator)
            Issue.record("expected the follower to fail with a canceled error")
        } catch let error as RafikiError {
            #expect(error.kind == .other(.canceled))
        }
        #expect(streamRequests(server).isEmpty)
    }

    /// Leaving an open stream cancels its request.
    @Test func leavingAnOpenStreamCancelsIt() async throws {
        let server = try await scripted([
            { try .stream([event("c_1", 1)], .silent) }
        ])
        let client = try RafikiClient(baseURL: server.url, token: nil)
        for try await item in client.follow(allEvents(), policy: quick()) {
            if case .event = item { break }
        }
        #expect(await eventually { server.abandoned == 1 })
    }

    /// `Backoff.next` doubles per failure, caps at `max`, and applies only
    /// +/- 20% jitter, including deep into a failure run.
    @Test func backoffGrowsAndIsCapped() {
        let initial = Duration.milliseconds(1)
        let max = Duration.milliseconds(50)
        let initialNanos = nanos(initial)
        let maxNanos = nanos(max)
        var backoff = Backoff(initial: initial, max: max)
        for index in 0..<1000 {
            let value = nanos(backoff.next())
            let expected = min(initialNanos << min(index, 16), maxNanos)
            #expect(value >= expected * 8 / 10)
            #expect(value <= expected * 12 / 10)
            #expect(value <= maxNanos * 12 / 10)
        }
        backoff.reset()
        #expect(backoff.failures == 0)
        let restarted = nanos(backoff.next())
        #expect(restarted >= initialNanos * 8 / 10)
        #expect(restarted <= initialNanos * 12 / 10)
    }
}
