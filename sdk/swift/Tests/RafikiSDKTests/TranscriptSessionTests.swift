// SPDX-License-Identifier: Apache-2.0

import Foundation
import SwiftProtobuf
import Testing

@testable import RafikiSDK

private final class Counter: @unchecked Sendable {
    private let lock = NSLock()
    private var count = 0

    func next() -> Int {
        lock.withLock {
            count += 1
            return count
        }
    }
}

private final class Gate: @unchecked Sendable {
    private let release = DispatchSemaphore(value: 0)

    func hold() { _ = release.wait(timeout: .now() + 5) }
    func open() { release.signal() }
}

@MainActor
private func waitUntil(_ timeout: Duration = .seconds(5), _ condition: () -> Bool) async -> Bool {
    let deadline = ContinuousClock.now + timeout
    while ContinuousClock.now < deadline {
        if condition() { return true }
        try? await Task.sleep(for: .milliseconds(10))
    }
    return condition()
}

private func timestamp(_ seconds: Int64) -> Google_Protobuf_Timestamp {
    var value = Google_Protobuf_Timestamp()
    value.seconds = seconds
    value.nanos = 0
    return value
}

private func textBlock(_ text: String) -> Rafiki_V1_ContentBlock {
    Rafiki_V1_ContentBlock.with {
        $0.text = Rafiki_V1_TextBlock.with { $0.text = text }
    }
}

private func userEvent(_ text: String, ts: Int64, ordinal: Int32? = nil) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.childID = "c_1"
        if let ordinal { event.ordinal = ordinal }
        event.ts = timestamp(ts)
        event.userMessage = Rafiki_V1_UserMessage.with { $0.content = [textBlock(text)] }
    }
}

private func assistantEvent(_ text: String, ts: Int64, ordinal: Int32? = nil) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.childID = "c_1"
        if let ordinal { event.ordinal = ordinal }
        event.ts = timestamp(ts)
        event.assistantMessage = Rafiki_V1_AssistantMessage.with { $0.content = [textBlock(text)] }
    }
}

private func deltaEvent(_ text: String) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.childID = "c_1"
        event.contentBlockDelta = Rafiki_V1_ContentBlockDelta.with { $0.text = text }
    }
}

private func compactionEvent(ordinal: Int32? = nil) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.childID = "c_1"
        if let ordinal { event.ordinal = ordinal }
        event.compactionBoundary = Rafiki_V1_CompactionBoundary.with { $0.trigger = "compact" }
    }
}

private func toolUseEvent(id: String, name: String, ts: Int64) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.childID = "c_1"
        event.ts = timestamp(ts)
        event.assistantMessage = Rafiki_V1_AssistantMessage.with { message in
            message.content = [
                Rafiki_V1_ContentBlock.with {
                    $0.toolUse = Rafiki_V1_ToolUseBlock.with {
                        $0.id = id
                        $0.name = name
                        $0.inputJson = "{}"
                    }
                }
            ]
        }
    }
}

private func toolResultEvent(id: String, ts: Int64) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.childID = "c_1"
        event.ts = timestamp(ts)
        event.userMessage = Rafiki_V1_UserMessage.with { message in
            message.content = [
                Rafiki_V1_ContentBlock.with {
                    $0.toolResult = Rafiki_V1_ToolResultBlock.with {
                        $0.toolUseID = id
                        $0.content = [textBlock("out")]
                    }
                }
            ]
        }
    }
}

private func toolStartEvent(_ id: String, name: String = "bash") -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.childID = "c_1"
        event.toolExecutionStart = Rafiki_V1_ToolExecutionStart.with {
            $0.toolUseID = id
            $0.name = name
        }
    }
}

/// A stream answer that sends one content delta and then ends with a Connect
/// error end-stream message.
private func terminalErrorStream() throws -> StubServer.Answer {
    var answer = StubServer.Answer()
    answer.headers["Content-Type"] = "application/connect+proto"
    let error = Data("{\"error\":{\"code\":\"unauthenticated\",\"message\":\"expired\"}}".utf8)
    answer.body =
        StubServer.Answer.envelope(0, try deltaEvent("half").serializedData())
        + StubServer.Answer.envelope(2, error)
    return answer
}

private func childAnswer(latest: Int32?) throws -> StubServer.Answer {
    var child = Rafiki_V1_ChildSummary()
    child.childID = "c_1"
    if let latest { child.latestOrdinal = latest }
    return try StubServer.Answer.unary(Rafiki_V1_GetChildResponse.with { $0.child = child })
}

private func historyAnswer(_ events: [Rafiki_V1_Event]) throws -> StubServer.Answer {
    try StubServer.Answer.unary(Rafiki_V1_GetHistoryResponse.with { $0.events = events })
}

/// A headers-only stream answer whose one framing byte makes the network layer
/// send the headers, so the open is visible while the connection stays held.
private func silentOpen() -> StubServer.Answer {
    var answer = StubServer.Answer()
    answer.headers["Content-Type"] = "application/connect+proto"
    answer.body = Data([0])
    answer.close = false
    return answer
}

private func policy(initial: Duration = .milliseconds(10), max: Duration = .milliseconds(40))
    -> FollowPolicy
{
    var policy = FollowPolicy()
    policy.initialBackoff = initial
    policy.maxBackoff = max
    return policy
}

private func requests(_ server: StubServer, _ method: String) -> [StubServer.Request] {
    server.requests.filter { $0.method == method }
}

private func streamRequest(_ server: StubServer, _ index: Int) throws
    -> Rafiki_V1_StreamEventsRequest
{
    try requests(server, "StreamEvents")[index].message(Rafiki_V1_StreamEventsRequest.self)
}

private func historyRequest(_ server: StubServer, _ index: Int) throws
    -> Rafiki_V1_GetHistoryRequest
{
    try requests(server, "GetHistory")[index].message(Rafiki_V1_GetHistoryRequest.self)
}

@MainActor
private func client(_ server: StubServer) throws -> RafikiClient {
    try RafikiClient(baseURL: server.url, token: nil)
}

@MainActor
private func texts(_ session: TranscriptSession) -> [String] {
    session.transcript.blocks.map(\.text)
}

@MainActor
@Suite struct TranscriptSessionTests {
    @Test func readsTheLatestOrdinalBeforeHistory() async throws {
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 5)
            case "GetHistory": return try historyAnswer([userEvent("A", ts: 10)])
            default: return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                requests(server, "StreamEvents").count == 1 && session.phase == .live
            })
        #expect(
            server.requests.prefix(3).map(\.method) == ["GetChild", "GetHistory", "StreamEvents"])
        let stream = try streamRequest(server, 0)
        #expect(stream.cursor.ordinals["c_1"] == 5)
        #expect(await waitUntil { texts(session) == ["A"] })
    }

    @Test func aChildWithNoEventsStreamsFromMinusOne() async throws {
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: nil)
            case "GetHistory": return try historyAnswer([])
            default:
                return try StubServer.Answer.stream(
                    [userEvent("first", ts: 5, ordinal: 0)], .silent)
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                requests(server, "StreamEvents").count == 1 && texts(session) == ["first"]
            })
        let stream = try streamRequest(server, 0)
        #expect(stream.cursor.ordinals["c_1"] == -1)
    }

    @Test func aMessageLandingDuringTheHistoryReadAppearsOnce() async throws {
        let message = userEvent("hi", ts: 10)
        let landed = userEvent("hi", ts: 10, ordinal: 2)
        let reply = assistantEvent("hello", ts: 11, ordinal: 3)
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 1)
            case "GetHistory": return try historyAnswer([message])
            default: return try StubServer.Answer.stream([landed, reply], .silent)
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(await waitUntil { session.transcript.blocks.count >= 2 })
        try await Task.sleep(for: .milliseconds(100))
        #expect(texts(session) == ["hi", "hello"])
        #expect(session.transcript.held.count == 2)
    }

    @Test func aResumeFillsAGapTheStreamCannot() async throws {
        let a = userEvent("A", ts: 1)
        let b = userEvent("B", ts: 2)
        let historyCalls = Counter()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 1)
            case "GetHistory":
                return try historyAnswer(historyCalls.next() == 1 ? [a] : [a, b])
            default: return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(await waitUntil { session.phase == .live && texts(session) == ["A"] })
        #expect(await waitUntil { requests(server, "StreamEvents").count == 1 })
        session.stop()
        #expect(session.phase == .stopped)
        #expect(await waitUntil { server.abandoned == 1 })
        session.start()
        #expect(await waitUntil { session.phase == .live && texts(session) == ["A", "B"] })
        #expect(texts(session) == ["A", "B"])
        #expect(requests(server, "GetHistory").count == 2)
    }

    @Test func aResumePagesBackToOverlap() async throws {
        let heldA = userEvent("A", ts: 1)
        let heldB = userEvent("B", ts: 2)
        let older: [Rafiki_V1_Event] =
            [heldB] + (Int64(3)...129).map { userEvent("e-\($0)", ts: $0) }
        let newest: [Rafiki_V1_Event] =
            (Int64(201)...328).map { userEvent("e-\($0)", ts: $0) }
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 300)
            case "GetHistory":
                let body = try request.message(Rafiki_V1_GetHistoryRequest.self)
                return try historyAnswer(body.hasBefore ? older : newest)
            default: return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", held: [heldA, heldB], policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                session.phase == .live && requests(server, "GetHistory").count == 2
            })
        let historyRequests = requests(server, "GetHistory")
        #expect(historyRequests.count == 2)
        let second = try historyRequest(server, 1)
        #expect(second.hasBefore)
        #expect(second.before.seconds == 201)
        #expect(second.limit == 128)
        let shown = texts(session)
        #expect(shown.count == 257)
        #expect(shown.first == "A")
        #expect(shown[1] == "B")
        #expect(Set(shown).count == 257)
        #expect(shown.last == "e-328")
        #expect(session.transcript.held.count == 257)
    }

    @Test func aResumeWithNoOverlapDiscardsWhatWasHeld() async throws {
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 1127)
            case "GetHistory":
                let body = try request.message(Rafiki_V1_GetHistoryRequest.self)
                let end = body.hasBefore ? Int64(body.before.seconds) - 1 : 1127
                let start = end - 127
                let events = (start...end).map { userEvent("e-\($0)", ts: $0) }
                return try historyAnswer(events)
            default: return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1",
            held: [userEvent("A", ts: 1), userEvent("B", ts: 2)], policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                session.phase == .live && requests(server, "GetHistory").count == 4
            })
        #expect(requests(server, "GetHistory").count == 4)
        let shown = texts(session)
        #expect(shown.count == 512)
        #expect(shown.first == "e-616")
        #expect(shown.last == "e-1127")
        #expect(!shown.contains("A"))
        #expect(!shown.contains("B"))
        #expect(session.transcript.held.count == 512)
        #expect(session.transcript.hasOlder)
    }

    @Test func anInterruptionRereadsHistory() async throws {
        let a = userEvent("A", ts: 1)
        let b = userEvent("B", ts: 2)
        let historyCalls = Counter()
        let streamCalls = Counter()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 0)
            case "GetHistory":
                return try historyAnswer(historyCalls.next() == 1 ? [a] : [a, b])
            default:
                if streamCalls.next() == 1 {
                    return try StubServer.Answer.stream([deltaEvent("part")], .eof)
                }
                return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1",
            policy: policy(initial: .milliseconds(400), max: .milliseconds(400)))
        defer { session.stop() }
        session.start()
        #expect(await waitUntil { session.phase == .reconnecting(attempt: 1) })
        #expect(!session.transcript.blocks.contains { $0.isPartial })
        #expect(texts(session) == ["A"])
        #expect(
            await waitUntil {
                session.phase == .live && texts(session) == ["A", "B"]
                    && requests(server, "StreamEvents").count == 2
            })
        #expect(requests(server, "GetChild").count == 2)
        #expect(requests(server, "GetHistory").count == 2)
        #expect(requests(server, "StreamEvents").count == 2)
    }

    @Test func aCompactionBoundaryRereadsHistoryAtOnce() async throws {
        let a = userEvent("A", ts: 1)
        let b = userEvent("B", ts: 2)
        let historyCalls = Counter()
        let streamCalls = Counter()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 1)
            case "GetHistory":
                return try historyAnswer(historyCalls.next() == 1 ? [a] : [a, b])
            default:
                if streamCalls.next() == 1 {
                    return try StubServer.Answer.stream([compactionEvent()], .silent)
                }
                return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1",
            policy: policy(initial: .seconds(30), max: .seconds(30)))
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil(.seconds(2)) { session.phase == .live && texts(session) == ["A", "B"] })
        #expect(requests(server, "GetHistory").count == 2)
        #expect(requests(server, "GetChild").count == 2)
        #expect(!texts(session).contains { $0.contains("compacted") })
    }

    @Test func aReplayedCompactionBoundaryStopsRestarting() async throws {
        let a = userEvent("A", ts: 1)
        let boundary = compactionEvent(ordinal: 3)
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: nil)
            case "GetHistory": return try historyAnswer([a])
            default: return try StubServer.Answer.stream([boundary], .silent)
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                session.phase == .live && requests(server, "StreamEvents").count == 2
            })
        try await Task.sleep(for: .milliseconds(300))
        #expect(requests(server, "GetHistory").count == 2)
        #expect(requests(server, "StreamEvents").count == 2)
        #expect(session.phase == .live)
        #expect(texts(session) == ["A"])
    }

    @Test func aToolFinishedDuringAReconnectGapIsNotRunning() async throws {
        let call = toolUseEvent(id: "t1", name: "bash", ts: 10)
        let result = toolResultEvent(id: "t1", ts: 11)
        let historyCalls = Counter()
        let streamCalls = Counter()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 0)
            case "GetHistory":
                return try historyAnswer(historyCalls.next() == 1 ? [call] : [call, result])
            default:
                if streamCalls.next() == 1 {
                    return try StubServer.Answer.stream([toolStartEvent("t1")], .eof)
                }
                return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                session.phase == .live && requests(server, "StreamEvents").count == 2
            })
        let toolCall = session.transcript.blocks.first?.toolCalls.first
        #expect(toolCall?.id == "t1")
        #expect(toolCall?.result?.toolUseID == "t1")
        #expect(toolCall?.isRunning == false)
    }

    @Test func aMaxRetriesZeroPolicyStillReconnects() async throws {
        let streamCalls = Counter()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 0)
            case "GetHistory": return try historyAnswer([])
            default:
                if streamCalls.next() == 1 {
                    return try StubServer.Answer.stream([deltaEvent("part")], .eof)
                }
                return silentOpen()
            }
        }
        var followPolicy = policy()
        followPolicy.maxRetries = 0
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: followPolicy)
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                session.phase == .live && requests(server, "StreamEvents").count == 2
            })
        #expect(requests(server, "GetChild").count == 2)
        #expect(requests(server, "GetHistory").count == 2)
    }

    @Test func aTerminalStreamErrorDropsThePartial() async throws {
        let answer = try terminalErrorStream()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 0)
            case "GetHistory": return try historyAnswer([])
            default: return answer
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                if case .failed = session.phase { return true }
                return false
            })
        if case .failed(let error) = session.phase {
            #expect(error.kind == .unauthenticated)
        } else {
            Issue.record("expected a failed phase")
        }
        #expect(!session.transcript.blocks.contains { $0.isPartial })
        #expect(session.transcript.blocks.isEmpty)
    }

    @Test func unauthenticatedFails() async throws {
        let server = try await StubServer { _ in
            try StubServer.Answer.error(401, code: "unauthenticated")
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                if case .failed = session.phase { return true }
                return false
            })
        if case .failed(let error) = session.phase {
            #expect(error.kind == .unauthenticated)
        } else {
            Issue.record("expected a failed phase")
        }
        let seen = server.requests.count
        try await Task.sleep(for: .milliseconds(200))
        #expect(server.requests.count == seen)
    }

    @Test func aDaemonThatIsDownIsRetried() async throws {
        let getChildCalls = Counter()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild":
                if getChildCalls.next() <= 2 { return .proxyError(502) }
                return try childAnswer(latest: 0)
            case "GetHistory": return try historyAnswer([])
            default: return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1",
            policy: policy(initial: .milliseconds(150), max: .milliseconds(150)))
        defer { session.stop() }
        session.start()
        #expect(await waitUntil { session.phase == .reconnecting(attempt: 1) })
        #expect(await waitUntil { session.phase == .reconnecting(attempt: 2) })
        #expect(await waitUntil { session.phase == .live })
        #expect(requests(server, "GetChild").count == 3)
    }

    @Test func startTwiceLeavesOneStream() async throws {
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 0)
            case "GetHistory": return try historyAnswer([])
            default: return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                requests(server, "StreamEvents").count == 1 && session.phase == .live
            })
        session.start()
        #expect(
            await waitUntil {
                requests(server, "StreamEvents").count == 2 && session.phase == .live
            })
        #expect(await waitUntil { server.abandoned == 1 })
        #expect(requests(server, "StreamEvents").count == server.abandoned + 1)
        #expect(requests(server, "GetChild").count == 2)
        #expect(requests(server, "GetHistory").count == 2)
    }

    @Test func stopCancelsTheStream() async throws {
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 0)
            case "GetHistory": return try historyAnswer([])
            default: return try StubServer.Answer.stream([deltaEvent("half")], .silent)
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        session.start()
        #expect(
            await waitUntil {
                requests(server, "StreamEvents").count == 1
                    && session.transcript.blocks.contains { $0.isPartial }
            })
        session.stop()
        #expect(session.phase == .stopped)
        #expect(!session.transcript.blocks.contains { $0.isPartial })
        #expect(await waitUntil { server.abandoned == 1 })
        let seen = server.requests.count
        try await Task.sleep(for: .milliseconds(200))
        #expect(server.requests.count == seen)
        #expect(requests(server, "StreamEvents").count == 1)
    }

    @Test func releasingTheSessionCancelsTheStream() async throws {
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 0)
            case "GetHistory": return try historyAnswer([])
            default: return silentOpen()
            }
        }
        var session: TranscriptSession? = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        session?.start()
        #expect(
            await waitUntil {
                requests(server, "StreamEvents").count == 1 && session?.phase == .live
            })
        session = nil
        #expect(await waitUntil { server.abandoned == 1 })
    }

    @Test func loadOlderPrependsAndEnds() async throws {
        let server = try await StubServer { _ in
            try historyAnswer([userEvent("A", ts: 1), userEvent("B", ts: 2)])
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1",
            held: [userEvent("C", ts: 10), userEvent("D", ts: 11)])
        try await session.loadOlder()
        #expect(texts(session) == ["A", "B", "C", "D"])
        #expect(!session.transcript.hasOlder)
        #expect(!session.isLoadingOlder)
        #expect(session.phase == .stopped)
        let body = try historyRequest(server, 0)
        #expect(body.childID == "c_1")
        #expect(body.hasLimit && body.limit == 128)
        #expect(body.hasBefore && body.before.seconds == 10)
    }

    @Test func loadOlderDiscardsAPageThatARefreshOvertook() async throws {
        let refreshGate = Gate()
        let olderGate = Gate()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 0)
            case "GetHistory":
                let body = try request.message(Rafiki_V1_GetHistoryRequest.self)
                if body.hasBefore {
                    olderGate.hold()
                    return try historyAnswer([userEvent("A", ts: 1), userEvent("B", ts: 2)])
                }
                refreshGate.hold()
                return try historyAnswer([userEvent("X", ts: 5), userEvent("Y", ts: 6)])
            default: return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1",
            held: [userEvent("C", ts: 10), userEvent("D", ts: 11)], policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                session.phase == .refreshing && requests(server, "GetHistory").count == 1
            })
        let older = Task { try await session.loadOlder() }
        #expect(await waitUntil { session.isLoadingOlder })
        refreshGate.open()
        #expect(await waitUntil { session.transcript.oldest?.seconds == 5 })
        olderGate.open()
        try await older.value
        #expect(texts(session) == ["X", "Y"])
        #expect(session.transcript.oldest?.seconds == 5)
        #expect(!session.isLoadingOlder)
    }

    @Test func loadOlderRefusesAnIgnoredBound() async throws {
        let server = try await StubServer { _ in
            try historyAnswer([userEvent("Z", ts: 1), userEvent("A", ts: 10)])
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1",
            held: [userEvent("C", ts: 10), userEvent("D", ts: 11)])
        do {
            try await session.loadOlder()
            Issue.record("expected an internal error")
        } catch let error as RafikiError {
            #expect(
                error == RafikiError(.other(.internalError), message: "the daemon ignored the page bound"))
        } catch {
            Issue.record("unexpected error \(error)")
        }
        #expect(texts(session) == ["C", "D"])
        #expect(!session.isLoadingOlder)
        #expect(session.phase == .stopped)
    }

    @Test func aNotFoundAfterRefreshReconnectsAndRecovers() async throws {
        let a = userEvent("A", ts: 1)
        let childCalls = Counter()
        let streamCalls = Counter()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild":
                if childCalls.next() == 2 {
                    return try StubServer.Answer.error(404, code: "not_found")
                }
                return try childAnswer(latest: 0)
            case "GetHistory": return try historyAnswer([a])
            default:
                if streamCalls.next() == 1 {
                    return try StubServer.Answer.stream([Rafiki_V1_Event](), .eof)
                }
                return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                session.phase == .live && requests(server, "StreamEvents").count == 2
            })
        #expect(texts(session) == ["A"])
        #expect(requests(server, "GetChild").count == 3)
        #expect(requests(server, "GetHistory").count == 2)
    }

    @Test func notFoundFailuresAreBoundedAfterRefresh() async throws {
        let childCalls = Counter()
        let streamCalls = Counter()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild":
                if childCalls.next() == 1 { return try childAnswer(latest: 0) }
                return try StubServer.Answer.error(404, code: "not_found")
            case "GetHistory": return try historyAnswer([userEvent("A", ts: 1)])
            default:
                if streamCalls.next() == 1 {
                    return try StubServer.Answer.stream([Rafiki_V1_Event](), .eof)
                }
                return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1",
            policy: policy(initial: .milliseconds(5), max: .milliseconds(10)))
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                if case .failed = session.phase { return true }
                return false
            })
        if case .failed(let error) = session.phase {
            #expect(error.kind == .other(.notFound))
        } else {
            Issue.record("expected a failed phase")
        }
        #expect(requests(server, "GetChild").count == 7)
        #expect(requests(server, "GetHistory").count == 1)
        try await Task.sleep(for: .milliseconds(100))
        #expect(requests(server, "GetChild").count == 7)
    }

    @Test func aChildWithNoConversationIsFollowedFromItsFirstEvent() async throws {
        let historyCalls = Counter()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 3)
            case "GetHistory":
                // The first message creates the conversation.
                if historyCalls.next() == 1 {
                    return try StubServer.Answer.error(404, code: "not_found")
                }
                return try historyAnswer([userEvent("first", ts: 5), assistantEvent("hello", ts: 6)])
            default:
                return try StubServer.Answer.stream(
                    [userEvent("first", ts: 5, ordinal: 4)], .silent)
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(await waitUntil { session.phase == .live && texts(session) == ["first"] })
        #expect(!session.transcript.hasOlder)
        #expect(try streamRequest(server, 0).cursor.ordinals["c_1"] == -1)
        session.start()
        #expect(await waitUntil { texts(session) == ["first", "hello"] })
    }

    @Test func aFirstOpenNotFoundFailsAtOnce() async throws {
        let server = try await StubServer { _ in
            try StubServer.Answer.error(404, code: "not_found")
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1",
            policy: policy(initial: .milliseconds(5), max: .milliseconds(10)))
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                if case .failed = session.phase { return true }
                return false
            })
        if case .failed(let error) = session.phase {
            #expect(error.kind == .other(.notFound))
        } else {
            Issue.record("expected a failed phase")
        }
        #expect(requests(server, "GetChild").count == 1)
        #expect(requests(server, "GetHistory").isEmpty)
        try await Task.sleep(for: .milliseconds(100))
        #expect(requests(server, "GetChild").count == 1)
    }

    @Test func aNotFoundFollowErrorReconnectsAfterARefresh() async throws {
        let historyCalls = Counter()
        let streamCalls = Counter()
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: 0)
            case "GetHistory":
                return try historyAnswer(
                    historyCalls.next() == 1
                        ? [userEvent("A", ts: 1)]
                        : [userEvent("A", ts: 1), userEvent("B", ts: 2)])
            default:
                if streamCalls.next() == 1 {
                    var answer = StubServer.Answer()
                    answer.headers["Content-Type"] = "application/connect+proto"
                    answer.body = StubServer.Answer.envelope(
                        2,
                        Data("{\"error\":{\"code\":\"not_found\",\"message\":\"gone\"}}".utf8))
                    return answer
                }
                return silentOpen()
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", policy: policy())
        defer { session.stop() }
        session.start()
        #expect(
            await waitUntil {
                session.phase == .live && texts(session) == ["A", "B"]
                    && requests(server, "StreamEvents").count == 2
            })
        #expect(requests(server, "GetChild").count == 2)
    }

    @Test func anInvalidPolicyFailsTheSessionWithoutRequests() async throws {
        let server = try await StubServer { _ in
            try StubServer.Answer.error(500, code: "internal")
        }
        let sharedClient = try client(server)
        let cases: [(String, (inout FollowPolicy) -> Void)] = [
            ("idle zero", { $0.idle = .zero }),
            ("idle negative", { $0.idle = .milliseconds(-1) }),
            ("initialBackoff zero", { $0.initialBackoff = .zero }),
            ("initialBackoff negative", { $0.initialBackoff = .milliseconds(-1) }),
            ("maxBackoff zero", { $0.maxBackoff = .zero }),
            ("maxBackoff negative", { $0.maxBackoff = .milliseconds(-1) }),
        ]
        for (name, configure) in cases {
            var followPolicy = policy()
            configure(&followPolicy)
            let session = TranscriptSession(
                client: sharedClient, childID: "c_1", policy: followPolicy)
            defer { session.stop() }
            session.start()
            #expect(
                await waitUntil {
                    if case .failed = session.phase { return true }
                    return false
                })
            if case .failed(let error) = session.phase {
                #expect(error.kind == .other(.invalidArgument), "\(name)")
            } else {
                Issue.record("\(name): expected a failed phase")
            }
        }
        #expect(server.requests.isEmpty)
    }

    @Test func anOlderReplayIsIgnoredWhenTheHeldPageHasOlder() async throws {
        let page = (100...227).map { userEvent("e-\($0)", ts: Int64($0)) }
        let older = [
            userEvent("old-1", ts: 1, ordinal: 0),
            userEvent("old-2", ts: 2, ordinal: 1),
        ]
        let settled = userEvent("new", ts: 300, ordinal: 2)
        let server = try await StubServer { request in
            switch request.method {
            case "GetChild": return try childAnswer(latest: nil)
            case "GetHistory": return try historyAnswer(page)
            default: return try StubServer.Answer.stream(older + [settled], .silent)
            }
        }
        let session = TranscriptSession(
            client: try client(server), childID: "c_1", held: page, policy: policy())
        defer { session.stop() }
        session.start()
        #expect(await waitUntil { session.phase == .live && texts(session).last == "new" })
        try await Task.sleep(for: .milliseconds(100))
        let shown = texts(session)
        #expect(shown.count == 129)
        #expect(shown.first == "e-100")
        #expect(shown.last == "new")
        #expect(!shown.contains("old-1"))
        #expect(!shown.contains("old-2"))
        #expect(session.transcript.hasOlder)
    }
}
