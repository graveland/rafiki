// SPDX-License-Identifier: Apache-2.0

import Connect
import Foundation
import Testing

@testable import RafikiSDK

@Suite struct ClientTests {
    private func failure(_ server: StubServer) async throws -> RafikiError {
        let client = try RafikiClient(baseURL: server.url, token: nil)
        do {
            _ = try await client.call { await $0.getChild(request: .init()) }
        } catch let error as RafikiError { return error }
        throw RafikiError(.other(.unknown), message: "the call succeeded")
    }

    private func drain(
        _ client: RafikiClient, idle: Duration = .seconds(5)
    ) async throws -> (opened: [Date?], ordinals: [Int32]) {
        var opened: [Date?] = []
        var ordinals: [Int32] = []
        for try await item in client.stream(
            Rafiki_V1_StreamEventsRequest(), idle: idle, open: { $0.streamEvents() })
        {
            switch item {
            case .opened(let time): opened.append(time)
            case .message(let event): ordinals.append(event.ordinal)
            }
        }
        return (opened, ordinals)
    }

    @Test func epochMatchesTheDaemonSource() throws {
        let source = URL(filePath: #filePath).appending(path: "../../../../../pkg/protocol/epoch.go")
        let text = try String(contentsOf: source.standardizedFileURL, encoding: .utf8)
        #expect(text.contains("const Epoch = \(RafikiProtocol.epoch)\n"))
        #expect(text.contains("const EpochHeader = \"\(RafikiProtocol.header)\"\n"))
        #expect(text.contains("const APILevel = \(RafikiProtocol.apiLevel)\n"))
        #expect(text.contains("const APILevelHeader = \"\(RafikiProtocol.apiLevelHeader)\"\n"))
        #expect(text.contains("const MinDaemonLevel = \(RafikiProtocol.minDaemonLevel)\n"))
        #expect(text.contains("const BaseAPILevel = \(RafikiProtocol.baseAPILevel)\n"))
    }

    @Test func unaryAndStreamCarryTheTokenAndEpoch() async throws {
        let server = try await StubServer { request in
            request.method == "GetChild"
                ? try .unary(Rafiki_V1_GetChildResponse.with { $0.child.name = "a" })
                : try .stream([Rafiki_V1_Event.with { $0.ordinal = 3 }], .end)
        }
        let client = try RafikiClient(baseURL: server.url, token: "tok")
        let response = try await client.call { await $0.getChild(request: .with { $0.childID = "c_1" }) }
        #expect(response.child.name == "a")
        let drained = try await drain(client)
        #expect(drained.ordinals == [3])
        #expect(drained.opened == [Date(timeIntervalSince1970: 1_798_113_600)])
        #expect(server.requests.count == 2)
        for request in server.requests {
            #expect(request.headers["authorization"] == "Bearer tok")
            #expect(request.headers["rafiki-protocol"] == String(RafikiProtocol.epoch))
            #expect(request.headers["rafiki-api-level"] == String(RafikiProtocol.apiLevel))
        }
        #expect(try server.requests[0].message(Rafiki_V1_GetChildRequest.self).childID == "c_1")
        #expect(client.daemonAPILevel == RafikiProtocol.apiLevel)
    }

    @Test func noTokenSendsNoAuthorization() async throws {
        let server = try await StubServer { _ in try .unary(Rafiki_V1_GetChildResponse()) }
        for token in [nil, ""] {
            let client = try RafikiClient(baseURL: server.url, token: token)
            _ = try await client.call { await $0.getChild(request: .init()) }
        }
        #expect(server.requests.count == 2)
        #expect(server.requests.allSatisfy { $0.headers["authorization"] == nil })
    }

    @Test func anotherEpochIsAMismatchOnBothCodecs() async throws {
        let server = try await StubServer { request in
            var answer: StubServer.Answer =
                request.method == "GetChild"
                ? try .error(400, code: "failed_precondition")
                : try .stream([Rafiki_V1_Event](), .end)
            answer.headers["Rafiki-Protocol"] = "9"
            return answer
        }
        #expect(try await failure(server).kind == .epochMismatch(daemon: 9))
        let client = try RafikiClient(baseURL: server.url, token: nil)
        await #expect { _ = try await drain(client) } throws: {
            ($0 as? RafikiError)?.kind == .epochMismatch(daemon: 9)
        }
    }

    @Test func aSuccessWithoutAnEpochIsAMismatch() async throws {
        let server = try await StubServer { _ in
            var answer = try StubServer.Answer.unary(Rafiki_V1_GetChildResponse())
            answer.headers["Rafiki-Protocol"] = nil
            return answer
        }
        #expect(try await failure(server).kind == .epochMismatch(daemon: nil))
    }

    @Test func aProxyErrorIsUnavailableOnBothCodecs() async throws {
        let server = try await StubServer { _ in .proxyError(502) }
        #expect(try await failure(server).kind == .unavailable)
        let client = try RafikiClient(baseURL: server.url, token: nil)
        await #expect { _ = try await drain(client) } throws: {
            ($0 as? RafikiError)?.kind == .unavailable
        }
        #expect(client.daemonAPILevel == nil, "a proxy response records no daemon level")
    }

    @Test func daemonAPILevelIsNilBeforeTheFirstResponse() async throws {
        let server = try await StubServer { _ in try .unary(Rafiki_V1_GetChildResponse()) }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        #expect(client.daemonAPILevel == nil)
        _ = try await client.call { await $0.getChild(request: .init()) }
        #expect(client.daemonAPILevel == RafikiProtocol.apiLevel)
    }

    @Test func aDaemonWithNoAPILevelHeaderIsTheBaseLevel() async throws {
        let server = try await StubServer { _ in
            var answer = try StubServer.Answer.unary(Rafiki_V1_GetChildResponse())
            answer.headers["Rafiki-Api-Level"] = nil
            return answer
        }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        _ = try await client.call { await $0.getChild(request: .init()) }
        #expect(client.daemonAPILevel == RafikiProtocol.baseAPILevel)
    }

    @Test func aDaemonFarAboveTheMinimumAPILevelIsServed() async throws {
        let server = try await StubServer { _ in
            var answer = try StubServer.Answer.unary(Rafiki_V1_GetChildResponse())
            answer.headers["Rafiki-Api-Level"] = "2147483647"
            return answer
        }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        _ = try await client.call { await $0.getChild(request: .init()) }
        #expect(client.daemonAPILevel == 2_147_483_647)
    }

    @Test func aDaemonBelowTheMinimumAPILevelIsRefusedOnBothCodecs() async throws {
        let server = try await StubServer { request in
            var answer: StubServer.Answer =
                request.method == "GetChild"
                ? try .unary(Rafiki_V1_GetChildResponse())
                : try .stream([Rafiki_V1_Event](), .end)
            answer.headers["Rafiki-Api-Level"] = "7"
            return answer
        }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        await #expect {
            _ = try await client.call { await $0.getChild(request: .init()) }
        } throws: {
            guard let error = $0 as? RafikiError else { return false }
            return error.kind == .apiLevelTooOld(daemon: 7)
                && error.message.contains("upgrade the daemon")
                && error.message.contains(String(RafikiProtocol.minDaemonLevel))
        }
        #expect(client.daemonAPILevel == 7)
        await #expect { _ = try await drain(client) } throws: {
            ($0 as? RafikiError)?.kind == .apiLevelTooOld(daemon: 7)
        }
    }

    @Test func aMalformedAPILevelIsRefused() async throws {
        let server = try await StubServer { _ in
            var answer = try StubServer.Answer.unary(Rafiki_V1_GetChildResponse())
            answer.headers["Rafiki-Api-Level"] = "abc"
            return answer
        }
        let error = try await failure(server)
        #expect(error.kind == .apiLevelTooOld(daemon: 0))
        #expect(error.message.contains("upgrade the daemon"))
    }

    @Test func aRefusalKeepsItsCodeAndReason() async throws {
        let server = try await StubServer { _ in
            try .error(400, code: "failed_precondition", reason: "question_stale")
        }
        let error = try await failure(server)
        #expect(error.kind == .other(.failedPrecondition))
        #expect(error.reason == "question_stale")
    }

    @Test func unauthenticatedOnBothCodecs() async throws {
        let server = try await StubServer { _ in try .error(401, code: "unauthenticated") }
        #expect(try await failure(server).kind == .unauthenticated)
        let client = try RafikiClient(baseURL: server.url, token: nil)
        await #expect { _ = try await drain(client) } throws: {
            ($0 as? RafikiError)?.kind == .unauthenticated
        }
    }

    @Test func aRedirectIsNotFollowed() async throws {
        let other = try await StubServer { _ in try .unary(Rafiki_V1_GetChildResponse()) }
        let target = other.url.absoluteString
        let server = try await StubServer { _ in
            StubServer.Answer(status: 307, headers: ["Location": target])
        }
        let client = try RafikiClient(baseURL: server.url, token: "tok")
        await #expect(throws: RafikiError.self) {
            _ = try await client.call { await $0.getChild(request: .init()) }
        }
        await #expect(throws: RafikiError.self) { _ = try await drain(client) }
        #expect(server.requests.count == 2)
        #expect(other.requests.isEmpty)
    }

    @Test func aStreamCutShortIsUnavailable() async throws {
        let server = try await StubServer { _ in
            try .stream([Rafiki_V1_Event.with { $0.ordinal = 1 }], .eof)
        }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        await #expect { _ = try await drain(client) } throws: {
            ($0 as? RafikiError)?.kind == .unavailable
        }
    }

    @Test func aQuietStreamIsIdleAndIsCancelled() async throws {
        let server = try await StubServer { _ in try .stream([Rafiki_V1_Event](), .silent) }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        await #expect { _ = try await drain(client, idle: .milliseconds(150)) } throws: {
            ($0 as? RafikiError)?.kind == .idle
        }
        #expect(await eventually { server.abandoned == 1 })
    }

    @Test func aSlowStreamKeepsItsIdleClockCurrentWithBytes() async throws {
        let server = try await SlowStreamServer(
            body: try eventStreamBody([5], padding: 120), pieces: 8, interval: 0.1)
        let client = try RafikiClient(baseURL: server.url, token: nil)
        var ordinals: [Int32] = []
        for try await item in client.stream(
            Rafiki_V1_StreamEventsRequest(), idle: .milliseconds(600), open: { $0.streamEvents() })
        {
            if case .message(let event) = item { ordinals.append(event.ordinal) }
        }
        #expect(ordinals == [5])
        #expect(server.requests == 1)
    }

    @Test func aStreamKeepsItsClientAlive() async throws {
        let server = try await SlowStreamServer(
            body: try eventStreamBody([7]), pieces: 1, interval: 0, delay: 0.2)
        let stream = try openStream(server, idle: .seconds(2))
        var ordinals: [Int32] = []
        for try await item in stream {
            if case .message(let event) = item { ordinals.append(event.ordinal) }
        }
        #expect(ordinals == [7])
        #expect(server.requests == 1)
    }

    @Test func callsAfterShutdownAreCanceled() async throws {
        let server = try await StubServer { _ in try .unary(Rafiki_V1_GetChildResponse()) }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        client.shutdown()
        await #expect { _ = try await client.call { await $0.getChild(request: .init()) } } throws: {
            ($0 as? RafikiError)?.kind == .other(.canceled)
        }
        await #expect { _ = try await drain(client) } throws: {
            ($0 as? RafikiError)?.kind == .other(.canceled)
        }
        #expect(server.requests.isEmpty)
    }

    @Test func cancellingAStreamBeforeItsRequestSendsCompletesItsResults() async throws {
        let client = try RafikiClient(baseURL: URL(string: "http://127.0.0.1:1")!, token: nil)
        let source = client.control.streamEvents()
        let box = ResultBox<[StreamResult<Rafiki_V1_Event>]>()
        let collector = Task {
            var results: [StreamResult<Rafiki_V1_Event>] = []
            for await result in source.results() { results.append(result) }
            box.set(results)
        }
        let cancelled = ResultBox<Bool>()
        let canceller = Task {
            do {
                try await Task.sleep(for: .seconds(10))
            } catch {
                cancelled.set(Task.isCancelled)
                source.cancel()
            }
        }
        canceller.cancel()
        await canceller.value
        #expect(cancelled.value == true)
        let finished = await eventually(.seconds(2)) { box.value != nil }
        collector.cancel()
        #expect(finished)
        let results = box.value ?? []
        #expect(results.count == 1)
        if let first = results.first, case .complete(let code, let error, _) = first {
            #expect(code == .canceled)
            #expect((error as? ConnectError)?.code == .canceled)
        } else {
            Issue.record("expected one complete result, got \(results)")
        }
    }

    @Test func theStreamCancellerCancelsTasksAddedBeforeAndAfterCancel() async {
        let before = TaskCanceller()
        let registered = Task {
            _ = try? await Task.sleep(for: .seconds(1))
        }
        before.add(registered)
        before.cancel()
        await registered.value
        #expect(registered.isCancelled)

        let after = TaskCanceller()
        after.cancel()
        let late = Task {
            _ = try? await Task.sleep(for: .seconds(1))
        }
        after.add(late)
        await late.value
        #expect(late.isCancelled)
    }

    @Test func aCanceledResponseIsAnErrorWhenTheTaskIsNotCancelled() async throws {
        let server = try await StubServer { _ in try .error(499, code: "canceled") }
        let error = try await failure(server)
        #expect(error.kind == .other(.canceled))
    }

    @Test func invalidAddressesHideCredentialsAndQuery() {
        let addresses = [
            "https://user:secret@example.com",
            "https://example.com?token=secret",
            "https://user:secret@example.com?token=secret",
            "http://user:secret@example.com",
            "https://:secret@example.com",
            "https://secret@example.com",
            "https://user%3Asecret@example.com",
            "https://user:secret%40example.com@example.com",
            "user:secret@example.com",
            "https:/user:secret@example.com",
            "user:secret@example.com:8035",
            "https:user:secret@example.com",
            "user%3Asecret%40example.com",
            "https:///user:secret@example.com",
        ]
        for address in addresses {
            do {
                _ = try RafikiClient(baseURL: URL(string: address)!, token: nil)
                Issue.record("\(address) should be refused")
            } catch let error as RafikiError {
                #expect(error.kind == .invalidURL)
                #expect(!error.message.contains("secret"))
            } catch {
                Issue.record("\(address) threw \(error)")
            }
        }
    }

    @Test func leavingAStreamCancelsTheRequest() async throws {
        let server = try await StubServer { _ in
            try .stream([Rafiki_V1_Event.with { $0.ordinal = 1 }], .silent)
        }
        let client = try RafikiClient(baseURL: server.url, token: nil)
        for try await item in client.stream(
            Rafiki_V1_StreamEventsRequest(), idle: .seconds(30), open: { $0.streamEvents() })
        {
            if case .message = item { break }
        }
        #expect(await eventually { server.abandoned == 1 })
    }

    @Test(arguments: [
        ("https://rafiki.example.com", true), ("https://example.com/rafiki", true),
        ("http://127.0.0.1:8035", true), ("http://localhost:8035", true), ("http://[::1]:8035", true),
        ("http://rafiki.example.com", false), ("http://127.0.0.1.example.com", false),
        ("ftp://example.com", false), ("https://", false), ("https://example.com?x=1", false),
        ("https://user@example.com", false),
    ])
    func addressRules(_ address: String, allowed: Bool) {
        let client = try? RafikiClient(baseURL: URL(string: address)!, token: nil)
        #expect((client != nil) == allowed)
    }

    private func eventStreamBody(_ ordinals: [Int32], padding: Int = 0) throws -> Data {
        var body = Data()
        for ordinal in ordinals {
            let event = try Rafiki_V1_Event.with {
                $0.ordinal = ordinal
                if padding > 0 { $0.childID = String(repeating: "x", count: padding) }
            }.serializedData()
            body += StubServer.Answer.envelope(0, event)
        }
        body += StubServer.Answer.envelope(2, Data("{}".utf8))
        return body
    }

    /// Opens a stream from a client that is released as this returns.
    private func openStream(
        _ server: SlowStreamServer, idle: Duration
    ) throws -> AsyncThrowingStream<StreamItem<Rafiki_V1_Event>, Error> {
        let client = try RafikiClient(baseURL: server.url, token: nil)
        return client.stream(
            Rafiki_V1_StreamEventsRequest(), idle: idle, open: { $0.streamEvents() })
    }
}

private final class ResultBox<Value: Sendable>: @unchecked Sendable {
    private let lock = NSLock()
    private var stored: Value?
    var value: Value? { lock.withLock { stored } }
    func set(_ value: Value) { lock.withLock { stored = value } }
}
