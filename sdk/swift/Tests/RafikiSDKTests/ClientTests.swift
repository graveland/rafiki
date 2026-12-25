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
        }
        #expect(try server.requests[0].message(Rafiki_V1_GetChildRequest.self).childID == "c_1")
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
}
