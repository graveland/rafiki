// SPDX-License-Identifier: Apache-2.0

import Foundation
import RafikiSDK
import Testing

/// The live-daemon tests: a real `rafikid`, reached over its HTTP listener.
///
/// `test/livefixture/run.sh --swift` builds the daemon, gives it a child with
/// history and runs this suite with `RAFIKI_SDK_TEST_URL`,
/// `RAFIKI_SDK_TEST_TOKEN` and `RAFIKI_SDK_TEST_CHILD_NAME`. The suite runs
/// only when `RAFIKI_SDK_TEST_URL` is set, so `make check-sdk-swift` skips it
/// and needs no daemon.
@Suite(
    .enabled(if: ProcessInfo.processInfo.environment["RAFIKI_SDK_TEST_URL"] != nil)
)
struct LiveTests {
    /// What the driver handed this run.
    private struct Live: Sendable {
        let url: URL
        let token: String
        let childName: String
    }

    private static func live() throws -> Live {
        let environment = ProcessInfo.processInfo.environment
        let address = try #require(
            environment["RAFIKI_SDK_TEST_URL"], "RAFIKI_SDK_TEST_URL is unset")
        let url = try #require(URL(string: address), "RAFIKI_SDK_TEST_URL is not a URL: \(address)")
        let token = try #require(
            environment["RAFIKI_SDK_TEST_TOKEN"], "RAFIKI_SDK_TEST_TOKEN is unset")
        let childName = try #require(
            environment["RAFIKI_SDK_TEST_CHILD_NAME"], "RAFIKI_SDK_TEST_CHILD_NAME is unset")
        return Live(url: url, token: token, childName: childName)
    }

    private func makeClient(_ live: Live, token: String? = nil) throws -> RafikiClient {
        try RafikiClient(baseURL: live.url, token: token ?? live.token)
    }

    /// The one child the driver provisioned, found by its exact name.
    private func historyChild(
        _ client: RafikiClient, named name: String
    ) async throws -> Rafiki_V1_ChildSummary {
        let response = try await client.call {
            await $0.listChildren(request: .with { $0.name = name })
        }
        let matches = response.children.filter { $0.name == name }
        let child = try #require(matches.first, "no child named \(name) on the daemon")
        #expect(matches.count == 1, "expected one child named \(name), found \(matches.count)")
        return child
    }

    @Test func aLiveDaemonListsTheHistoryChild() async throws {
        let live = try Self.live()
        let client = try makeClient(live)
        let child = try await historyChild(client, named: live.childName)
        #expect(!child.childID.isEmpty)
        #expect(child.name == live.childName)
        #expect(child.hasLatestOrdinal)
    }

    @Test func aLiveDaemonRefusesABadToken() async throws {
        let live = try Self.live()
        let client = try makeClient(live, token: "not-a-real-token-\(UUID().uuidString)")
        do {
            _ = try await client.call { await $0.listChildren(request: .init()) }
            Issue.record("the daemon accepted a token it never minted")
        } catch let error as RafikiError {
            #expect(error.kind == .unauthenticated)
        }
    }

    @Test func aLiveHistoryPagesBackwards() async throws {
        let live = try Self.live()
        let client = try makeClient(live)
        let child = try await historyChild(client, named: live.childName)
        let whole = try await client.call {
            await $0.getHistory(request: .with { $0.childID = child.childID })
        }.events
        #expect(whole.count >= 2, "the history child needs at least two durable events")
        var paging = Rafiki_V1_GetHistoryRequest()
        paging.childID = child.childID
        paging.limit = 1
        var paged: [Rafiki_V1_Event] = []
        var nonEmptyPages = 0
        while true {
            let page = try await client.call {
                await $0.getHistory(request: paging)
            }.events
            guard let oldest = page.first else { break }
            nonEmptyPages += 1
            let timestamp = try #require(
                oldest.hasTs ? oldest.ts : nil, "a history event carries ts")
            paged = page + paged
            guard paged.count <= whole.count else {
                Issue.record(
                    "paging returned more events than the whole read: \(paged.count) vs \(whole.count)")
                break
            }
            paging.before = timestamp
        }
        #expect(nonEmptyPages > 1, "limit 1 returned \(nonEmptyPages) page(s) for \(whole.count) events")
        #expect(paged == whole)
    }

    @Test func aLiveStreamOpensAndGoesIdle() async throws {
        let live = try Self.live()
        let client = try makeClient(live)
        let child = try await historyChild(client, named: live.childName)
        let latest = try #require(
            child.hasLatestOrdinal ? child.latestOrdinal : nil,
            "the history child carries no latest ordinal")
        var request = Rafiki_V1_StreamEventsRequest()
        request.subject.child = child.childID
        request.tier = .durable
        // Seed the cursor one ordinal below the latest so the child's latest
        // event replays. URLSession delivers response headers only with the
        // first body byte, and a headers-only open reaches this client as
        // silence until the idle window.
        request.cursor.ordinals = [child.childID: latest - 1]
        var opened: Date?
        var openedFirst = false
        var sawItem = false
        var replayed: [Int32] = []
        do {
            for try await item in client.stream(
                request, idle: .seconds(5), open: { $0.streamEvents() })
            {
                if !sawItem {
                    sawItem = true
                    if case .opened = item { openedFirst = true }
                }
                switch item {
                case .opened(let time): opened = time
                case .message(let event): replayed.append(event.ordinal)
                }
            }
            Issue.record("the stream finished instead of going idle")
        } catch let error as RafikiError {
            #expect(error.kind == .idle)
        }
        #expect(openedFirst)
        #expect(replayed.first == latest)
        let serverTime = try #require(opened, "the stream opened without a server time")
        #expect(abs(serverTime.timeIntervalSinceNow) <= 300)
    }
}
