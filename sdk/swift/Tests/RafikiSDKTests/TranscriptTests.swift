// SPDX-License-Identifier: Apache-2.0

import Foundation
import SwiftProtobuf
import Testing

@testable import RafikiSDK

private func timestamp(_ seconds: Int64, _ nanos: Int32 = 0) -> Google_Protobuf_Timestamp {
    var value = Google_Protobuf_Timestamp()
    value.seconds = seconds
    value.nanos = nanos
    return value
}

private func protoDuration(seconds: Int64, nanos: Int32) -> Google_Protobuf_Duration {
    var value = Google_Protobuf_Duration()
    value.seconds = seconds
    value.nanos = nanos
    return value
}

private func textBlock(_ text: String, injectedKind: String = "") -> Rafiki_V1_ContentBlock {
    Rafiki_V1_ContentBlock.with {
        $0.text = Rafiki_V1_TextBlock.with { $0.text = text }
        $0.injectedKind = injectedKind
    }
}

private func thinkingBlock(_ thinking: String) -> Rafiki_V1_ContentBlock {
    Rafiki_V1_ContentBlock.with {
        $0.thinking = Rafiki_V1_ThinkingBlock.with { $0.thinking = thinking }
    }
}

private func toolUseBlock(_ id: String, _ name: String = "bash", input: String = "{}")
    -> Rafiki_V1_ContentBlock
{
    Rafiki_V1_ContentBlock.with {
        $0.toolUse = Rafiki_V1_ToolUseBlock.with {
            $0.id = id
            $0.name = name
            $0.inputJson = input
        }
    }
}

private func toolResultBlock(
    _ toolUseID: String, content: [Rafiki_V1_ContentBlock] = [], isError: Bool = false,
    startedAt: Google_Protobuf_Timestamp? = nil, endedAt: Google_Protobuf_Timestamp? = nil
) -> Rafiki_V1_ContentBlock {
    Rafiki_V1_ContentBlock.with {
        $0.toolResult = Rafiki_V1_ToolResultBlock.with {
            $0.toolUseID = toolUseID
            $0.content = content
            $0.isError = isError
            if let startedAt { $0.startedAt = startedAt }
            if let endedAt { $0.endedAt = endedAt }
        }
    }
}

private func userEvent(
    _ content: [Rafiki_V1_ContentBlock], injected: [Rafiki_V1_ContentBlock] = [],
    ts: Google_Protobuf_Timestamp? = nil, messageID: String = ""
) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.userMessage = Rafiki_V1_UserMessage.with { message in
            message.content = content
            message.injected = injected
            message.messageID = messageID
        }
        if let ts { event.ts = ts }
    }
}

private func assistantEvent(
    _ content: [Rafiki_V1_ContentBlock], ts: Google_Protobuf_Timestamp? = nil, costUSD: Double? = nil
) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.assistantMessage = Rafiki_V1_AssistantMessage.with { message in
            message.content = content
            if let costUSD { message.costUsd = costUSD }
        }
        if let ts { event.ts = ts }
    }
}

private func systemEvent(_ content: [Rafiki_V1_ContentBlock], ts: Google_Protobuf_Timestamp? = nil)
    -> Rafiki_V1_Event
{
    Rafiki_V1_Event.with { event in
        event.systemMessage = Rafiki_V1_SystemMessage.with { message in
            message.content = content
        }
        if let ts { event.ts = ts }
    }
}

private func warningEvent(_ message: String) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.warning = Rafiki_V1_WarningEvent.with { $0.message = message }
    }
}

private func errorEvent(_ message: String) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.error = Rafiki_V1_ErrorEvent.with { $0.message = message }
    }
}

private func compactionEvent(trigger: String = "compact", summary: String = "") -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.compactionBoundary = Rafiki_V1_CompactionBoundary.with {
            $0.trigger = trigger
            $0.summary = summary
        }
    }
}

private func deltaEvent(text: String) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.contentBlockDelta = Rafiki_V1_ContentBlockDelta.with { $0.text = text }
    }
}

private func thinkingDeltaEvent(_ thinking: String) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.contentBlockDelta = Rafiki_V1_ContentBlockDelta.with { $0.thinking = thinking }
    }
}

private func inputJSONDeltaEvent(_ json: String) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.contentBlockDelta = Rafiki_V1_ContentBlockDelta.with { $0.inputJson = json }
    }
}

private func toolStartEvent(_ id: String, name: String = "") -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.toolExecutionStart = Rafiki_V1_ToolExecutionStart.with {
            $0.toolUseID = id
            $0.name = name
        }
    }
}

private func toolEndEvent(
    _ id: String, isError: Bool = false, duration: Google_Protobuf_Duration? = nil
) -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.toolExecutionEnd = Rafiki_V1_ToolExecutionEnd.with {
            $0.toolUseID = id
            $0.isError = isError
            if let duration { $0.duration = duration }
        }
    }
}

private func turnEndEvent() -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.turnEnd = Rafiki_V1_TurnEnd.with { $0.turnID = "turn-1" }
    }
}

private func childExitedEvent() -> Rafiki_V1_Event {
    Rafiki_V1_Event.with { event in
        event.childExited = Rafiki_V1_ChildExited.with { $0.childID = "c_1" }
    }
}

private func texts(_ events: [Rafiki_V1_Event]) -> [String] {
    events.map { event in
        switch event.payload {
        case .userMessage(let message)?:
            return message.content.compactMap { $0.block }.compactMap { block -> String? in
                if case .text(let text) = block { return text.text }
                return nil
            }.joined()
        case .assistantMessage(let message)?:
            return message.content.compactMap { $0.block }.compactMap { block -> String? in
                if case .text(let text) = block { return text.text }
                return nil
            }.joined()
        default:
            return ""
        }
    }
}

@Suite struct TranscriptTests {
    @Test func aRepeatedMessageWithANewTimestampIsKept() {
        var transcript = Transcript()
        transcript.apply(userEvent([textBlock("continue")], ts: timestamp(1)))
        transcript.apply(userEvent([textBlock("continue")], ts: timestamp(2)))
        #expect(transcript.blocks.count == 2)
        #expect(transcript.blocks.map(\.text) == ["continue", "continue"])
        #expect(transcript.held.count == 2)
    }

    @Test func theLiveCopyOfAHeldMessageIsDropped() {
        var transcript = Transcript(held: [
            userEvent([textBlock("hi")], ts: timestamp(1)),
            assistantEvent([textBlock("hello")], ts: timestamp(2), costUSD: 0.5),
        ])
        transcript.apply(userEvent([textBlock("hi")], ts: timestamp(1), messageID: "inbox-1"))
        transcript.apply(assistantEvent([textBlock("hello")], ts: timestamp(2), costUSD: 0.9))
        #expect(transcript.held.count == 2)
        #expect(transcript.blocks.count == 2)
        #expect(transcript.blocks[1].costUSD == 0.5)
    }

    @Test func messagesWithoutATimestampAreNeverMatched() {
        var transcript = Transcript()
        transcript.apply(userEvent([textBlock("hi")]))
        transcript.apply(userEvent([textBlock("hi")]))
        #expect(transcript.blocks.count == 2)

        var zero = Transcript(held: [userEvent([textBlock("hi")], ts: timestamp(0))])
        zero.apply(userEvent([textBlock("hi")], ts: timestamp(0)))
        #expect(zero.blocks.count == 2)
    }

    @Test func sameTimestampDifferentContentAreBothKept() {
        var transcript = Transcript()
        transcript.apply(userEvent([textBlock("first")], ts: timestamp(1)))
        transcript.apply(userEvent([textBlock("second")], ts: timestamp(1)))
        #expect(transcript.blocks.map(\.text) == ["first", "second"])
        #expect(Set(transcript.blocks.map(\.id)).count == transcript.blocks.count)
    }

    @Test func blocksSharingATimestampAndRoleGetDistinctBlockIDs() {
        var transcript = Transcript()
        let ts = timestamp(7)
        transcript.apply(userEvent([textBlock("a")], ts: ts))
        transcript.apply(assistantEvent([textBlock("b")], ts: ts))
        transcript.apply(userEvent([textBlock("c")], ts: ts))
        transcript.apply(systemEvent([textBlock("s")], ts: ts))
        transcript.apply(
            userEvent(
                [textBlock("d")], injected: [textBlock("n1"), textBlock("n2")], ts: ts))
        #expect(
            transcript.blocks.map(\.id) == [
                "7.0.user.0/0",
                "7.0.assistant.0/0",
                "7.0.user.1/0",
                "7.0.system.0/0",
                "7.0.user.2/0",
                "7.0.user.2/1",
                "7.0.user.2/2",
            ])
        #expect(Set(transcript.blocks.map(\.id)).count == transcript.blocks.count)
    }

    @Test func aLongHistoryFoldsEveryBlockWithUniqueIDs() {
        let count = 2000
        var held: [Rafiki_V1_Event] = []
        for index in 0..<count {
            held.append(assistantEvent([textBlock("m\(index)")], ts: timestamp(100)))
        }
        let transcript = Transcript(held: held)
        #expect(transcript.blocks.count == count)
        #expect(Set(transcript.blocks.map(\.id)).count == count)
        #expect(transcript.blocks.first?.text == "m0")
        #expect(transcript.blocks.last?.text == "m\(count - 1)")
        #expect(transcript.foldOperations == count)
    }

    @Test func retractedTailIsReplaced() {
        var transcript = Transcript(held: [
            userEvent([textBlock("A")], ts: timestamp(1)),
            userEvent([textBlock("B")], ts: timestamp(2)),
            userEvent([textBlock("C")], ts: timestamp(3)),
        ])
        #expect(transcript.hasOlder)
        #expect(transcript.oldest?.seconds == 1)
        let page = [
            userEvent([textBlock("B")], ts: timestamp(2)),
            userEvent([textBlock("D")], ts: timestamp(4)),
        ]
        let replaced = transcript.replaceTail(with: page, reachesStart: false)
        #expect(replaced)
        #expect(transcript.hasOlder)
        #expect(transcript.oldest?.seconds == 1)
        #expect(texts(transcript.held) == ["A", "B", "D"])
        #expect(transcript.blocks.map(\.text) == ["A", "B", "D"])
        #expect(transcript.held.count == 3)
    }

    @Test func aPageWithNoOverlapChangesNothing() {
        var transcript = Transcript(held: [
            userEvent([textBlock("A")], ts: timestamp(1)),
            userEvent([textBlock("B")], ts: timestamp(2)),
        ])
        let heldBefore = transcript.held
        let blocksBefore = transcript.blocks
        let page = [
            userEvent([textBlock("C")], ts: timestamp(3)),
            userEvent([textBlock("D")], ts: timestamp(4)),
        ]
        let replaced = transcript.replaceTail(with: page, reachesStart: false)
        #expect(!replaced)
        #expect(transcript.held == heldBefore)
        #expect(transcript.blocks == blocksBefore)
    }

    @Test func aPageReachingTheStartReplacesEverything() {
        var transcript = Transcript(held: [
            userEvent([textBlock("A")], ts: timestamp(3)),
            userEvent([textBlock("B")], ts: timestamp(4)),
        ])
        let page = [
            userEvent([textBlock("X")], ts: timestamp(1)),
            userEvent([textBlock("Y")], ts: timestamp(2)),
        ]
        let replaced = transcript.replaceTail(with: page, reachesStart: true)
        #expect(replaced)
        #expect(!transcript.hasOlder)
        #expect(transcript.oldest?.seconds == 1)
        #expect(transcript.blocks.map(\.text) == ["X", "Y"])
        #expect(transcript.held.count == 2)

        var empty = Transcript()
        let first = empty.replaceTail(with: page, reachesStart: false)
        #expect(first)
        #expect(empty.hasOlder)
        #expect(empty.oldest?.seconds == 1)
        #expect(empty.blocks.map(\.text) == ["X", "Y"])

        var all = Transcript(held: [userEvent([textBlock("old")], ts: timestamp(9))])
        all.replaceAll(with: page, reachesStart: false)
        #expect(all.hasOlder)
        #expect(all.blocks.map(\.text) == ["X", "Y"])
        all.replaceAll(with: page, reachesStart: true)
        #expect(!all.hasOlder)
    }

    @Test func aFoundReplaceTailOverlapKeepsHasOlderUnchanged() {
        var transcript = Transcript()
        transcript.replaceAll(
            with: [
                userEvent([textBlock("A")], ts: timestamp(1)),
                userEvent([textBlock("B")], ts: timestamp(2)),
            ], reachesStart: true)
        #expect(!transcript.hasOlder)
        let page = [
            userEvent([textBlock("B")], ts: timestamp(2)),
            userEvent([textBlock("C")], ts: timestamp(3)),
        ]
        let replaced = transcript.replaceTail(with: page, reachesStart: false)
        #expect(replaced)
        #expect(!transcript.hasOlder)
        #expect(texts(transcript.held) == ["A", "B", "C"])
    }

    @Test func prependSetsHasOlderFromReachesStart() {
        var transcript = Transcript(held: [userEvent([textBlock("B")], ts: timestamp(2))])
        transcript.prepend(
            [userEvent([textBlock("A")], ts: timestamp(1))], reachesStart: false)
        #expect(transcript.hasOlder)
        #expect(texts(transcript.held) == ["A", "B"])
        transcript.prepend([userEvent([textBlock("Z")], ts: timestamp(0))], reachesStart: true)
        #expect(!transcript.hasOlder)
        #expect(texts(transcript.held) == ["Z", "A", "B"])
    }

    @Test func blockIDsSurviveARebuild() {
        var transcript = Transcript(held: [
            userEvent(
                [textBlock("hi")], injected: [textBlock("note", injectedKind: "jobs")],
                ts: timestamp(10)),
            assistantEvent([textBlock("hello")], ts: timestamp(11)),
        ])
        let before = Dictionary(uniqueKeysWithValues: transcript.blocks.map { ($0.text, $0.id) })
        transcript.prepend(
            [userEvent([textBlock("earlier")], ts: timestamp(5))], reachesStart: false)
        let after = Dictionary(uniqueKeysWithValues: transcript.blocks.map { ($0.text, $0.id) })
        for (text, id) in before {
            #expect(after[text] == id)
        }
        #expect(transcript.blocks.count == 4)
    }

    @Test func aResultOnANewerPageAttachesWhenItsCallLoads() {
        var transcript = Transcript(held: [
            userEvent(
                [toolResultBlock("t1", content: [textBlock("out")], isError: true)],
                ts: timestamp(20))
        ])
        #expect(transcript.blocks.isEmpty)
        transcript.prepend(
            [assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(10))], reachesStart: false)
        let call = transcript.blocks.first?.toolCalls.first
        #expect(call?.id == "t1")
        #expect(call?.result?.toolUseID == "t1")
        #expect(call?.isError == true)
    }

    @Test func toolTimingSurvivesPrepend() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(10))
        ])
        transcript.apply(toolStartEvent("t1", name: "bash"))
        transcript.apply(
            toolEndEvent("t1", duration: protoDuration(seconds: 1, nanos: 500_000_000)))
        let expected: Duration = .seconds(1) + .milliseconds(500)
        #expect(transcript.blocks[0].toolCalls[0].duration == expected)
        transcript.prepend(
            [userEvent([textBlock("earlier")], ts: timestamp(5))], reachesStart: false)
        let call = transcript.blocks[1].toolCalls[0]
        #expect(call.id == "t1")
        #expect(call.duration == expected)
        #expect(!call.isRunning)
        #expect(transcript.hasOlder)
        #expect(transcript.oldest?.seconds == 5)
    }

    @Test func partialTextIsReplacedByItsMessage() {
        var transcript = Transcript()
        transcript.apply(deltaEvent(text: "hel"))
        transcript.apply(deltaEvent(text: "lo"))
        transcript.apply(thinkingDeltaEvent("hmm"))
        #expect(transcript.blocks.count == 1)
        #expect(transcript.blocks[0].isPartial)
        #expect(transcript.blocks[0].id == "partial")
        #expect(transcript.blocks[0].text == "hello")
        #expect(transcript.blocks[0].thinking == "hmm")
        transcript.apply(assistantEvent([textBlock("hello")], ts: timestamp(1)))
        #expect(transcript.blocks.count == 1)
        #expect(!transcript.blocks[0].isPartial)
        #expect(transcript.blocks[0].text == "hello")
        #expect(transcript.blocks[0].id != "partial")
    }

    @Test func partialTextIsDroppedAtTurnEnd() {
        var transcript = Transcript()
        transcript.apply(deltaEvent(text: "half"))
        #expect(transcript.blocks.count == 1)
        transcript.apply(turnEndEvent())
        #expect(transcript.blocks.isEmpty)
        #expect(transcript.held.isEmpty)
    }

    @Test func childExitDropsThePartialBlock() {
        var transcript = Transcript(held: [userEvent([textBlock("hi")], ts: timestamp(1))])
        transcript.apply(deltaEvent(text: "half"))
        #expect(transcript.blocks.count == 2)
        #expect(transcript.blocks.last?.isPartial == true)
        transcript.apply(childExitedEvent())
        #expect(transcript.blocks.count == 1)
        #expect(!transcript.blocks[0].isPartial)
    }

    @Test func replaceTailDropsThePartialBlock() {
        var transcript = Transcript(held: [userEvent([textBlock("A")], ts: timestamp(1))])
        transcript.apply(deltaEvent(text: "half"))
        #expect(transcript.blocks.last?.isPartial == true)
        let page = [
            userEvent([textBlock("A")], ts: timestamp(1)),
            userEvent([textBlock("B")], ts: timestamp(2)),
        ]
        let replaced = transcript.replaceTail(with: page, reachesStart: false)
        #expect(replaced)
        #expect(transcript.blocks.map(\.text) == ["A", "B"])
        #expect(transcript.blocks.filter { $0.isPartial }.isEmpty)
    }

    @Test func replaceAllDropsThePartialBlock() {
        var transcript = Transcript(held: [userEvent([textBlock("A")], ts: timestamp(1))])
        transcript.apply(deltaEvent(text: "half"))
        #expect(transcript.blocks.last?.isPartial == true)
        transcript.replaceAll(
            with: [userEvent([textBlock("X")], ts: timestamp(3))], reachesStart: false)
        #expect(transcript.blocks.count == 1)
        #expect(!transcript.blocks[0].isPartial)
        #expect(transcript.blocks[0].text == "X")
    }

    @Test func prependKeepsThePartialBlock() {
        var transcript = Transcript(held: [userEvent([textBlock("B")], ts: timestamp(2))])
        transcript.apply(deltaEvent(text: "half"))
        #expect(transcript.blocks.last?.isPartial == true)
        transcript.prepend(
            [userEvent([textBlock("A")], ts: timestamp(1))], reachesStart: false)
        #expect(transcript.blocks.count == 3)
        #expect(transcript.blocks.last?.isPartial == true)
        #expect(transcript.blocks.last?.text == "half")
    }

    @Test func anAlreadyHeldAssistantMessageStillClearsThePartial() {
        var transcript = Transcript(held: [assistantEvent([textBlock("done")], ts: timestamp(1))])
        transcript.apply(deltaEvent(text: "partial"))
        #expect(transcript.blocks.count == 2)
        #expect(transcript.blocks.last?.isPartial == true)
        transcript.apply(assistantEvent([textBlock("done")], ts: timestamp(1)))
        #expect(transcript.blocks.count == 1)
        #expect(transcript.blocks[0].text == "done")
        #expect(transcript.held.count == 1)
    }

    @Test func aSteerDuringStreamingLandsAboveThePartial() {
        var transcript = Transcript()
        transcript.apply(deltaEvent(text: "a"))
        transcript.apply(userEvent([textBlock("steer")], ts: timestamp(1)))
        #expect(transcript.blocks.count == 2)
        #expect(transcript.blocks[0].kind == .user)
        #expect(transcript.blocks[0].text == "steer")
        #expect(transcript.blocks[1].isPartial)
        #expect(transcript.blocks[1].id == "partial")
        #expect(transcript.blocks[1].text == "a")
        transcript.apply(deltaEvent(text: "b"))
        #expect(transcript.blocks.count == 2)
        #expect(transcript.blocks[1].id == "partial")
        #expect(transcript.blocks[1].text == "ab")
    }

    @Test func anInputJSONDeltaOpensNoBlock() {
        var transcript = Transcript()
        transcript.apply(inputJSONDeltaEvent("{\"cmd\":"))
        #expect(transcript.blocks.isEmpty)
        transcript.apply(deltaEvent(text: "x"))
        transcript.apply(inputJSONDeltaEvent("1}"))
        #expect(transcript.blocks.count == 1)
        #expect(transcript.blocks[0].text == "x")
    }

    @Test func injectedBlocksComeBeforeTheUserText() {
        var transcript = Transcript()
        transcript.apply(
            userEvent(
                [textBlock("hello")],
                injected: [textBlock("note"), textBlock("job exit", injectedKind: "jobs")],
                ts: timestamp(1)))
        #expect(transcript.blocks.count == 3)
        #expect(transcript.blocks.map(\.kind) == [.system, .system, .user])
        #expect(transcript.blocks.map(\.text) == ["note", "job exit", "hello"])
        #expect(transcript.blocks[0].injectedKind == nil)
        #expect(transcript.blocks[1].injectedKind == "jobs")
        #expect(transcript.blocks[2].injectedKind == nil)
        #expect(Set(transcript.blocks.map(\.id)).count == transcript.blocks.count)
    }

    @Test func anInjectedOnlyMessageHasNoUserBlock() {
        var transcript = Transcript()
        transcript.apply(
            userEvent([], injected: [textBlock("note", injectedKind: "jobs")], ts: timestamp(1)))
        #expect(transcript.blocks.count == 1)
        #expect(transcript.blocks[0].kind == .system)
        #expect(transcript.blocks[0].text == "note")
        #expect(transcript.blocks[0].injectedKind == "jobs")
    }

    @Test func aToolResultOnlyMessageHasNoBlock() {
        var transcript = Transcript()
        transcript.apply(userEvent([toolResultBlock("t1")], ts: timestamp(1)))
        #expect(transcript.blocks.isEmpty)
        #expect(transcript.held.count == 1)
    }

    @Test func zeroDurationIsUnknown() {
        var transcript = Transcript(held: [
            assistantEvent(
                [toolUseBlock("unset"), toolUseBlock("zero"), toolUseBlock("timed")],
                ts: timestamp(1))
        ])
        transcript.apply(toolStartEvent("unset"))
        transcript.apply(toolEndEvent("unset"))
        transcript.apply(toolStartEvent("zero"))
        transcript.apply(toolEndEvent("zero", duration: protoDuration(seconds: 0, nanos: 0)))
        transcript.apply(toolStartEvent("timed"))
        transcript.apply(
            toolEndEvent("timed", duration: protoDuration(seconds: 1, nanos: 500_000_000)))
        let calls = transcript.blocks[0].toolCalls
        #expect(calls[0].duration == nil)
        #expect(calls[1].duration == nil)
        #expect(calls[2].duration == Duration.seconds(1) + Duration.milliseconds(500))
        #expect(!calls[0].isRunning)
        #expect(!calls[2].isRunning)
    }

    @Test func aCallEndsBeforeItsResultComes() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1"), toolUseBlock("t2")], ts: timestamp(1))
        ])
        func at(_ seconds: Int64, _ event: Rafiki_V1_Event) -> Rafiki_V1_Event {
            var event = event
            event.ts = timestamp(seconds)
            return event
        }
        #expect(transcript.blocks[0].toolCalls[0].startedAt == nil)
        transcript.apply(at(2, toolStartEvent("t1")))
        transcript.apply(at(2, toolStartEvent("t2")))
        transcript.apply(at(9, toolEndEvent("t1", isError: true)))
        // A page of older history rebuilds every block.
        transcript.prepend(
            [userEvent([textBlock("earlier")], ts: timestamp(0))], reachesStart: false)
        let calls = transcript.blocks[1].toolCalls
        #expect(calls[0].startedAt == Date(timeIntervalSince1970: 2))
        #expect(calls[0].endedAt == Date(timeIntervalSince1970: 9))
        #expect(calls[0].result == nil && calls[0].isError && !calls[0].isRunning)
        #expect(calls[1].isRunning && calls[1].endedAt == nil)
    }

    @Test func childExitStopsRunningTools() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(1))
        ])
        transcript.apply(toolStartEvent("t1", name: "bash"))
        #expect(transcript.blocks[0].toolCalls[0].isRunning)
        transcript.apply(childExitedEvent())
        #expect(!transcript.blocks[0].toolCalls[0].isRunning)
    }

    @Test func turnEndStopsRunningTools() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(10))
        ])
        transcript.apply(toolStartEvent("t1", name: "bash"))
        #expect(transcript.blocks[0].toolCalls[0].isRunning)
        transcript.apply(turnEndEvent())
        #expect(!transcript.blocks[0].toolCalls[0].isRunning)
        transcript.prepend(
            [userEvent([textBlock("earlier")], ts: timestamp(5))], reachesStart: false)
        #expect(!transcript.blocks[1].toolCalls[0].isRunning)
    }

    @Test func aRunningToolStaysRunningAcrossARebuild() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(10))
        ])
        transcript.apply(toolStartEvent("t1", name: "bash"))
        #expect(transcript.blocks[0].toolCalls[0].isRunning)
        transcript.prepend(
            [userEvent([textBlock("earlier")], ts: timestamp(5))], reachesStart: false)
        #expect(transcript.blocks[1].toolCalls[0].isRunning)
        transcript.apply(childExitedEvent())
        #expect(!transcript.blocks[1].toolCalls[0].isRunning)
        transcript.prepend(
            [userEvent([textBlock("earliest")], ts: timestamp(4))], reachesStart: false)
        #expect(!transcript.blocks[2].toolCalls[0].isRunning)
    }

    @Test func aFinishedToolStaysFinishedAcrossARebuild() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(10))
        ])
        transcript.apply(toolStartEvent("t1", name: "bash"))
        transcript.apply(
            toolEndEvent("t1", isError: true, duration: protoDuration(seconds: 2, nanos: 0)))
        transcript.prepend(
            [userEvent([textBlock("earlier")], ts: timestamp(5))], reachesStart: false)
        let call = transcript.blocks[1].toolCalls[0]
        #expect(!call.isRunning)
        #expect(call.isError)
        #expect(call.duration == .seconds(2))
    }

    @Test func aToolResultClearsARunningCall() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(10))
        ])
        transcript.apply(toolStartEvent("t1", name: "bash"))
        #expect(transcript.blocks[0].toolCalls[0].isRunning)
        transcript.apply(
            userEvent([toolResultBlock("t1", content: [textBlock("out")])], ts: timestamp(11)))
        let call = transcript.blocks[0].toolCalls[0]
        #expect(call.result?.toolUseID == "t1")
        #expect(!call.isRunning)
        #expect(!call.isError)
        transcript.prepend(
            [userEvent([textBlock("earlier")], ts: timestamp(5))], reachesStart: false)
        let rebuilt = transcript.blocks[1].toolCalls[0]
        #expect(rebuilt.result?.toolUseID == "t1")
        #expect(!rebuilt.isRunning)
    }

    @Test func aResultBlockFillsTheCallTimesFromHistory() {
        let transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(10)),
            userEvent(
                [
                    toolResultBlock(
                        "t1", content: [textBlock("out")], startedAt: timestamp(2),
                        endedAt: timestamp(5))
                ], ts: timestamp(6)),
        ])
        let call = transcript.blocks[0].toolCalls[0]
        #expect(call.startedAt == Date(timeIntervalSince1970: 2))
        #expect(call.endedAt == Date(timeIntervalSince1970: 5))
        #expect(call.duration == .seconds(3))
        #expect(!call.isRunning)
    }

    @Test func theResultBlockTimesReplaceLiveOnesAndALiveDurationWins() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(10))
        ])
        func at(_ seconds: Int64, _ event: Rafiki_V1_Event) -> Rafiki_V1_Event {
            var event = event
            event.ts = timestamp(seconds)
            return event
        }
        transcript.apply(at(20, toolStartEvent("t1", name: "bash")))
        transcript.apply(
            at(24, toolEndEvent("t1", duration: protoDuration(seconds: 1, nanos: 0))))
        transcript.apply(
            userEvent(
                [
                    toolResultBlock(
                        "t1", content: [textBlock("out")], startedAt: timestamp(2),
                        endedAt: timestamp(5))
                ], ts: timestamp(25)))
        let call = transcript.blocks[0].toolCalls[0]
        #expect(call.startedAt == Date(timeIntervalSince1970: 2))
        #expect(call.endedAt == Date(timeIntervalSince1970: 5))
        #expect(call.duration == .seconds(1))
    }

    // A Claude Code agent marks every call of a batch as started together, so
    // the result block's own pair must replace the live batch time; a later
    // live end event must not undo it.
    @Test func aResultBlockReplacesABatchStartAndALaterLiveEndDoesNotUndoIt() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1"), toolUseBlock("t2")], ts: timestamp(1))
        ])
        func at(_ seconds: Int64, _ event: Rafiki_V1_Event) -> Rafiki_V1_Event {
            var event = event
            event.ts = timestamp(seconds)
            return event
        }
        transcript.apply(at(10, toolStartEvent("t1")))
        transcript.apply(at(10, toolStartEvent("t2")))
        transcript.apply(
            userEvent(
                [
                    toolResultBlock(
                        "t1", content: [textBlock("out")], startedAt: timestamp(20),
                        endedAt: timestamp(25))
                ], ts: timestamp(26)))
        let calls = transcript.blocks[0].toolCalls
        #expect(calls[0].startedAt == Date(timeIntervalSince1970: 20))
        #expect(calls[0].endedAt == Date(timeIntervalSince1970: 25))
        #expect(calls[0].duration == .seconds(5))
        #expect(calls[1].startedAt == Date(timeIntervalSince1970: 10))
        #expect(calls[1].endedAt == nil)

        transcript.apply(at(30, toolEndEvent("t1")))
        let after = transcript.blocks[0].toolCalls[0]
        #expect(after.startedAt == Date(timeIntervalSince1970: 20))
        #expect(after.endedAt == Date(timeIntervalSince1970: 25))
        #expect(after.duration == .seconds(5))
        #expect(!after.isRunning)
    }

    @Test func aResultBlockWithOneTimeDerivesNothing() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1")], ts: timestamp(1))
        ])
        func at(_ seconds: Int64, _ event: Rafiki_V1_Event) -> Rafiki_V1_Event {
            var event = event
            event.ts = timestamp(seconds)
            return event
        }
        transcript.apply(at(10, toolStartEvent("t1")))
        transcript.apply(
            userEvent(
                [
                    toolResultBlock(
                        "t1", content: [textBlock("out")], startedAt: timestamp(20))
                ], ts: timestamp(26)))
        let call = transcript.blocks[0].toolCalls[0]
        #expect(call.startedAt == Date(timeIntervalSince1970: 10))
        #expect(call.endedAt == nil)
        #expect(call.duration == nil)
    }

    @Test func aToolResultSuppliedByAPageClearsARunningCall() {
        var transcript = Transcript(held: [
            assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(10))
        ])
        transcript.apply(toolStartEvent("t1", name: "bash"))
        #expect(transcript.blocks[0].toolCalls[0].isRunning)
        let page = [
            assistantEvent([toolUseBlock("t1", "bash")], ts: timestamp(10)),
            userEvent(
                [toolResultBlock("t1", content: [textBlock("out")], isError: true)],
                ts: timestamp(20)),
        ]
        let replaced = transcript.replaceTail(with: page, reachesStart: false)
        #expect(replaced)
        let call = transcript.blocks[0].toolCalls[0]
        #expect(call.result?.toolUseID == "t1")
        #expect(call.isError)
        #expect(!call.isRunning)
        transcript.prepend(
            [userEvent([textBlock("earlier")], ts: timestamp(5))], reachesStart: false)
        let rebuilt = transcript.blocks[1].toolCalls[0]
        #expect(rebuilt.result?.toolUseID == "t1")
        #expect(rebuilt.isError)
        #expect(!rebuilt.isRunning)
    }

    @Test func aLiveCompactionBoundaryIsIgnored() {
        var transcript = Transcript()
        transcript.apply(compactionEvent(trigger: "compact", summary: "summary"))
        #expect(transcript.blocks.isEmpty)
        #expect(transcript.held.isEmpty)
    }

    @Test func aStoredCompactionBoundaryIsDrawn() {
        let compact = Transcript(held: [
            compactionEvent(trigger: "compact", summary: "short")
        ])
        #expect(compact.blocks.count == 1)
        #expect(compact.blocks[0].kind == .system)
        #expect(compact.blocks[0].text == "Context compacted\n\nshort")
        let bare = Transcript(held: [compactionEvent(trigger: "compact")])
        #expect(bare.blocks[0].text == "Context compacted")
        let cleared = Transcript(held: [
            compactionEvent(trigger: "clear", summary: "ignored")
        ])
        #expect(cleared.blocks[0].text == "Conversation cleared")
    }

    @Test func warningAndErrorTextsCarryTheirPrefix() {
        var transcript = Transcript()
        transcript.apply(warningEvent("careful"))
        transcript.apply(errorEvent("boom"))
        #expect(transcript.blocks.map(\.text) == ["Warning: careful", "Error: boom"])
        #expect(transcript.blocks.map(\.kind) == [.system, .system])
    }

    @Test func aSystemBlockInjectedKindIsTheFirstNonEmpty() {
        let mixed = Transcript(held: [
            systemEvent(
                [
                    textBlock("plain"), textBlock("note", injectedKind: "jobs"),
                    textBlock("other", injectedKind: "clock"),
                ], ts: timestamp(1))
        ])
        #expect(mixed.blocks.count == 1)
        #expect(mixed.blocks[0].injectedKind == "jobs")
        let plain = Transcript(held: [systemEvent([textBlock("plain")], ts: timestamp(2))])
        #expect(plain.blocks[0].injectedKind == nil)
    }

    @Test func restoringHeldEventsRedrawsTheSameBlocks() {
        var transcript = Transcript()
        transcript.apply(
            userEvent(
                [textBlock("question")],
                injected: [textBlock("note", injectedKind: "jobs")],
                ts: timestamp(1)))
        transcript.apply(
            assistantEvent(
                [textBlock("answer"), thinkingBlock("think"), toolUseBlock("t1", "bash")],
                ts: timestamp(2), costUSD: 0.25))
        transcript.apply(
            userEvent(
                [toolResultBlock("t1", content: [textBlock("out")])], ts: timestamp(3)))
        transcript.apply(systemEvent([textBlock("system note")], ts: timestamp(4)))
        transcript.apply(warningEvent("careful"))
        transcript.apply(errorEvent("boom"))
        let restored = Transcript(held: transcript.held)
        #expect(restored.blocks == transcript.blocks)
        #expect(restored.held == transcript.held)
    }
}
