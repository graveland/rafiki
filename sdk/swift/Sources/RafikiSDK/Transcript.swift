// SPDX-License-Identifier: Apache-2.0

import Foundation
import SwiftProtobuf

/// One tool invocation, with its result once a tool result block arrives.
public struct ToolCall: Identifiable, Sendable, Equatable {
    /// The tool use id.
    public let id: String
    public var name: String
    public var inputJSON: String
    public var result: Rafiki_V1_ToolResultBlock?
    public var isRunning: Bool
    public var isError: Bool
    /// How long execution took. Nil when unset or zero: the start was never seen.
    public var duration: Duration?
    /// When the call was started and ended, from the live events. Nil for one that was not seen.
    /// The end comes before `result`: an agent can return the results of several calls together,
    /// after the last one. A Claude Code agent starts all calls of a message at once and then runs
    /// its MCP calls one after the other.
    public var startedAt: Date?
    public var endedAt: Date?
}

/// One drawable unit in a transcript.
public struct TranscriptBlock: Identifiable, Sendable, Equatable {
    public enum Kind: Sendable {
        case user
        case assistant
        case system
    }

    public let id: String
    public let kind: Kind
    public var content: [Rafiki_V1_ContentBlock]
    public var text: String
    public var thinking: String
    public var toolCalls: [ToolCall]
    public var injectedKind: String?
    public var costUSD: Double?
    public var isPartial: Bool
}

/// The drawable form of one child's transcript.
///
/// Events are folded into settled blocks, with at most one partial assistant
/// block drawn after them while a turn streams.
public struct Transcript: Sendable {
    private struct MessageKey: Hashable, Sendable {
        let seconds: Int64
        let nanos: Int32
        let role: String
        let content: Data
    }

    private struct TimestampRole: Hashable, Sendable {
        let seconds: Int64
        let nanos: Int32
        let role: String
    }

    /// Numbers events that share a timestamp and role. It counts its own
    /// lookups, so a test can assert a long history folds in linear time
    /// without a clock: one lookup per foldable event.
    private struct OccurrenceAllocator {
        private var folded: [TimestampRole: Int] = [:]
        private(set) var operations = 0

        mutating func next(for slot: TimestampRole) -> Int {
            operations += 1
            let n = folded[slot, default: 0]
            folded[slot] = n + 1
            return n
        }

        mutating func reset() {
            folded = [:]
            operations = 0
        }
    }

    private struct ToolState: Sendable {
        var isRunning = false
        var isError = false
        var duration: Duration?
        var startedAt: Date?
        var endedAt: Date?
    }

    private struct Projected {
        var text = ""
        var thinking = ""
        var toolCalls: [ToolCall] = []
    }

    /// The events behind the settled blocks, oldest first. This is what a cache stores.
    public private(set) var held: [Rafiki_V1_Event]
    public private(set) var hasOlder: Bool
    private var settled: [TranscriptBlock] = []
    private var partial: TranscriptBlock?
    private var known: Set<MessageKey> = []
    /// How many events with each timestamp and role have been folded already.
    private var occurrences = OccurrenceAllocator()
    private var toolStates: [String: ToolState] = [:]

    /// Occurrence lookups made while folding the held events. A rebuild makes
    /// one per foldable event.
    var foldOperations: Int { occurrences.operations }

    /// The settled blocks, then the partial one if there is one.
    public var blocks: [TranscriptBlock] {
        guard let partial else { return settled }
        return settled + [partial]
    }

    /// The timestamp of the oldest held event, when it has one.
    public var oldest: Google_Protobuf_Timestamp? {
        guard let first = held.first, first.hasTs else { return nil }
        return first.ts
    }

    /// `held` restores a cached transcript.
    public init(held: [Rafiki_V1_Event] = []) {
        self.held = held
        hasOlder = !held.isEmpty
        rebuild()
    }

    /// Replaces the tail from the page's first event onward. Returns false and
    /// changes nothing when the page does not overlap `held`.
    mutating func replaceTail(with page: [Rafiki_V1_Event], reachesStart: Bool) -> Bool {
        if reachesStart {
            held = page
            hasOlder = false
            partial = nil
            rebuild()
            return true
        }
        if held.isEmpty {
            held = page
            hasOlder = true
            partial = nil
            rebuild()
            return true
        }
        guard let first = page.first, let key = Self.messageKey(for: first),
            let index = held.firstIndex(where: { Self.messageKey(for: $0) == key })
        else {
            return false
        }
        held = Array(held[..<index]) + page
        partial = nil
        rebuild()
        return true
    }

    mutating func replaceAll(with page: [Rafiki_V1_Event], reachesStart: Bool) {
        held = page
        hasOlder = !reachesStart
        partial = nil
        rebuild()
    }

    mutating func prepend(_ page: [Rafiki_V1_Event], reachesStart: Bool) {
        held = page + held
        hasOlder = !reachesStart
        rebuild()
    }

    /// Folds one live event into the transcript.
    mutating func apply(_ event: Rafiki_V1_Event) {
        switch event.payload {
        case .assistantMessage?:
            partial = nil
            applyMessage(event)
        case .userMessage?, .systemMessage?:
            applyMessage(event)
        case .warning?, .error?:
            held.append(event)
            fold(event)
        case .contentBlockDelta(let delta)?:
            applyDelta(delta)
        case .toolExecutionStart(let start)?:
            applyToolStart(start, at: event.hasTs ? event.ts.date : nil)
        case .toolExecutionEnd(let end)?:
            applyToolEnd(end, at: event.hasTs ? event.ts.date : nil)
        case .turnEnd?, .childExited?:
            partial = nil
            stopRunningTools()
        default:
            break
        }
    }

    /// Drops the partial assistant block, if one is drawn.
    mutating func dropPartial() {
        partial = nil
    }

    private mutating func applyMessage(_ event: Rafiki_V1_Event) {
        let key = Self.messageKey(for: event)
        if let key, known.contains(key) {
            return
        }
        held.append(event)
        if let key {
            known.insert(key)
        }
        fold(event)
    }

    private mutating func applyDelta(_ delta: Rafiki_V1_ContentBlockDelta) {
        guard let value = delta.delta else { return }
        switch value {
        case .text(let text):
            extendPartial { $0.text += text }
        case .thinking(let thinking):
            extendPartial { $0.thinking += thinking }
        case .inputJson:
            break
        }
    }

    private mutating func extendPartial(_ update: (inout TranscriptBlock) -> Void) {
        var block =
            partial
            ?? TranscriptBlock(
                id: "partial",
                kind: .assistant,
                content: [],
                text: "",
                thinking: "",
                toolCalls: [],
                injectedKind: nil,
                costUSD: nil,
                isPartial: true)
        update(&block)
        partial = block
    }

    private mutating func applyToolStart(_ start: Rafiki_V1_ToolExecutionStart, at date: Date?) {
        var state = toolStates[start.toolUseID] ?? ToolState()
        state.isRunning = true
        state.startedAt = date
        toolStates[start.toolUseID] = state
        updateCalls(start.toolUseID) { call in
            call.isRunning = true
            call.startedAt = date
            if !start.name.isEmpty {
                call.name = start.name
            }
        }
    }

    private mutating func applyToolEnd(_ end: Rafiki_V1_ToolExecutionEnd, at date: Date?) {
        let duration = end.hasDuration ? Self.duration(from: end.duration) : nil
        var state = toolStates[end.toolUseID] ?? ToolState()
        state.isRunning = false
        state.isError = end.isError
        if let duration { state.duration = duration }
        state.endedAt = date
        toolStates[end.toolUseID] = state
        updateCalls(end.toolUseID) { call in
            call.isRunning = false
            call.isError = end.isError
            // A live event without a duration leaves the duration alone, so a
            // late batch end cannot undo one the result block supplied.
            if let duration { call.duration = duration }
            // A result block carrying both times is the call's own record: the
            // live batch time does not replace it.
            if let result = call.result, result.hasStartedAt, result.hasEndedAt {
                return
            }
            call.endedAt = date
        }
    }

    private mutating func updateCalls(_ id: String, _ update: (inout ToolCall) -> Void) {
        for blockIndex in settled.indices {
            guard
                let callIndex = settled[blockIndex].toolCalls.firstIndex(where: { $0.id == id })
            else {
                continue
            }
            update(&settled[blockIndex].toolCalls[callIndex])
        }
    }

    private mutating func stopRunningTools() {
        for id in Array(toolStates.keys) {
            toolStates[id]?.isRunning = false
        }
        for blockIndex in settled.indices {
            for callIndex in settled[blockIndex].toolCalls.indices {
                settled[blockIndex].toolCalls[callIndex].isRunning = false
            }
        }
    }

    private mutating func rebuild() {
        settled = []
        known = []
        occurrences.reset()
        for event in held {
            if let key = Self.messageKey(for: event) {
                known.insert(key)
            }
            fold(event)
        }
    }

    private mutating func fold(_ event: Rafiki_V1_Event) {
        guard let role = Self.role(of: event) else { return }
        let ts = event.ts
        let slot = TimestampRole(seconds: ts.seconds, nanos: ts.nanos, role: role)
        let n = occurrences.next(for: slot)
        switch event.payload {
        case .userMessage(let message)?:
            foldUser(message, ts: ts, role: role, n: n)
        case .assistantMessage(let message)?:
            foldAssistant(message, ts: ts, role: role, n: n)
        case .systemMessage(let message)?:
            foldSystem(message, ts: ts, role: role, n: n)
        case .warning(let warning)?:
            appendSystemBlock(
                ts: ts, role: role, n: n, i: 0, text: "Warning: \(warning.message)")
        case .error(let error)?:
            appendSystemBlock(ts: ts, role: role, n: n, i: 0, text: "Error: \(error.message)")
        case .compactionBoundary(let boundary)?:
            let text: String
            if boundary.trigger == "clear" {
                text = "Conversation cleared"
            } else if boundary.summary.isEmpty {
                text = "Context compacted"
            } else {
                text = "Context compacted\n\n\(boundary.summary)"
            }
            appendSystemBlock(ts: ts, role: role, n: n, i: 0, text: text)
        default:
            break
        }
    }

    private mutating func foldUser(
        _ message: Rafiki_V1_UserMessage, ts: Google_Protobuf_Timestamp, role: String, n: Int
    ) {
        for (i, item) in message.injected.enumerated() {
            let projected = project([item])
            settled.append(
                TranscriptBlock(
                    id: Self.blockID(ts: ts, role: role, n: n, i: i),
                    kind: .system,
                    content: [item],
                    text: projected.text,
                    thinking: projected.thinking,
                    toolCalls: projected.toolCalls,
                    injectedKind: item.injectedKind.isEmpty ? nil : item.injectedKind,
                    costUSD: nil,
                    isPartial: false))
        }
        let projected = project(message.content)
        routeResults(message.content)
        let hasUserBlock = message.content.contains { block in
            if case .toolResult = block.block { return false }
            return true
        }
        if hasUserBlock {
            settled.append(
                TranscriptBlock(
                    id: Self.blockID(ts: ts, role: role, n: n, i: message.injected.count),
                    kind: .user,
                    content: message.content,
                    text: projected.text,
                    thinking: projected.thinking,
                    toolCalls: projected.toolCalls,
                    injectedKind: nil,
                    costUSD: nil,
                    isPartial: false))
        }
    }

    private mutating func foldAssistant(
        _ message: Rafiki_V1_AssistantMessage, ts: Google_Protobuf_Timestamp, role: String, n: Int
    ) {
        var projected = project(message.content)
        for index in projected.toolCalls.indices {
            guard let state = toolStates[projected.toolCalls[index].id] else { continue }
            projected.toolCalls[index].isRunning = state.isRunning
            projected.toolCalls[index].isError = state.isError
            projected.toolCalls[index].duration = state.duration
            projected.toolCalls[index].startedAt = state.startedAt
            projected.toolCalls[index].endedAt = state.endedAt
        }
        settled.append(
            TranscriptBlock(
                id: Self.blockID(ts: ts, role: role, n: n, i: 0),
                kind: .assistant,
                content: message.content,
                text: projected.text,
                thinking: projected.thinking,
                toolCalls: projected.toolCalls,
                injectedKind: nil,
                costUSD: message.hasCostUsd ? message.costUsd : nil,
                isPartial: false))
    }

    private mutating func foldSystem(
        _ message: Rafiki_V1_SystemMessage, ts: Google_Protobuf_Timestamp, role: String, n: Int
    ) {
        let projected = project(message.content)
        let injectedKind = message.content.first { !$0.injectedKind.isEmpty }?.injectedKind
        settled.append(
            TranscriptBlock(
                id: Self.blockID(ts: ts, role: role, n: n, i: 0),
                kind: .system,
                content: message.content,
                text: projected.text,
                thinking: projected.thinking,
                toolCalls: projected.toolCalls,
                injectedKind: injectedKind,
                costUSD: nil,
                isPartial: false))
    }

    private mutating func appendSystemBlock(
        ts: Google_Protobuf_Timestamp, role: String, n: Int, i: Int, text: String
    ) {
        settled.append(
            TranscriptBlock(
                id: Self.blockID(ts: ts, role: role, n: n, i: i),
                kind: .system,
                content: [],
                text: text,
                thinking: "",
                toolCalls: [],
                injectedKind: nil,
                costUSD: nil,
                isPartial: false))
    }

    private func project(_ content: [Rafiki_V1_ContentBlock]) -> Projected {
        var projected = Projected()
        for block in content {
            switch block.block {
            case .text(let text)?:
                projected.text += text.text
            case .thinking(let thinking)?:
                projected.thinking += thinking.thinking
            case .toolUse(let tool)?:
                projected.toolCalls.append(
                    ToolCall(
                        id: tool.id,
                        name: tool.name,
                        inputJSON: tool.inputJson,
                        result: nil,
                        isRunning: false,
                        isError: false,
                        duration: nil))
            default:
                break
            }
        }
        return projected
    }

    private mutating func routeResults(_ content: [Rafiki_V1_ContentBlock]) {
        for block in content {
            guard case .toolResult(let result)? = block.block else { continue }
            for blockIndex in settled.indices.reversed() {
                guard
                    let callIndex = settled[blockIndex].toolCalls.firstIndex(where: {
                        $0.id == result.toolUseID
                    })
                else {
                    continue
                }
                Self.applyResult(&settled[blockIndex].toolCalls[callIndex], result)
                toolStates[result.toolUseID]?.isRunning = false
                break
            }
        }
    }

    /// Folds one tool result into its call. When the result block carries BOTH
    /// times they are the call's own and replace whatever the live events gave:
    /// a Claude Code agent marks every call of a batch as started together, so
    /// a live start is not this call's start. The duration is the live event's
    /// own non-zero duration when there was one, otherwise the block's end
    /// minus its start. A block with only one time derives nothing.
    private static func applyResult(_ call: inout ToolCall, _ result: Rafiki_V1_ToolResultBlock) {
        call.result = result
        call.isError = result.isError
        call.isRunning = false
        guard result.hasStartedAt, result.hasEndedAt else { return }
        let startedAt = result.startedAt.date
        let endedAt = result.endedAt.date
        call.startedAt = startedAt
        call.endedAt = endedAt
        if call.duration == nil, endedAt >= startedAt {
            call.duration = .seconds(endedAt.timeIntervalSince(startedAt))
        }
    }

    private static func role(of event: Rafiki_V1_Event) -> String? {
        switch event.payload {
        case .userMessage?:
            return "user"
        case .assistantMessage?:
            return "assistant"
        case .systemMessage?, .warning?, .error?, .compactionBoundary?:
            return "system"
        default:
            return nil
        }
    }

    private static func messageKey(for event: Rafiki_V1_Event) -> MessageKey? {
        guard event.hasTs, event.ts.seconds > 0 else { return nil }
        let role: String
        let content: Data?
        switch event.payload {
        case .userMessage(let message)?:
            role = "user"
            var copy = Rafiki_V1_UserMessage()
            copy.content = message.content
            copy.injected = message.injected
            content = try? copy.serializedData()
        case .assistantMessage(let message)?:
            role = "assistant"
            var copy = Rafiki_V1_AssistantMessage()
            copy.content = message.content
            content = try? copy.serializedData()
        case .systemMessage(let message)?:
            role = "system"
            var copy = Rafiki_V1_SystemMessage()
            copy.content = message.content
            content = try? copy.serializedData()
        default:
            return nil
        }
        guard let content else { return nil }
        return MessageKey(
            seconds: event.ts.seconds, nanos: event.ts.nanos, role: role, content: content)
    }

    private static func blockID(
        ts: Google_Protobuf_Timestamp, role: String, n: Int, i: Int
    ) -> String {
        "\(ts.seconds).\(ts.nanos).\(role).\(n)/\(i)"
    }

    private static func duration(from proto: Google_Protobuf_Duration) -> Duration? {
        if proto.seconds == 0 && proto.nanos == 0 { return nil }
        return .seconds(proto.seconds) + .nanoseconds(Int64(proto.nanos))
    }
}
