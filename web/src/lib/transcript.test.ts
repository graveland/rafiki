import { create } from '@bufbuild/protobuf'
import { DurationSchema, TimestampSchema } from '@bufbuild/protobuf/wkt'
import { Code, ConnectError } from '@connectrpc/connect'
import { expect, it, vi } from 'vitest'
import { ChildSummarySchema } from '../gen/rafiki/v1/control_pb'
import type { Event } from '../gen/rafiki/v1/event_pb'
import {
  AssistantMessageSchema,
  ContentBlockDeltaSchema,
  ContentBlockSchema,
  EventSchema,
  MessageDeliveredSchema,
  SystemMessageSchema,
  TextBlockSchema,
  ToolExecutionEndSchema,
  ToolResultBlockSchema,
  ToolUseBlockSchema,
  UserMessageSchema,
} from '../gen/rafiki/v1/event_pb'
import { parseRoute, transcriptPanes } from './router'
import { Conversation, toolDurationMs, type ControlClient } from './transcript.svelte'

function textBlock(text: string) {
  return create(ContentBlockSchema, {
    block: { case: 'text', value: create(TextBlockSchema, { text }) },
  })
}

function userEvent(childId: string, text: string, ordinal?: number): Event {
  return create(EventSchema, {
    childId,
    ordinal,
    payload: {
      case: 'userMessage',
      value: create(UserMessageSchema, { content: [textBlock(text)] }),
    },
  })
}

function injectedEvent(
  childId: string,
  content: string[],
  injected: string[],
  ordinal?: number,
): Event {
  return create(EventSchema, {
    childId,
    ordinal,
    payload: {
      case: 'userMessage',
      value: create(UserMessageSchema, {
        content: content.map(textBlock),
        injected: injected.map(textBlock),
      }),
    },
  })
}

function assistantEvent(childId: string, text: string, ordinal?: number): Event {
  return create(EventSchema, {
    childId,
    ordinal,
    payload: {
      case: 'assistantMessage',
      value: create(AssistantMessageSchema, { content: [textBlock(text)] }),
    },
  })
}

function systemEvent(childId: string, text: string, ordinal?: number): Event {
  return create(EventSchema, {
    childId,
    ordinal,
    payload: {
      case: 'systemMessage',
      value: create(SystemMessageSchema, { content: [textBlock(text)] }),
    },
  })
}

function deltaEvent(childId: string, text: string): Event {
  return create(EventSchema, {
    childId,
    payload: {
      case: 'contentBlockDelta',
      value: create(ContentBlockDeltaSchema, { delta: { case: 'text', value: text } }),
    },
  })
}

function idle(signal?: AbortSignal): AsyncIterable<Event> {
  return {
    [Symbol.asyncIterator]() {
      return {
        next: () =>
          new Promise<IteratorResult<Event>>((resolve) => {
            signal?.addEventListener('abort', () => resolve({ done: true, value: undefined }), {
              once: true,
            })
          }),
      }
    },
  }
}

function replay(events: Event[], signal?: AbortSignal): AsyncIterable<Event> {
  let index = 0
  return {
    [Symbol.asyncIterator]() {
      return {
        next: () => {
          if (index < events.length) {
            const value = events[index]
            index += 1
            return Promise.resolve({ done: false as const, value })
          }
          return idle(signal)[Symbol.asyncIterator]().next()
        },
      }
    },
  }
}

/** A stream that ENDS after its events, so the pump reconnects. */
function finite(events: Event[]): AsyncIterable<Event> {
  let index = 0
  return {
    [Symbol.asyncIterator]() {
      return {
        next: () =>
          index < events.length
            ? Promise.resolve({ done: false as const, value: events[index++] })
            : Promise.resolve({ done: true as const, value: undefined }),
      }
    },
  }
}

interface FakeOptions {
  latest?: number
  history?: Event[]
  historyError?: unknown
  childError?: unknown
  stream: (input: unknown, options?: { signal?: AbortSignal }) => AsyncIterable<Event>
}

function fakeControl(options: FakeOptions) {
  const order: string[] = []
  const streamRequests: unknown[] = []
  const control = {
    getChild: (input: { childId: string }) => {
      order.push('getChild')
      void input
      if (options.childError) {
        return Promise.reject(options.childError)
      }
      return Promise.resolve({
        child: create(ChildSummarySchema, {
          childId: 'c',
          latestOrdinal: options.latest,
        }),
      })
    },
    getHistory: (input: { childId: string }) => {
      order.push('getHistory')
      void input
      if (options.historyError) {
        return Promise.reject(options.historyError)
      }
      return Promise.resolve({ events: options.history ?? [] })
    },
    streamEvents: (input: unknown, streamOptions?: { signal?: AbortSignal }) => {
      order.push('streamEvents')
      streamRequests.push(input)
      return options.stream(input, streamOptions)
    },
  } as unknown as ControlClient
  return { control, order, streamRequests }
}

function cursorOf(request: unknown): number {
  const { cursor } = request as { cursor?: { ordinals?: Record<string, number> } }
  return cursor?.ordinals?.c ?? -2
}

async function flush(): Promise<void> {
  for (let i = 0; i < 25; i += 1) {
    await Promise.resolve()
  }
}

it('latest read before history', async () => {
  const { control, order } = fakeControl({ latest: 4, stream: (_i, o) => idle(o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  expect(order).toEqual(['getChild', 'getHistory', 'streamEvents'])
  conversation.dispose()
})

it('fresh child streams from -1', async () => {
  const { control, streamRequests } = fakeControl({ stream: (_i, o) => idle(o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  expect(cursorOf(streamRequests[0])).toBe(-1)
  expect(conversation.blocks).toHaveLength(0)
  conversation.dispose()
})

it('history error falls back to -1 with no history', async () => {
  const { control, streamRequests } = fakeControl({
    latest: 9,
    historyError: new Error('boom'),
    stream: (_i, o) => idle(o?.signal),
  })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  expect(cursorOf(streamRequests[0])).toBe(-1)
  expect(conversation.blocks).toHaveLength(0)
  expect(conversation.error).toBeUndefined()
  conversation.dispose()
})

it('a system_message renders under its own kind, not as a user turn', async () => {
  const events = [systemEvent('c', 'Environment update', 0), userEvent('c', 'hi', 1)]
  const { control } = fakeControl({ stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks.map((block) => block.kind)).toEqual(['system', 'user'])
  expect(conversation.blocks[0].text).toBe('Environment update')
  conversation.dispose()
})

it('a message_delivered receipt changes nothing on screen', async () => {
  // The receipt is a UI acceptance signal the browser does not act on yet
  // (optimistic-send parity is a later change). It must be tolerated: no blank
  // user block, no status change, no cost, no new turn — and it must still
  // advance the cursor so a reconnect does not replay it forever.
  const receipt = create(EventSchema, {
    childId: 'c',
    ordinal: 1,
    payload: {
      case: 'messageDelivered',
      value: create(MessageDeliveredSchema, { messageId: 'msg_42' }),
    },
  })
  const events = [userEvent('c', 'hi', 0), receipt]
  const { control } = fakeControl({ stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks.map((block) => block.kind)).toEqual(['user'])
  expect(conversation.blocks[0].text).toBe('hi')
  expect(conversation.status).toBe('')
  expect(conversation.turnCostUsd).toBeUndefined()
  expect(conversation.cursor).toBe(1)
  conversation.dispose()
})

it('an injected block renders as a system block before the user text', async () => {
  const events = [injectedEvent('c', ['hi'], ['<system-reminder>ctx</system-reminder>'], 0)]
  const { control } = fakeControl({ stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks.map((block) => block.kind)).toEqual(['system', 'user'])
  expect(conversation.blocks[0].text).toBe('<system-reminder>ctx</system-reminder>')
  expect(conversation.blocks[1].text).toBe('hi')
  conversation.dispose()
})

it('an injected-only user message renders one system block and no user block', async () => {
  const events = [injectedEvent('c', [], ['ctx'], 0)]
  const { control } = fakeControl({ stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks).toHaveLength(1)
  expect(conversation.blocks[0].kind).toBe('system')
  expect(conversation.blocks[0].text).toBe('ctx')
  conversation.dispose()
})

it('injected-only messages key apart at the join, so B is not dropped as A', async () => {
  const history = [injectedEvent('c', [], ['A'])]
  const events = [injectedEvent('c', [], ['A'], 6), injectedEvent('c', [], ['B'], 7)]
  const { control } = fakeControl({ latest: 5, history, stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  // A is the join overlap and is trimmed once; B is a distinct message and must
  // render. Under a `user:[]` key both live messages collide with the history one.
  expect(conversation.blocks.map((block) => block.kind)).toEqual(['system', 'system'])
  expect(conversation.blocks.map((block) => block.text)).toEqual(['A', 'B'])
  conversation.dispose()
})

it('delta then assistant_message supersedes', async () => {
  const events = [deltaEvent('c', 'hel'), assistantEvent('c', 'hello', 0)]
  const { control } = fakeControl({ stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks).toHaveLength(1)
  expect(conversation.blocks[0].kind).toBe('assistant')
  expect(conversation.blocks[0].text).toBe('hello')
  expect(conversation.blocks[0].inFlight).toBe(false)
  conversation.dispose()
})

it('an input_json delta opens no in-flight block', async () => {
  const inputDelta = create(EventSchema, {
    childId: 'c',
    payload: {
      case: 'contentBlockDelta',
      value: create(ContentBlockDeltaSchema, {
        delta: { case: 'inputJson', value: '{"x"' },
      }),
    },
  })
  const { control } = fakeControl({ stream: (_i, o) => replay([inputDelta], o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks).toHaveLength(0)
  conversation.dispose()
})

it('overlap duplicate trimmed', async () => {
  const history = [userEvent('c', 'hi')]
  const events = [userEvent('c', 'hi', 6)]
  const { control } = fakeControl({ latest: 5, history, stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks).toHaveLength(1)
  conversation.dispose()
})

it('first non-matching message ends trimming', async () => {
  const history = [userEvent('c', 'a')]
  const events = [userEvent('c', 'b', 6), userEvent('c', 'a', 7)]
  const { control } = fakeControl({ latest: 5, history, stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks).toHaveLength(3)
  conversation.dispose()
})

it('pause keeps cursor and resume reopens from it without history', async () => {
  const events = [userEvent('c', 'later', 7)]
  const { control, order, streamRequests } = fakeControl({
    latest: 3,
    history: [userEvent('c', 'hi', 3)],
    stream: (_i, o) => replay(events, o?.signal),
  })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.cursor).toBe(7)
  conversation.pause()
  conversation.resume()
  await flush()
  expect(streamRequests).toHaveLength(2)
  expect(cursorOf(streamRequests[0])).toBe(3)
  expect(cursorOf(streamRequests[1])).toBe(7)
  expect(order.filter((name) => name === 'getHistory')).toHaveLength(1)
  conversation.dispose()
})

it('hidden during open opens no stream until resume', async () => {
  const { control, streamRequests } = fakeControl({ stream: (_i, o) => idle(o?.signal) })
  const conversation = new Conversation('c', { control })
  conversation.pause()
  await conversation.open()
  expect(streamRequests).toHaveLength(0)
  conversation.resume()
  await flush()
  expect(streamRequests).toHaveLength(1)
  conversation.dispose()
})

it('dispose during the join opens no stream', async () => {
  const { control, streamRequests } = fakeControl({ stream: (_i, o) => idle(o?.signal) })
  const conversation = new Conversation('c', { control })
  const opening = conversation.open()
  conversation.dispose()
  await opening
  await flush()
  expect(streamRequests).toHaveLength(0)
})

it('resume after a failed open re-runs the join, not a bare stream', async () => {
  const { control, order, streamRequests } = fakeControl({
    childError: new Error('boom'),
    stream: (_i, o) => idle(o?.signal),
  })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  expect(conversation.error).toBe('boom')
  expect(streamRequests).toHaveLength(0)

  conversation.pause()
  conversation.resume()
  await flush()
  expect(order.filter((name) => name === 'getChild')).toHaveLength(2)
  expect(streamRequests).toHaveLength(0)
  conversation.dispose()
})

it('resume during an in-flight open does not duplicate history', async () => {
  const { control, order, streamRequests } = fakeControl({
    latest: 3,
    history: [userEvent('c', 'hi', 3)],
    stream: (_i, o) => idle(o?.signal),
  })
  const conversation = new Conversation('c', { control })
  const opening = conversation.open()
  // Hidden then shown while the join is still awaiting GetChild/GetHistory: a
  // second open() here would apply history twice.
  conversation.pause()
  conversation.resume()
  await opening
  await flush()
  expect(order.filter((name) => name === 'getHistory')).toHaveLength(1)
  expect(conversation.blocks).toHaveLength(1)
  expect(streamRequests).toHaveLength(1)
  conversation.dispose()
})

it('reconnect backoff resets on each delivered connection', async () => {
  vi.useFakeTimers()
  vi.spyOn(Math, 'random').mockReturnValue(0)
  try {
    let calls = 0
    const { control } = fakeControl({
      stream: () => {
        calls += 1
        return finite([userEvent('c', 'x', calls)])
      },
    })
    const conversation = new Conversation('c', { control })
    await conversation.open()
    await vi.advanceTimersByTimeAsync(0)
    expect(calls).toBe(1)
    // Each reconnect that delivered an event must wait only the base 250ms, not
    // the growing 500ms·2^n a stale attempt counter would produce.
    for (let i = 0; i < 6; i += 1) {
      await vi.advanceTimersByTimeAsync(250)
      await vi.advanceTimersByTimeAsync(0)
    }
    expect(calls).toBe(7)
    conversation.dispose()
  } finally {
    vi.restoreAllMocks()
    vi.useRealTimers()
  }
})

it('router keeps the full id list and the transcript slices three panes', () => {
  const route = parseRoute('#/c/a,b,c,d')
  expect(route.name).toBe('transcript')
  expect(route.ids).toEqual(['a', 'b', 'c', 'd'])

  const overflow = transcriptPanes(route.ids)
  expect(overflow.overflow).toBe(true)
  expect(overflow.shown).toEqual(['a', 'b', 'c'])

  const within = transcriptPanes(['a', 'b'])
  expect(within.overflow).toBe(false)
  expect(within.shown).toEqual(['a', 'b'])
})

it('a tool-result-only user message appends no block', async () => {
  const resultsOnly = create(EventSchema, {
    childId: 'c',
    ordinal: 0,
    payload: {
      case: 'userMessage',
      value: create(UserMessageSchema, {
        content: [
          create(ContentBlockSchema, {
            block: { case: 'toolResult', value: create(ToolResultBlockSchema, { toolUseId: 't1' }) },
          }),
        ],
      }),
    },
  })
  const { control } = fakeControl({ stream: (_i, o) => replay([resultsOnly], o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks).toHaveLength(0)
  conversation.dispose()
})

it('stops on unauthenticated', async () => {
  const error = new ConnectError('unauthorized', Code.Unauthenticated)
  const { control, order } = fakeControl({
    stream: () => {
      throw error
    },
  })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.error).toContain('unauthorized')
  expect(order.filter((name) => name === 'streamEvents')).toHaveLength(1)
  conversation.dispose()
})

it('tool duration folds nanos, and zero or unset is undefined (never 0ms)', () => {
  // Unset duration: the start event was never seen.
  expect(toolDurationMs(undefined)).toBeUndefined()
  // The proto's ZERO value is the "start never seen" sentinel, not a 0ms tool.
  expect(toolDurationMs(create(DurationSchema, { seconds: 0n, nanos: 0 }))).toBeUndefined()
  // Whole seconds and sub-second nanos both survive the conversion.
  expect(toolDurationMs(create(DurationSchema, { seconds: 2n, nanos: 0 }))).toBe(2000)
  expect(toolDurationMs(create(DurationSchema, { seconds: 0n, nanos: 500_000_000 }))).toBe(500)
  expect(toolDurationMs(create(DurationSchema, { seconds: 1n, nanos: 250_000_000 }))).toBe(1250)
})

it('a stored tool_result carries its call times into the duration', async () => {
  const start = create(TimestampSchema, { seconds: 1_700_000_000n, nanos: 0 })
  const end = create(TimestampSchema, { seconds: 1_700_000_003n, nanos: 500_000_000 })
  const toolUse = create(ContentBlockSchema, {
    block: { case: 'toolUse', value: create(ToolUseBlockSchema, { id: 't1', name: 'bash', inputJson: '{}' }) },
  })
  const result = create(ContentBlockSchema, {
    block: {
      case: 'toolResult',
      value: create(ToolResultBlockSchema, { toolUseId: 't1', startedAt: start, endedAt: end }),
    },
  })
  const events = [
    create(EventSchema, {
      childId: 'c',
      ordinal: 0,
      payload: {
        case: 'assistantMessage',
        value: create(AssistantMessageSchema, { content: [toolUse] }),
      },
    }),
    create(EventSchema, {
      childId: 'c',
      ordinal: 1,
      payload: { case: 'userMessage', value: create(UserMessageSchema, { content: [result] }) },
    }),
  ]
  const { control } = fakeControl({ stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  const call = conversation.blocks[0].toolCalls[0]
  expect(call.hasResult).toBe(true)
  expect(call.durationMs).toBe(3500)
  conversation.dispose()
})

it('a live tool duration outranks the stored result times', async () => {
  const start = create(TimestampSchema, { seconds: 1_700_000_000n, nanos: 0 })
  const end = create(TimestampSchema, { seconds: 1_700_000_003n, nanos: 500_000_000 })
  const toolUse = create(ContentBlockSchema, {
    block: { case: 'toolUse', value: create(ToolUseBlockSchema, { id: 't1', name: 'bash', inputJson: '{}' }) },
  })
  const result = create(ContentBlockSchema, {
    block: {
      case: 'toolResult',
      value: create(ToolResultBlockSchema, { toolUseId: 't1', startedAt: start, endedAt: end }),
    },
  })
  const events = [
    create(EventSchema, {
      childId: 'c',
      ordinal: 0,
      payload: {
        case: 'assistantMessage',
        value: create(AssistantMessageSchema, { content: [toolUse] }),
      },
    }),
    create(EventSchema, {
      childId: 'c',
      ordinal: 1,
      payload: {
        case: 'toolExecutionEnd',
        value: create(ToolExecutionEndSchema, {
          toolUseId: 't1',
          duration: create(DurationSchema, { seconds: 2n, nanos: 0 }),
        }),
      },
    }),
    create(EventSchema, {
      childId: 'c',
      ordinal: 2,
      payload: { case: 'userMessage', value: create(UserMessageSchema, { content: [result] }) },
    }),
  ]
  const { control } = fakeControl({ stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks[0].toolCalls[0].durationMs).toBe(2000)
  conversation.dispose()
})

it('a late live tool event without a duration keeps the result block duration', async () => {
  const start = create(TimestampSchema, { seconds: 1_700_000_000n, nanos: 0 })
  const end = create(TimestampSchema, { seconds: 1_700_000_003n, nanos: 500_000_000 })
  const toolUse = create(ContentBlockSchema, {
    block: { case: 'toolUse', value: create(ToolUseBlockSchema, { id: 't1', name: 'bash', inputJson: '{}' }) },
  })
  const result = create(ContentBlockSchema, {
    block: {
      case: 'toolResult',
      value: create(ToolResultBlockSchema, { toolUseId: 't1', startedAt: start, endedAt: end }),
    },
  })
  const events = [
    create(EventSchema, {
      childId: 'c',
      ordinal: 0,
      payload: {
        case: 'assistantMessage',
        value: create(AssistantMessageSchema, { content: [toolUse] }),
      },
    }),
    create(EventSchema, {
      childId: 'c',
      ordinal: 1,
      payload: { case: 'userMessage', value: create(UserMessageSchema, { content: [result] }) },
    }),
    create(EventSchema, {
      childId: 'c',
      ordinal: 2,
      payload: {
        case: 'toolExecutionEnd',
        value: create(ToolExecutionEndSchema, { toolUseId: 't1' }),
      },
    }),
  ]
  const { control } = fakeControl({ stream: (_i, o) => replay(events, o?.signal) })
  const conversation = new Conversation('c', { control })
  await conversation.open()
  await flush()
  expect(conversation.blocks[0].toolCalls[0].durationMs).toBe(3500)
  conversation.dispose()
})

it('router dedupes repeated ids, preserving order, and drops garbage', () => {
  const route = parseRoute('#/c/a,a,b')
  expect(route.name).toBe('transcript')
  expect(route.ids).toEqual(['a', 'b'])

  // A segment carrying a non-id character (space, slash, %) is not a pane key.
  expect(parseRoute('#/c/a , b%2Fc').ids).toEqual(['a'])
  // All-garbage/all-duplicate collapses to the agents route.
  expect(parseRoute('#/c/,/').name).toBe('agents')
})
