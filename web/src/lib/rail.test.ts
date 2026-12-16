import { create } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  AgentStatusSchema,
  ChildClosedSchema,
  ChildRenamedSchema,
  ChildSpawnedSchema,
  EventSchema,
} from '../gen/rafiki/v1/event_pb'
import type { Event } from '../gen/rafiki/v1/event_pb'
import { ChildSummarySchema } from '../gen/rafiki/v1/control_pb'
import type {
  ChildSummary,
  StreamEventsRequest,
} from '../gen/rafiki/v1/control_pb'
import {
  children,
  latest,
  setControlForTest,
  startRail,
  stopRail,
  type ControlClient,
} from './rail.svelte'

interface StreamScript {
  events?: Event[]
  error?: unknown
}

class FakeControl {
  listCalls = 0
  listFailures = 0
  streamReqs: StreamEventsRequest[] = []
  getChildCalls: string[] = []
  summaries: ChildSummary[] = []
  scripts: StreamScript[] = []
  childById: { [id: string]: ChildSummary } = {}

  listChildren(): Promise<{ children: ChildSummary[] }> {
    this.listCalls++
    if (this.listFailures > 0) {
      this.listFailures--
      return Promise.reject(new Error('list failed'))
    }
    return Promise.resolve({ children: this.summaries })
  }

  getChild(request: { childId: string }): Promise<{ child: ChildSummary | undefined }> {
    this.getChildCalls.push(request.childId)
    return Promise.resolve({ child: this.childById[request.childId] })
  }

  streamEvents(request: StreamEventsRequest): AsyncIterable<Event> {
    const script = this.scripts[this.streamReqs.length] ?? { events: [] }
    this.streamReqs.push(request)
    return (async function* generate() {
      for (const event of script.events ?? []) {
        yield event
      }
      if (script.error !== undefined) {
        throw script.error
      }
    })()
  }
}

function summary(init: {
  childId: string
  name?: string
  status?: string
  latestOrdinal?: number
  labels?: Record<string, string>
}): ChildSummary {
  return create(ChildSummarySchema, {
    childId: init.childId,
    name: init.name ?? init.childId,
    status: init.status ?? 'idle',
    kind: 'fundi',
    model: 'openrouter/x',
    latestOrdinal: init.latestOrdinal,
    labels: init.labels,
  })
}

function statusEvent(childId: string, state: string, ordinal?: number): Event {
  return create(EventSchema, {
    childId,
    ordinal,
    payload: {
      case: 'agentStatus',
      value: create(AgentStatusSchema, { state }),
    },
  })
}

function renamedEvent(childId: string, name: string, ordinal?: number): Event {
  return create(EventSchema, {
    childId,
    ordinal,
    payload: {
      case: 'childRenamed',
      value: create(ChildRenamedSchema, { name }),
    },
  })
}

function spawnedEvent(childId: string, parentId = '', ordinal = 0): Event {
  return create(EventSchema, {
    childId,
    ordinal,
    payload: {
      case: 'childSpawned',
      value: create(ChildSpawnedSchema, { childId, parentId, name: childId }),
    },
  })
}

let fake: FakeControl

async function flush(): Promise<void> {
  await vi.advanceTimersByTimeAsync(0)
}

beforeEach(() => {
  vi.useFakeTimers()
  vi.spyOn(Math, 'random').mockReturnValue(0)
  fake = new FakeControl()
  setControlForTest(fake as unknown as ControlClient)
})

afterEach(() => {
  stopRail()
  vi.restoreAllMocks()
  vi.useRealTimers()
})

it('seeds cursor from list', async () => {
  fake.summaries = [summary({ childId: 'c_1', latestOrdinal: 5 })]
  startRail()
  await flush()

  expect(fake.listCalls).toBe(1)
  expect(fake.streamReqs.length).toBe(1)
  expect(fake.streamReqs[0].cursor?.ordinals).toEqual({ c_1: 5 })
  expect(latest.get('c_1')).toBe(5)
  expect(children.get('c_1')?.status).toBe('idle')
})

it('child_spawned fetches and inserts row', async () => {
  fake.summaries = []
  fake.childById['c_9'] = summary({ childId: 'c_9', name: 'worker', status: 'streaming' })
  fake.scripts = [{ events: [spawnedEvent('c_9')] }]

  startRail()
  await flush()
  await flush()

  expect(fake.getChildCalls).toContain('c_9')
  expect(children.get('c_9')?.name).toBe('worker')
  expect(children.get('c_9')?.status).toBe('streaming')
})

it('ordinal max-tracked and unset ordinal ignored', async () => {
  fake.summaries = [summary({ childId: 'c_1', latestOrdinal: 2 })]
  fake.scripts = [
    {
      events: [statusEvent('c_1', 'streaming', 4), statusEvent('c_1', 'idle')],
    },
  ]

  startRail()
  await flush()

  expect(latest.get('c_1')).toBe(4)
  expect(children.get('c_1')?.status).toBe('idle')
})

// The Agents table and transcript badge render a row's status text verbatim,
// so a status this UI has no case for still shows as itself.
it.each(['maintenance', 'some_future_status'])('status %s reaches the row verbatim', async (state) => {
  fake.summaries = [summary({ childId: 'c_1', latestOrdinal: 0 })]
  fake.scripts = [{ events: [statusEvent('c_1', state, 1)] }]

  startRail()
  await flush()

  expect(children.get('c_1')?.status).toBe(state)
  expect(latest.get('c_1')).toBe(1)
})

it('childRenamed updates the row name', async () => {
  fake.summaries = [summary({ childId: 'c_1' })]
  fake.scripts = [{ events: [renamedEvent('c_1', 'shiny', 3)] }]

  startRail()
  await flush()

  expect(children.get('c_1')?.name).toBe('shiny')
})

it('unset latest_ordinal seeds -1', async () => {
  fake.summaries = [summary({ childId: 'c_1' })]
  startRail()
  await flush()

  expect(latest.get('c_1')).toBe(-1)
  expect(fake.streamReqs[0].cursor?.ordinals).toEqual({ c_1: -1 })
})

it('startRail idempotent and restartable', async () => {
  fake.summaries = [summary({ childId: 'c_1' })]
  startRail()
  startRail()
  await flush()

  expect(fake.listCalls).toBe(1)

  stopRail()
  startRail()
  await flush()

  expect(fake.listCalls).toBe(2)
  expect(fake.streamReqs.length).toBe(2)
})

it('reconnects with current cursor', async () => {
  fake.summaries = [summary({ childId: 'c_1', latestOrdinal: 0 })]
  fake.scripts = [
    { events: [statusEvent('c_1', 'streaming', 7)] },
    { events: [] },
  ]

  startRail()
  await flush()
  expect(fake.streamReqs.length).toBe(1)

  // The first stream ended; the backoff timer reopens with the cursor advanced.
  await vi.advanceTimersByTimeAsync(250)
  await flush()

  expect(fake.streamReqs.length).toBe(2)
  expect(fake.streamReqs[1].cursor?.ordinals).toEqual({ c_1: 7 })
})

it('re-seeds after a transient seed failure', async () => {
  fake.summaries = [summary({ childId: 'c_1', latestOrdinal: 3 })]
  fake.listFailures = 1

  startRail()
  await flush()
  expect(fake.listCalls).toBe(1)
  // A failed seed must not open a stream over an empty board.
  expect(fake.streamReqs.length).toBe(0)

  await vi.advanceTimersByTimeAsync(250)
  await flush()
  expect(fake.listCalls).toBe(2)
  expect(fake.streamReqs.length).toBe(1)
  expect(fake.streamReqs[0].cursor?.ordinals).toEqual({ c_1: 3 })
  expect(children.get('c_1')?.status).toBe('idle')
})

it('stops on unauthenticated', async () => {
  fake.summaries = [summary({ childId: 'c_1' })]
  fake.scripts = [{ error: new ConnectError('no credential', Code.Unauthenticated) }]

  startRail()
  await flush()
  expect(fake.streamReqs.length).toBe(1)

  await vi.advanceTimersByTimeAsync(60_000)
  expect(fake.streamReqs.length).toBe(1)
})

function closedEvent(childId: string, ordinal?: number): Event {
  return create(EventSchema, {
    childId,
    ordinal,
    payload: {
      case: 'childClosed',
      value: create(ChildClosedSchema, {}),
    },
  })
}

it('child_closed re-lists and drops the row the daemon no longer reports', async () => {
  fake.summaries = [summary({ childId: 'c_1' }), summary({ childId: 'c_2', status: 'exited' })]
  // Stream 1 ends empty; the close arrives on the reconnect, after the board
  // has been seeded with both rows.
  fake.scripts = [{ events: [] }, { events: [closedEvent('c_2', 9)] }]

  startRail()
  await flush()
  expect(children.has('c_2')).toBe(true)

  // The close happened in another client: this board's re-list no longer
  // reports c_2.
  fake.summaries = [summary({ childId: 'c_1' })]
  await vi.advanceTimersByTimeAsync(250)
  for (let i = 0; i < 5; i++) {
    await flush()
  }

  expect(fake.listCalls).toBe(2)
  expect(children.has('c_2')).toBe(false)
  expect(latest.has('c_2')).toBe(false)
  expect(children.has('c_1')).toBe(true)
})

it('a close reconcile never rewrites a row status from a stale snapshot', async () => {
  fake.summaries = [summary({ childId: 'c_1' }), summary({ childId: 'c_2' })]
  fake.scripts = [{ events: [] }, { events: [closedEvent('c_2', 11)] }]

  startRail()
  await flush()

  // The child died and the board folded the exit; the snapshot the reconcile
  // reads still says idle.
  children.set('c_2', { ...children.get('c_2')!, status: 'exited' })

  await vi.advanceTimersByTimeAsync(250)
  for (let i = 0; i < 5; i++) {
    await flush()
  }

  expect(children.get('c_2')?.status).toBe('exited')
})

it('a seed retires rows the daemon no longer lists', async () => {
  fake.summaries = [summary({ childId: 'c_1' }), summary({ childId: 'c_2' })]
  startRail()
  await flush()
  expect(children.size).toBe(2)

  // A reconnect re-seeds; the child closed during the disconnect is gone.
  fake.summaries = [summary({ childId: 'c_1' })]
  fake.scripts = [{ events: [] }]
  stopRail()
  startRail()
  await flush()

  expect(children.has('c_2')).toBe(false)
  expect(children.size).toBe(1)
})


it('adoption re-lists the parent without erasing the worker status', async () => {
  fake.summaries = [summary({ childId: 'c_old' }), summary({ childId: 'c_worker', labels: { 'rafiki/parent': 'c_old' } })]
  const event = spawnedEvent('c_new')
  if (event.payload.case !== 'childSpawned') throw new Error('not a spawn event')
  event.payload.value.adoptedChildIds = ['c_worker']
  fake.scripts = [{ events: [] }, { events: [event] }]
  fake.childById['c_new'] = summary({ childId: 'c_new' })
  startRail()
  await flush()
  expect(children.get('c_worker')?.parentId).toBe('c_old')
  children.set('c_worker', { ...children.get('c_worker')!, status: 'exited' })
  fake.summaries = [summary({ childId: 'c_new' }), summary({ childId: 'c_worker', labels: { 'rafiki/parent': 'c_new' } })]
  await vi.advanceTimersByTimeAsync(250)
  await flush()
  expect(children.get('c_worker')?.parentId).toBe('c_new')
  expect(children.get('c_worker')?.status).toBe('exited')
})
