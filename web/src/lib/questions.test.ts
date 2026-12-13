import { create } from '@bufbuild/protobuf'
import { get } from 'svelte/store'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { Code, ConnectError } from '@connectrpc/connect'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  QuestionChangeSchema,
  QuestionSchema,
} from '../gen/rafiki/v1/control_pb'
import type {
  AnswerGroupRequest,
  AnswerQuestionRequest,
  ListQuestionsRequest,
  Question,
  QuestionChange,
  ReplyQuestionRequest,
  WatchQuestionsRequest,
  WithdrawQuestionRequest,
} from '../gen/rafiki/v1/control_pb'
import {
  MAX_LIVE_STREAMS,
  MAX_ORIGIN_CONNECTIONS,
  MAX_TRANSCRIPT_PANES,
  transcriptPanes,
} from './router'
import {
  STATE_OPEN,
  TURN_ASKER,
  TURN_OPERATOR,
  answerIsSendable,
  answerQuestion,
  applyUpsert,
  freezeAnswer,
  groupByLedger,
  openQuestions,
  operatorTurnCount,
  pauseQuestions,
  previewGroupAccept,
  replyToQuestion,
  sendGroupAccept,
  resumeQuestions,
  setControlForTest,
  startQuestions,
  stopQuestions,
  watchState,
  withdrawQuestion,
  type ControlClient,
} from './questions.svelte'

interface StreamScript {
  changes?: QuestionChange[]
  error?: unknown
}

class FakeControl {
  watchReqs: WatchQuestionsRequest[] = []
  signals: AbortSignal[] = []
  scripts: StreamScript[] = []
  answerReqs: AnswerQuestionRequest[] = []
  groupReqs: AnswerGroupRequest[] = []
  replyReqs: ReplyQuestionRequest[] = []
  withdrawReqs: WithdrawQuestionRequest[] = []
  listReqs: ListQuestionsRequest[] = []
  listPages: Question[][] = []
  answerError: unknown
  groupError: unknown
  replyError: unknown
  withdrawError: unknown
  answerResult: Question | undefined
  groupResult: Question[] = []
  replyResult: Question | undefined
  withdrawResult: Question | undefined

  watchQuestions(
    request: WatchQuestionsRequest,
    options?: { signal?: AbortSignal },
  ): AsyncIterable<QuestionChange> {
    const script = this.scripts[this.watchReqs.length] ?? { changes: [] }
    this.watchReqs.push(request)
    if (options?.signal !== undefined) {
      this.signals.push(options.signal)
    }
    return (async function* generate() {
      for (const change of script.changes ?? []) {
        yield change
      }
      if (script.error !== undefined) {
        throw script.error
      }
    })()
  }

  listQuestions(request: ListQuestionsRequest): Promise<{
    questions: Question[]
    nextPageToken: string
  }> {
    this.listReqs.push(request)
    const page = this.listPages[this.listReqs.length - 1] ?? []
    return Promise.resolve({ questions: page, nextPageToken: '' })
  }

  async answerQuestion(request: AnswerQuestionRequest): Promise<{ question?: Question }> {
    this.answerReqs.push(request)
    if (this.answerError !== undefined) {
      throw this.answerError
    }
    return { question: this.answerResult }
  }

  async answerGroup(request: AnswerGroupRequest): Promise<{ questions: Question[] }> {
    this.groupReqs.push(request)
    if (this.groupError !== undefined) {
      throw this.groupError
    }
    return { questions: this.groupResult }
  }

  async replyQuestion(request: ReplyQuestionRequest): Promise<{ question?: Question }> {
    this.replyReqs.push(request)
    if (this.replyError !== undefined) {
      throw this.replyError
    }
    return { question: this.replyResult }
  }

  async withdrawQuestion(request: WithdrawQuestionRequest): Promise<{ question?: Question }> {
    this.withdrawReqs.push(request)
    if (this.withdrawError !== undefined) {
      throw this.withdrawError
    }
    return { question: this.withdrawResult }
  }
}

interface QuestionInit {
  id: string
  rev?: bigint
  seq?: bigint
  title?: string
  ledger?: string
  groupId?: string
  turn?: string
  state?: string
  recommended?: string
  askerClosed?: boolean
  options?: { key: string; label: string; detail?: string }[]
  createdAt?: Date
}

function question(init: QuestionInit): Question {
  return create(QuestionSchema, {
    id: init.id,
    ledger: init.ledger ?? 'projects.rafiki',
    groupId: init.groupId ?? '',
    title: init.title ?? `title ${init.id}`,
    body: `body ${init.id}`,
    rev: init.rev ?? 1n,
    seq: init.seq ?? 1n,
    state: init.state ?? STATE_OPEN,
    turn: init.turn ?? TURN_OPERATOR,
    recommended: init.recommended ?? '',
    askerClosed: init.askerClosed ?? false,
    options: (init.options ?? []).map((option) => ({
      key: option.key,
      label: option.label,
      detail: option.detail ?? '',
    })),
    createdAt: timestampFromDate(init.createdAt ?? new Date('2026-01-01T00:00:00Z')),
  })
}

function upsert(value: Question): QuestionChange {
  return create(QuestionChangeSchema, {
    seq: value.seq,
    change: { case: 'upsert', value },
  })
}

function removed(id: string, seq: bigint): QuestionChange {
  return create(QuestionChangeSchema, { seq, change: { case: 'removedId', value: id } })
}

function snapshotEnd(): QuestionChange {
  return create(QuestionChangeSchema, { change: { case: 'snapshotEnd', value: true } })
}

function heartbeat(): QuestionChange {
  return create(QuestionChangeSchema, { change: { case: 'heartbeat', value: true } })
}

let fake: FakeControl

async function flush(): Promise<void> {
  await vi.advanceTimersByTimeAsync(0)
}

function hideTab(): void {
  Object.defineProperty(document, 'visibilityState', { configurable: true, get: () => 'hidden' })
  document.dispatchEvent(new Event('visibilitychange'))
}

function showTab(): void {
  Object.defineProperty(document, 'visibilityState', { configurable: true, get: () => 'visible' })
  document.dispatchEvent(new Event('visibilitychange'))
}

beforeEach(() => {
  vi.useFakeTimers()
  vi.spyOn(Math, 'random').mockReturnValue(0)
  fake = new FakeControl()
  setControlForTest(fake as unknown as ControlClient)
  openQuestions.clear()
})

afterEach(() => {
  stopQuestions()
  openQuestions.clear()
  Object.defineProperty(document, 'visibilityState', { configurable: true, get: () => 'visible' })
  vi.restoreAllMocks()
  vi.useRealTimers()
})

it('ignores a change whose seq is not higher than the one held', async () => {
  fake.scripts = [
    {
      changes: [
        snapshotEnd(),
        upsert(question({ id: 'q_1', seq: 5n, title: 'newest' })),
        upsert(question({ id: 'q_1', seq: 4n, title: 'older' })),
        upsert(question({ id: 'q_1', seq: 5n, title: 'duplicate' })),
      ],
    },
  ]

  startQuestions()
  await flush()

  expect(openQuestions.get('q_1')?.title).toBe('newest')
  expect(openQuestions.get('q_1')?.seq).toBe(5n)
})

it('replaces the view with the snapshot instead of merging into it', async () => {
  // A question answered while the tab was disconnected is absent from the new
  // snapshot, and merging would keep its stale copy forever.
  openQuestions.set('q_gone', question({ id: 'q_gone', seq: 1n }))
  openQuestions.set('q_1', question({ id: 'q_1', seq: 2n, title: 'stale' }))
  fake.scripts = [
    {
      changes: [upsert(question({ id: 'q_1', seq: 3n, title: 'fresh' })), snapshotEnd()],
    },
  ]

  startQuestions()
  await flush()

  expect([...openQuestions.keys()]).toEqual(['q_1'])
  expect(openQuestions.get('q_1')?.title).toBe('fresh')
})

it('ignores a heartbeat, mid-stream and mid-snapshot', async () => {
  // The same two upserts, one stream carrying a heartbeat between them and one
  // without, must leave the same view.
  const script = (withHeartbeat: boolean): QuestionChange[] => [
    snapshotEnd(),
    upsert(question({ id: 'q_1', seq: 2n, title: 'one' })),
    ...(withHeartbeat ? [heartbeat()] : []),
    upsert(question({ id: 'q_2', seq: 3n, title: 'two' })),
  ]
  fake.scripts = [
    { changes: script(false) },
    { changes: script(true) },
    // A lone heartbeat, so the stream ends while the snapshot is still open.
    { changes: [heartbeat()] },
  ]

  startQuestions()
  await flush()
  const quiet = [...openQuestions.entries()].map(([id, q]) => [id, q.title, q.seq])

  stopQuestions()
  openQuestions.clear()
  startQuestions()
  await flush()
  const noisy = [...openQuestions.entries()].map(([id, q]) => [id, q.title, q.seq])
  expect(noisy).toEqual(quiet)

  // A heartbeat during the snapshot is not the snapshot-end marker: the view
  // held before the reconnect survives until the real marker replaces it.
  stopQuestions()
  openQuestions.clear()
  openQuestions.set('q_seed', question({ id: 'q_seed', seq: 1n }))
  startQuestions()
  await flush()
  expect(openQuestions.has('q_seed')).toBe(true)
})

it('applies a removal buffered before the snapshot end only when it is newer', async () => {
  openQuestions.set('q_1', question({ id: 'q_1', seq: 1n }))
  fake.scripts = [
    {
      changes: [
        upsert(question({ id: 'q_1', seq: 2n })),
        removed('q_1', 3n),
        // The snapshot copy of q_2 is NEWER than this removal, so q_2 stays.
        upsert(question({ id: 'q_2', seq: 5n })),
        removed('q_2', 4n),
        snapshotEnd(),
      ],
    },
  ]

  startQuestions()
  await flush()

  expect(openQuestions.has('q_1')).toBe(false)
  expect(openQuestions.has('q_2')).toBe(true)
})

it('removes a question that reaches a final state', async () => {
  fake.scripts = [
    {
      changes: [
        snapshotEnd(),
        upsert(question({ id: 'q_1', seq: 2n })),
        removed('q_1', 4n),
      ],
    },
  ]

  startQuestions()
  await flush()

  expect(openQuestions.has('q_1')).toBe(false)
})

it('reconnects and resnapshots after the stream fails', async () => {
  fake.scripts = [
    {
      changes: [snapshotEnd(), upsert(question({ id: 'q_1', seq: 2n }))],
      error: new ConnectError('fell behind', Code.ResourceExhausted),
    },
    { changes: [snapshotEnd()] },
  ]

  startQuestions()
  await flush()
  expect(openQuestions.has('q_1')).toBe(true)

  // The reconnect is scheduled with the jittered backoff (250ms at attempt 0
  // with Math.random pinned to 0).
  await vi.advanceTimersByTimeAsync(300)

  expect(fake.watchReqs.length).toBe(2)
  expect(openQuestions.size).toBe(0)
})

it('stops on a terminal stream error instead of reconnecting', async () => {
  fake.scripts = [{ error: new ConnectError('no credential', Code.Unauthenticated) }]

  startQuestions()
  await flush()
  await vi.advanceTimersByTimeAsync(60_000)

  expect(fake.watchReqs.length).toBe(1)
  expect(get(watchState)).toBe('stopped')
})

it('aborts the stream while the document is hidden and resnapshots on return', async () => {
  fake.scripts = [
    { changes: [snapshotEnd(), upsert(question({ id: 'q_1', seq: 2n, title: 'old' }))] },
    { changes: [snapshotEnd(), upsert(question({ id: 'q_1', seq: 5n, title: 'new' }))] },
  ]

  startQuestions()
  await flush()
  expect(openQuestions.get('q_1')?.title).toBe('old')
  expect(fake.signals[0].aborted).toBe(false)

  hideTab()
  // Pausing is a budget property, not a flag: the connection must be closed.
  expect(fake.signals[0].aborted).toBe(true)
  expect(fake.watchReqs.length).toBe(1)
  // Nothing reconnects while hidden, however long the tab stays away.
  await vi.advanceTimersByTimeAsync(120_000)
  expect(fake.watchReqs.length).toBe(1)

  showTab()
  await flush()
  expect(fake.watchReqs.length).toBe(2)
  expect(fake.signals[1].aborted).toBe(false)
  expect(openQuestions.get('q_1')?.title).toBe('new')
})

it('reports its connection state so a stale queue never looks current', async () => {
  fake.scripts = [
    {
      changes: [snapshotEnd(), upsert(question({ id: 'q_1', seq: 2n }))],
      error: new ConnectError('fell behind', Code.ResourceExhausted),
    },
  ]
  const seen: string[] = []
  const unsubscribe = watchState.subscribe((state) => seen.push(state))

  try {
    startQuestions()
    await flush()
  } finally {
    unsubscribe()
  }

  // A delivered change means the queue on screen is current; the stream then
  // failed and a retry is scheduled, which the screen must say.
  expect(seen).toEqual(['stopped', 'reconnecting', 'live', 'reconnecting'])
})

it('spends exactly one stream, however many times the shell asks for it', async () => {
  startQuestions()
  startQuestions()
  await flush()

  expect(fake.watchReqs.length).toBe(1)
})

it('accounts for every live stream within the browser connection budget', () => {
  // The pane count the router actually renders, not the constant restated:
  // raising the cap without updating the accounting fails here.
  const panes = transcriptPanes(['a', 'b', 'c', 'd']).shown.length
  expect(panes).toBe(MAX_TRANSCRIPT_PANES)
  // One rail + the panes + the questions watch, and one connection left for
  // the unary calls every screen makes.
  expect(MAX_LIVE_STREAMS).toBe(1 + panes + 1)
  expect(MAX_LIVE_STREAMS).toBeLessThan(MAX_ORIGIN_CONNECTIONS)
})

it('sends the frozen answer, not the question a later push replaced', async () => {
  const original = question({
    id: 'q_1',
    rev: 2n,
    seq: 2n,
    options: [{ key: 'a', label: 'Keep it' }],
  })
  fake.answerResult = question({ id: 'q_1', rev: 3n, seq: 9n, state: 'answered' })

  const frozen = freezeAnswer(original, 'a', '  looks good  ')
  // A push lands while the confirmation panel is on screen.
  applyUpsert(openQuestions, question({ id: 'q_1', rev: 5n, seq: 7n }))

  await answerQuestion(frozen)

  expect(fake.answerReqs[0].id).toBe('q_1')
  expect(fake.answerReqs[0].rev).toBe(2n)
  expect(fake.answerReqs[0].key).toBe('a')
  // Verbatim, never trimmed: leading/trailing whitespace and newlines are the
  // operator's markdown and every other face preserves them.
  expect(fake.answerReqs[0].text).toBe('  looks good  ')
  // The answered record leaves the open view at once.
  expect(openQuestions.has('q_1')).toBe(false)
})

it('sends the answer text byte for byte, newlines and indentation included', async () => {
  const original = question({ id: 'q_1', rev: 2n, seq: 2n, options: [{ key: 'a', label: 'A' }] })
  const words = '\n  keep it\n\n  ```\n  indented code\n  ```\n\n'

  await answerQuestion(freezeAnswer(original, '', words))

  expect(fake.answerReqs[0].text).toBe(words)
})

it('sends the reply text byte for byte, newlines and indentation included', async () => {
  const words = '  first line\n\n    indented\nsecond line  \n'

  await replyToQuestion('q_1', 2n, words)

  expect(fake.replyReqs[0].text).toBe(words)
})

it('treats whitespace alone as empty only when there is no key', () => {
  const free = question({ id: 'q_1', options: [] })
  const keyed = question({ id: 'q_1', options: [{ key: 'a', label: 'A' }] })

  // Nothing to say: not sendable, and the payload is still the typed bytes.
  const blank = freezeAnswer(free, '', ' \n\t ')
  expect(answerIsSendable(blank)).toBe(false)
  expect(blank.text).toBe(' \n\t ')

  // A chosen option is the answer; the words ride along verbatim.
  const withKey = freezeAnswer(keyed, 'a', ' \n\t ')
  expect(answerIsSendable(withKey)).toBe(true)
  expect(withKey.text).toBe(' \n\t ')

  expect(answerIsSendable(freezeAnswer(free, '', '  words  '))).toBe(true)
  expect(answerIsSendable(null)).toBe(false)
})

it('sends exactly the previewed group list, even after a later revision push', async () => {
  const group = [
    question({
      id: 'q_1',
      groupId: 'g_1',
      rev: 2n,
      seq: 2n,
      recommended: 'a',
      options: [{ key: 'a', label: 'A' }],
    }),
    // Waiting on the asker: never previewed.
    question({ id: 'q_2', groupId: 'g_1', rev: 3n, seq: 3n, turn: TURN_ASKER, recommended: 'a' }),
    // No recommendation: never previewed.
    question({ id: 'q_3', groupId: 'g_1', rev: 4n, seq: 4n }),
    question({
      id: 'q_4',
      groupId: 'g_1',
      rev: 7n,
      seq: 7n,
      recommended: 'b',
      options: [{ key: 'b', label: 'B' }],
    }),
    // Another group: never previewed.
    question({ id: 'q_5', groupId: 'g_2', rev: 8n, seq: 8n, recommended: 'a' }),
  ]
  for (const row of group) {
    openQuestions.set(row.id, row)
  }

  const preview = previewGroupAccept(openQuestions.values(), 'g_1')
  expect(preview.rows.map((row) => row.id)).toEqual(['q_1', 'q_4'])
  expect(preview.rows.map((row) => row.key)).toEqual(['a', 'b'])

  // The asker edits q_1 after the preview; the confirm still sends rev 2.
  applyUpsert(openQuestions, question({ id: 'q_1', groupId: 'g_1', rev: 5n, seq: 9n, recommended: 'a' }))
  await sendGroupAccept(preview)

  expect(fake.groupReqs[0].groupId).toBe('g_1')
  expect(fake.groupReqs[0].items.map((item) => [item.id, item.rev])).toEqual([
    ['q_1', 2n],
    ['q_4', 7n],
  ])
})

it('counts only operator-turn questions for the nav link', () => {
  openQuestions.set('q_1', question({ id: 'q_1', turn: TURN_OPERATOR }))
  openQuestions.set('q_2', question({ id: 'q_2', turn: TURN_ASKER }))
  openQuestions.set('q_3', question({ id: 'q_3', turn: TURN_OPERATOR }))

  expect(operatorTurnCount()).toBe(2)
})

it('groups the queue by ledger in created_at then id order', () => {
  const later = question({ id: 'q_3', ledger: 'zeta', createdAt: new Date('2026-01-02T00:00:00Z') })
  const first = question({ id: 'q_2', ledger: 'alpha', createdAt: new Date('2026-01-01T00:00:00Z') })
  const second = question({ id: 'q_1', ledger: 'alpha', createdAt: new Date('2026-01-03T00:00:00Z') })

  const groups = groupByLedger([later, second, first])

  expect(groups.map((group) => group.ledger)).toEqual(['alpha', 'zeta'])
  expect(groups[0].questions.map((row) => row.id)).toEqual(['q_2', 'q_1'])
})

it('refuses a stale answer without retrying it', async () => {
  const stale = new ConnectError('question changed', Code.FailedPrecondition)
  fake.answerError = stale
  const held = question({ id: 'q_1', rev: 2n, seq: 2n })
  openQuestions.set('q_1', held)

  await expect(answerQuestion(freezeAnswer(held, '', 'my words'))).rejects.toBe(stale)
  // A FailedPrecondition is a decision, not a transport failure: exactly one
  // call was made and nothing was retried behind the operator's back.
  expect(fake.answerReqs.length).toBe(1)
})

it('replies against the revision the operator saw', async () => {
  openQuestions.set('q_1', question({ id: 'q_1', rev: 4n, seq: 4n }))

  await replyToQuestion('q_1', 4n, 'a reply')

  expect(fake.replyReqs[0].id).toBe('q_1')
  expect(fake.replyReqs[0].rev).toBe(4n)
  expect(fake.replyReqs[0].text).toBe('a reply')
})

it('withdraws against the revision the operator saw', async () => {
  fake.withdrawResult = question({ id: 'q_1', rev: 5n, seq: 5n, state: 'withdrawn' })
  openQuestions.set('q_1', question({ id: 'q_1', rev: 4n, seq: 4n }))

  await withdrawQuestion('q_1', 4n)

  expect(fake.withdrawReqs[0].id).toBe('q_1')
  expect(fake.withdrawReqs[0].expectRev).toBe(4n)
  expect(openQuestions.has('q_1')).toBe(false)
})

it('pause and resume are no-ops on a stopped watch', () => {
  pauseQuestions()
  resumeQuestions()
  expect(fake.watchReqs.length).toBe(0)
})
