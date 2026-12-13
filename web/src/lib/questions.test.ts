import { create } from '@bufbuild/protobuf'
import { get } from 'svelte/store'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { Code, ConnectError } from '@connectrpc/connect'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  QuestionChangeSchema,
  QuestionEventSchema,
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
  OTHER_NUMBER,
  STATE_OPEN,
  TURN_ASKER,
  TURN_OPERATOR,
  answerPayload,
  answerQuestion,
  applyUpsert,
  choiceNumber,
  choiceUnavailable,
  chooseKey,
  chooseOther,
  digitShortcut,
  emptyQuestionDraft,
  groupByLedger,
  initialAnswerDraft,
  initialChoice,
  initialNumber,
  isAwaitingOperator,
  mergeStaleDraft,
  nextOperatorQuestion,
  openQuestions,
  operatorTurnCount,
  operatorTurnQuestions,
  optionRows,
  pauseQuestions,
  previewGroupAccept,
  queueOrder,
  replyToQuestion,
  sendGroupAccept,
  shortcutPayload,
  staleNotice,
  threadRows,
  resumeQuestions,
  setControlForTest,
  startQuestions,
  stopQuestions,
  watchState,
  withdrawQuestion,
  type AnswerDraft,
  type ControlClient,
  type QuestionDraft,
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
  reason?: string
  askerClosed?: boolean
  options?: { key: string; label: string; detail?: string }[]
  events?: {
    seq: bigint
    kind: string
    authorKind?: string
    author?: string
    rev?: bigint
    text?: string
  }[]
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
    reason: init.reason ?? '',
    askerClosed: init.askerClosed ?? false,
    options: (init.options ?? []).map((option) => ({
      key: option.key,
      label: option.label,
      detail: option.detail ?? '',
    })),
    events: (init.events ?? []).map((event) =>
      create(QuestionEventSchema, {
        seq: event.seq,
        kind: event.kind,
        authorKind: event.authorKind ?? TURN_ASKER,
        author: event.author ?? 'c_asker',
        rev: event.rev ?? 1n,
        text: event.text ?? '',
        createdAt: timestampFromDate(init.createdAt ?? new Date('2026-01-01T00:00:00Z')),
      }),
    ),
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

it('numbers the options from 1 in the agent order and Other as 0', () => {
  const numbered = question({
    id: 'q_1',
    options: [
      { key: 'beta', label: 'Beta' },
      { key: 'alpha', label: 'Alpha' },
      { key: 'gamma', label: 'Gamma' },
    ],
  })

  // The display number is the position, never the key: the agent's own keys
  // are unordered and are only what goes on the wire.
  expect(optionRows(numbered).map((row) => [row.number, row.key, row.label])).toEqual([
    [1, 'beta', 'Beta'],
    [2, 'alpha', 'Alpha'],
    [3, 'gamma', 'Gamma'],
  ])
  expect(OTHER_NUMBER).toBe(0)
})

it('marks the recommended option and opens the form on it', () => {
  const recommended = question({
    id: 'q_1',
    recommended: 'alpha',
    reason: 'because it is cheapest',
    options: [
      { key: 'beta', label: 'Beta' },
      { key: 'alpha', label: 'Alpha', detail: 'the detail' },
    ],
  })

  expect(optionRows(recommended).map((row) => row.recommended)).toEqual([false, true])
  expect(optionRows(recommended)[1].detail).toBe('the detail')
  expect(initialNumber(recommended)).toBe(2)
  // The form opens on the recommended option held by its KEY, and the number is
  // only the position it sits at.
  expect(initialChoice(recommended)).toEqual({ kind: 'option', key: 'alpha' })
  expect(initialAnswerDraft(recommended)).toEqual({
    choice: { kind: 'option', key: 'alpha' },
    comment: '',
    other: '',
  })

  // No recommendation: nothing is chosen, and Answer stays disabled until the
  // operator picks. No options at all: Other is the only row, so it is chosen.
  expect(initialNumber(question({ id: 'q_2', options: [{ key: 'a', label: 'A' }] }))).toBeNull()
  expect(initialChoice(question({ id: 'q_2', options: [{ key: 'a', label: 'A' }] }))).toEqual({
    kind: 'none',
  })
  expect(initialNumber(question({ id: 'q_3', options: [] }))).toBe(OTHER_NUMBER)
  expect(initialChoice(question({ id: 'q_3', options: [] }))).toEqual({ kind: 'other' })
})

it('sends the option key with an optional comment', () => {
  const q = question({
    id: 'q_1',
    options: [
      { key: 'keep', label: 'Keep' },
      { key: 'drop', label: 'Drop' },
    ],
  })

  // No comment: the key alone.
  expect(answerPayload(q, { choice: { kind: 'option', key: 'keep' }, comment: '', other: '' })).toEqual(
    { key: 'keep', text: '' },
  )
  // The comment rides along verbatim, whitespace and all.
  expect(
    answerPayload(q, { choice: { kind: 'option', key: 'drop' }, comment: '  if cheap  ', other: '' }),
  ).toEqual({ key: 'drop', text: '  if cheap  ' })
  // Nothing chosen, or a key this revision does not offer: nothing to send.
  expect(answerPayload(q, { choice: { kind: 'none' }, comment: '', other: '' })).toBeNull()
  expect(
    answerPayload(q, { choice: { kind: 'option', key: 'gone' }, comment: '', other: '' }),
  ).toBeNull()
})

it('sends Other as the whole answer with no key', () => {
  const q = question({ id: 'q_1', options: [{ key: 'a', label: 'A' }] })
  const words = '\n  my own words\n\n  ```\n  code\n  ```\n'

  // Other's text IS the answer: no key, and any comment belongs to no option.
  expect(
    answerPayload(q, { choice: { kind: 'other' }, comment: 'ignored', other: words }),
  ).toEqual({ key: '', text: words })
})

it('refuses to send Other with no words', () => {
  const q = question({ id: 'q_1', options: [] })

  // Whitespace alone is no words; `trim()` decides emptiness only and never
  // rewrites the text that is sent.
  expect(answerPayload(q, { choice: { kind: 'other' }, comment: '', other: ' \n\t ' })).toBeNull()
  expect(
    answerPayload(q, { choice: { kind: 'other' }, comment: 'a comment', other: '' }),
  ).toBeNull()
  expect(shortcutPayload(q, OTHER_NUMBER)).toBeNull()
})

it('answers a digit with the option alone, never the comment', () => {
  const q = question({
    id: 'q_1',
    options: [
      { key: 'keep', label: 'Keep' },
      { key: 'drop', label: 'Drop' },
    ],
  })

  expect(shortcutPayload(q, 2)).toEqual({ key: 'drop', text: '' })
  expect(shortcutPayload(q, 9)).toBeNull()
})

it('moves to the next operator-turn question in list order, then to the list', () => {
  const rows = [
    question({ id: 'q_1', ledger: 'alpha' }),
    question({ id: 'q_2', ledger: 'alpha', turn: TURN_ASKER }),
    question({ id: 'q_3', ledger: 'zeta' }),
    question({ id: 'q_4', ledger: 'zeta' }),
  ]

  // The asker-turn question is skipped, and the walk crosses ledgers in the
  // order the list shows them.
  expect(queueOrder(rows).map((row) => row.id)).toEqual(['q_1', 'q_2', 'q_3', 'q_4'])
  expect(nextOperatorQuestion(rows, 'q_1')?.id).toBe('q_3')
  expect(nextOperatorQuestion(rows, 'q_2')?.id).toBe('q_3')
  expect(nextOperatorQuestion(rows, 'q_3')?.id).toBe('q_4')
  // Nothing left waiting on the operator: the view returns to the list.
  expect(nextOperatorQuestion(rows, 'q_4')).toBeUndefined()
})

it('ignores a digit typed into a text field', () => {
  function press(node: Element, key: string): KeyboardEvent {
    const event = new KeyboardEvent('keydown', { key, bubbles: true })
    node.dispatchEvent(event)
    return event
  }

  const input = document.createElement('input')
  const textarea = document.createElement('textarea')
  const editable = document.createElement('div')
  editable.setAttribute('contenteditable', 'true')
  const button = document.createElement('button')

  expect(digitShortcut(press(input, '1'), input)).toBeNull()
  expect(digitShortcut(press(textarea, '0'), textarea)).toBeNull()
  expect(digitShortcut(press(editable, '2'), editable)).toBeNull()
  // The focused field is text entry even when the event's target is elsewhere.
  expect(digitShortcut(press(button, '1'), textarea)).toBeNull()

  expect(digitShortcut(press(button, '1'), button)).toBe(1)
  expect(digitShortcut(press(button, '0'), button)).toBe(OTHER_NUMBER)
  expect(digitShortcut(press(button, 'a'), button)).toBeNull()
  expect(digitShortcut(press(button, '12'), button)).toBeNull()
})

it('keeps digits live while an option radio has focus', () => {
  function press(node: Element, key: string): KeyboardEvent {
    const event = new KeyboardEvent('keydown', { key, bubbles: true })
    node.dispatchEvent(event)
    return event
  }

  // Clicking or tabbing to an option leaves a radio focused, and a radio takes
  // no typed text: digits must still answer. Only a text entry goes inert.
  const radio = document.createElement('input')
  radio.type = 'radio'
  radio.checked = true
  document.body.appendChild(radio)
  try {
    radio.focus()
    expect(document.activeElement).toBe(radio)
    expect(digitShortcut(press(radio, '2'), document.activeElement)).toBe(2)
    expect(digitShortcut(press(radio, '0'), radio)).toBe(OTHER_NUMBER)
  } finally {
    radio.remove()
  }

  // Every other input type that takes no text behaves the same.
  const noText = [
    'checkbox',
    'button',
    'submit',
    'reset',
    'range',
    'color',
    'file',
    'image',
    'hidden',
  ]
  for (const type of noText) {
    const control = document.createElement('input')
    control.type = type
    expect(digitShortcut(press(control, '1'), control)).toBe(1)
  }

  // A text input still swallows the digit, whatever its type.
  const textTypes = [
    'text',
    'search',
    'email',
    'url',
    'tel',
    'password',
    'number',
    'date',
    'datetime-local',
    'time',
    'month',
    'week',
  ]
  for (const type of textTypes) {
    const field = document.createElement('input')
    field.type = type
    expect(digitShortcut(press(field, '1'), field)).toBeNull()
  }

  // An input with no type is a text input, and so is one whose type the list
  // has never heard of.
  const plain = document.createElement('input')
  expect(digitShortcut(press(plain, '1'), plain)).toBeNull()
  const unknown = document.createElement('input')
  unknown.setAttribute('type', 'some-new-type')
  expect(digitShortcut(press(unknown, '1'), unknown)).toBeNull()
})

it('maps each thread event to a chat row or a system line, in seq order', () => {
  const q = question({
    id: 'q_1',
    title: 'Which volume?',
    events: [
      // Deliberately out of order: the thread is rendered by seq.
      { seq: 5n, kind: 'withdraw', authorKind: TURN_OPERATOR },
      { seq: 1n, kind: 'create', authorKind: TURN_ASKER },
      { seq: 4n, kind: 'edit', authorKind: TURN_ASKER, rev: 2n },
      { seq: 2n, kind: 'reply', authorKind: TURN_OPERATOR, text: 'one moment' },
      { seq: 3n, kind: 'reply', authorKind: TURN_ASKER, text: 'take your time' },
      { seq: 6n, kind: 'answer', authorKind: TURN_OPERATOR },
      { seq: 7n, kind: 'withdraw', authorKind: TURN_ASKER },
    ],
  })

  expect(threadRows(q).map((row) => [row.seq, row.side, row.text])).toEqual([
    [1n, 'asker', 'Which volume?'],
    [2n, 'operator', 'one moment'],
    [3n, 'asker', 'take your time'],
    // An edit's rev is the revision it replaced, so the line names the one it
    // produced.
    [4n, 'system', 'agent updated the question (rev 3)'],
    [5n, 'system', 'you dismissed the question'],
    // An answer with no text and no option named still says what happened.
    [6n, 'system', 'you answered the question'],
    [7n, 'system', 'agent withdrew the question'],
  ])
})

it('names the answer in the thread: the operator text, else the option label', () => {
  const options = [
    { key: 'keep', label: 'Keep it' },
    { key: 'drop', label: 'Drop it' },
  ]

  // Other's words ride the event, so they are the answer's text.
  const other = question({
    id: 'q_1',
    options,
    events: [{ seq: 2n, kind: 'answer', authorKind: TURN_OPERATOR, text: 'my own words' }],
  })
  expect(threadRows(other).map((row) => row.text)).toEqual(['Answered: my own words'])

  // An option plus a comment: the comment is the event's text, verbatim.
  const commented = question({
    id: 'q_1',
    options,
    events: [{ seq: 2n, kind: 'answer', authorKind: TURN_OPERATOR, text: '  if cheap  ' }],
  })
  commented.answerKey = 'drop'
  expect(threadRows(commented).map((row) => row.text)).toEqual(['Answered: if cheap'])

  // An option alone has no event text: the record's key is resolved to the
  // option's label, never shown as a raw key.
  const bare = question({
    id: 'q_1',
    options,
    events: [{ seq: 2n, kind: 'answer', authorKind: TURN_OPERATOR }],
  })
  bare.answerKey = 'keep'
  expect(threadRows(bare).map((row) => row.text)).toEqual(['Answered: Keep it'])

  // A key the revision no longer names falls back to the key itself.
  const stale = question({
    id: 'q_1',
    options,
    events: [{ seq: 2n, kind: 'answer', authorKind: TURN_OPERATOR }],
  })
  stale.answerKey = 'gone'
  expect(threadRows(stale).map((row) => row.text)).toEqual(['Answered: gone'])
})

it('keeps every draft when a stale refusal swaps in the current question', () => {
  const draft: QuestionDraft = {
    answer: { choice: { kind: 'option', key: 'keep' }, comment: 'keep me', other: 'and me' },
    reply: 'my reply',
  }
  const current = question({
    id: 'q_1',
    rev: 3n,
    options: [
      { key: 'drop', label: 'Drop' },
      { key: 'keep', label: 'Keep' },
    ],
  })

  const merged = mergeStaleDraft(draft, 2n, current)

  // Nothing the operator typed is lost; only the notice moves. The choice is
  // held by key, so it is the same option even though it now sits at 2.
  expect(merged.draft).toBe(draft)
  expect(merged.draft.answer).toEqual({
    choice: { kind: 'option', key: 'keep' },
    comment: 'keep me',
    other: 'and me',
  })
  expect(merged.draft.reply).toBe('my reply')
  expect(choiceNumber(current, merged.draft.answer)).toBe(2)
  expect(answerPayload(current, merged.draft.answer)).toEqual({ key: 'keep', text: 'keep me' })
  expect(merged.notice).toBe('question changed (rev 2 → 3)')

  // A refusal that did not move the revision (a group answer refused for
  // another question) names no revisions rather than inventing them.
  expect(staleNotice(2n, 2n)).toBe('question changed')
})

it('keeps the chosen option through a reordered stale revision', () => {
  const before = question({
    id: 'q_1',
    rev: 1n,
    options: [
      { key: 'alpha', label: 'Alpha' },
      { key: 'beta', label: 'Beta' },
      { key: 'gamma', label: 'Gamma' },
    ],
  })
  const draft: QuestionDraft = {
    answer: chooseKey(initialAnswerDraft(before), 'beta'),
    reply: '',
  }
  expect(choiceNumber(before, draft.answer)).toBe(2)

  // The asker reorders: beta is now last, and a display number would answer
  // with gamma instead.
  const after = question({
    id: 'q_1',
    rev: 2n,
    options: [
      { key: 'gamma', label: 'Gamma' },
      { key: 'alpha', label: 'Alpha' },
      { key: 'beta', label: 'Beta' },
    ],
  })
  const merged = mergeStaleDraft(draft, 1n, after)

  expect(choiceNumber(after, merged.draft.answer)).toBe(3)
  expect(choiceUnavailable(after, merged.draft.answer)).toBe(false)
  expect(answerPayload(after, merged.draft.answer)).toEqual({ key: 'beta', text: '' })
})

it('keeps the chosen option through a stale revision that inserts one', () => {
  const before = question({
    id: 'q_1',
    rev: 1n,
    options: [
      { key: 'alpha', label: 'Alpha' },
      { key: 'beta', label: 'Beta' },
    ],
  })
  const draft: QuestionDraft = {
    answer: chooseKey(initialAnswerDraft(before), 'beta'),
    reply: '',
  }

  const after = question({
    id: 'q_1',
    rev: 2n,
    options: [
      { key: 'new', label: 'New' },
      { key: 'alpha', label: 'Alpha' },
      { key: 'beta', label: 'Beta' },
    ],
  })
  const merged = mergeStaleDraft(draft, 1n, after)

  expect(choiceNumber(after, merged.draft.answer)).toBe(3)
  expect(answerPayload(after, merged.draft.answer)).toEqual({ key: 'beta', text: '' })
})

it('keeps the chosen option through a stale revision that removes another one', () => {
  const before = question({
    id: 'q_1',
    rev: 1n,
    options: [
      { key: 'alpha', label: 'Alpha' },
      { key: 'beta', label: 'Beta' },
      { key: 'gamma', label: 'Gamma' },
    ],
  })
  const draft: QuestionDraft = {
    answer: chooseKey(initialAnswerDraft(before), 'gamma'),
    reply: 'my reply',
  }

  const after = question({
    id: 'q_1',
    rev: 2n,
    options: [
      { key: 'beta', label: 'Beta' },
      { key: 'gamma', label: 'Gamma' },
    ],
  })
  const merged = mergeStaleDraft(draft, 1n, after)

  expect(choiceNumber(after, merged.draft.answer)).toBe(2)
  expect(answerPayload(after, merged.draft.answer)).toEqual({ key: 'gamma', text: '' })
})

it('keeps a removed option chosen and unavailable rather than selecting another', () => {
  const before = question({
    id: 'q_1',
    rev: 1n,
    options: [
      { key: 'alpha', label: 'Alpha' },
      { key: 'beta', label: 'Beta' },
      { key: 'gamma', label: 'Gamma' },
    ],
  })
  const draft: QuestionDraft = {
    answer: {
      ...chooseKey(initialAnswerDraft(before), 'beta'),
      comment: 'my comment',
      other: 'my words',
    },
    reply: 'my reply',
  }

  // beta is gone; gamma now sits where beta used to. Nothing may be sent, and
  // nothing may be silently re-pointed at gamma.
  const after = question({
    id: 'q_1',
    rev: 2n,
    options: [
      { key: 'alpha', label: 'Alpha' },
      { key: 'gamma', label: 'Gamma' },
    ],
  })
  const merged = mergeStaleDraft(draft, 1n, after)

  expect(merged.draft.answer.choice).toEqual({ kind: 'option', key: 'beta' })
  expect(choiceNumber(after, merged.draft.answer)).toBeNull()
  expect(choiceUnavailable(after, merged.draft.answer)).toBe(true)
  expect(answerPayload(after, merged.draft.answer)).toBeNull()
  // Every word the operator typed survives the swap.
  expect(merged.draft.answer.comment).toBe('my comment')
  expect(merged.draft.answer.other).toBe('my words')
  expect(merged.draft.reply).toBe('my reply')
  // Other is still selectable, and still carries its own words as the answer.
  expect(answerPayload(after, chooseOther(merged.draft.answer))).toEqual({
    key: '',
    text: 'my words',
  })
  expect(answerPayload(after, chooseOther({ ...merged.draft.answer, other: ' ' }))).toBeNull()
})

it('sends the answer at the revision on screen when it is pressed', async () => {
  const original = question({
    id: 'q_1',
    rev: 2n,
    seq: 2n,
    options: [{ key: 'a', label: 'Keep it' }],
  })
  fake.answerResult = question({ id: 'q_1', rev: 3n, seq: 9n, state: 'answered' })
  openQuestions.set('q_1', original)

  const payload = answerPayload(original, {
    choice: { kind: 'option', key: 'a' },
    comment: '  looks good  ',
    other: '',
  })
  await answerQuestion(original.id, original.rev, payload!)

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
  const words = '\n  keep it\n\n  ```\n  indented code\n  ```\n\n'

  await answerQuestion('q_1', 2n, { key: '', text: words })

  expect(fake.answerReqs[0].key).toBe('')
  expect(fake.answerReqs[0].text).toBe(words)
})

it('sends the reply text byte for byte, newlines and indentation included', async () => {
  const words = '  first line\n\n    indented\nsecond line  \n'

  await replyToQuestion('q_1', 2n, words)

  expect(fake.replyReqs[0].text).toBe(words)
})

it('choosing an option keeps the Other text and drops a comment typed for another one', () => {
  const draft: AnswerDraft = {
    choice: { kind: 'option', key: 'alpha' },
    comment: 'my comment',
    other: 'my words',
  }

  // A comment belongs to the option it was typed for: switching options drops
  // it rather than sending option 2's words with option 3.
  expect(chooseKey(draft, 'beta')).toEqual({
    choice: { kind: 'option', key: 'beta' },
    comment: '',
    other: 'my words',
  })
  // Re-choosing the option already chosen changes nothing, comment included.
  expect(chooseKey(draft, 'alpha')).toBe(draft)
  // Other keeps its own words, which ARE the answer, and drops the comment.
  expect(chooseOther(draft)).toEqual({ choice: { kind: 'other' }, comment: '', other: 'my words' })
  expect(chooseOther({ ...draft, choice: { kind: 'other' } })).toEqual({
    choice: { kind: 'other' },
    comment: 'my comment',
    other: 'my words',
  })
})

it('starts a question with empty drafts', () => {
  expect(emptyQuestionDraft(undefined)).toEqual({
    answer: { choice: { kind: 'none' }, comment: '', other: '' },
    reply: '',
  })
  expect(emptyQuestionDraft(question({ id: 'q_1', options: [] })).answer.choice).toEqual({
    kind: 'other',
  })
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

it('never counts a final question that still reads operator', () => {
  // The daemon derives a final question's turn as operator because it is
  // nobody's move, so the state has to be read too.
  openQuestions.set('q_1', question({ id: 'q_1', state: 'answered', turn: TURN_OPERATOR }))
  openQuestions.set('q_2', question({ id: 'q_2', state: 'withdrawn', turn: TURN_OPERATOR }))
  openQuestions.set('q_3', question({ id: 'q_3', turn: TURN_OPERATOR }))

  expect(operatorTurnCount()).toBe(1)
  expect(operatorTurnQuestions().map((row) => row.id)).toEqual(['q_3'])
})

it('isAwaitingOperator reads the state as well as the turn', () => {
  expect(isAwaitingOperator(question({ id: 'q_1', turn: TURN_OPERATOR }))).toBe(true)
  expect(isAwaitingOperator(question({ id: 'q_1', turn: TURN_ASKER }))).toBe(false)
  expect(isAwaitingOperator(question({ id: 'q_1', state: 'answered', turn: TURN_OPERATOR }))).toBe(
    false,
  )
  expect(
    isAwaitingOperator(question({ id: 'q_1', state: 'withdrawn', turn: TURN_OPERATOR })),
  ).toBe(false)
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

  await expect(answerQuestion('q_1', 2n, { key: '', text: 'my words' })).rejects.toBe(stale)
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
