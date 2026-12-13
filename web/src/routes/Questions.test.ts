import { create } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { Code, ConnectError } from '@connectrpc/connect'
import { flushSync, mount, unmount } from 'svelte'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  AnswerGroupResponseSchema,
  AnswerQuestionResponseSchema,
  ListQuestionsResponseSchema,
  QuestionEventSchema,
  QuestionSchema,
  ReplyQuestionResponseSchema,
  WithdrawQuestionResponseSchema,
} from '../gen/rafiki/v1/control_pb'
import type { Question } from '../gen/rafiki/v1/control_pb'
import { control } from '../lib/client'
import {
  openQuestions,
  STATE_OPEN,
  TURN_ASKER,
  TURN_OPERATOR,
  watchState,
} from '../lib/questions.svelte'
import Questions from './Questions.svelte'

vi.mock('../lib/client', () => ({
  control: {
    answerQuestion: vi.fn(),
    answerGroup: vi.fn(),
    listQuestions: vi.fn(),
    replyQuestion: vi.fn(),
    withdrawQuestion: vi.fn(),
    watchQuestions: vi.fn(),
  },
}))

interface EventInit {
  seq: bigint
  kind: string
  authorKind?: string
  author?: string
  rev?: bigint
  text?: string
}

function question(init: {
  id: string
  rev?: bigint
  seq?: bigint
  title?: string
  body?: string
  askerClosed?: boolean
  groupId?: string
  turn?: string
  recommended?: string
  reason?: string
  options?: { key: string; label: string; detail?: string }[]
  events?: EventInit[]
  createdAt?: Date
}): Question {
  const createdAt = init.createdAt ?? new Date('2026-01-01T00:00:00Z')
  return create(QuestionSchema, {
    id: init.id,
    ledger: 'projects.rafiki',
    groupId: init.groupId ?? '',
    title: init.title ?? `title ${init.id}`,
    body: init.body ?? 'the body',
    rev: init.rev ?? 2n,
    seq: init.seq ?? 2n,
    state: STATE_OPEN,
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
        createdAt: timestampFromDate(createdAt),
      }),
    ),
    createdAt: timestampFromDate(createdAt),
  })
}

let target: HTMLDivElement
let app: ReturnType<typeof mount> | undefined

function render(): HTMLDivElement {
  target = document.createElement('div')
  document.body.appendChild(target)
  app = mount(Questions, { target })
  flushSync()
  return target
}

function button(root: ParentNode, label: string): HTMLButtonElement {
  const found = Array.from(root.querySelectorAll('button')).find(
    (candidate) => candidate.textContent?.trim() === label,
  )
  if (found === undefined) {
    throw new Error(`no button labelled ${label}`)
  }
  return found
}

function field(root: ParentNode, label: string): HTMLTextAreaElement {
  const found = root.querySelector<HTMLTextAreaElement>(`textarea[aria-label="${label}"]`)
  if (found === null) {
    throw new Error(`no textarea labelled ${label}`)
  }
  return found
}

function type(root: ParentNode, label: string, text: string): void {
  const area = field(root, label)
  area.value = text
  area.dispatchEvent(new Event('input', { bubbles: true }))
  flushSync()
}

function chooseOption(root: ParentNode, number: number): void {
  const radio = root.querySelector<HTMLInputElement>(`input[type="radio"][value="${number}"]`)!
  radio.checked = true
  radio.dispatchEvent(new Event('change', { bubbles: true }))
  flushSync()
}

function press(node: Element, key: string, init: KeyboardEventInit = {}): void {
  node.dispatchEvent(new KeyboardEvent('keydown', { key, bubbles: true, cancelable: true, ...init }))
  flushSync()
}

function answered(id: string, rev: bigint): Question {
  return create(QuestionSchema, { id, rev, seq: rev + 10n, state: 'answered' })
}

beforeEach(() => {
  openQuestions.clear()
  watchState.set('live')
  vi.mocked(control.answerQuestion).mockReset()
  vi.mocked(control.answerGroup).mockReset()
  vi.mocked(control.replyQuestion).mockReset()
  vi.mocked(control.withdrawQuestion).mockReset()
  vi.mocked(control.listQuestions).mockReset()
})

afterEach(() => {
  if (app !== undefined) {
    void unmount(app)
    app = undefined
  }
  target?.remove()
  openQuestions.clear()
  watchState.set('stopped')
})

it('numbers the options from 1, shows every detail and pre-selects the recommendation', () => {
  openQuestions.set(
    'q_1',
    question({
      id: 'q_1',
      recommended: 'beta',
      reason: 'it is the cheapest option',
      options: [
        { key: 'alpha', label: 'Alpha', detail: 'the first detail' },
        { key: 'beta', label: 'Beta', detail: 'the second detail' },
      ],
    }),
  )
  const root = render()

  const text = root.textContent ?? ''
  // Display is by number in the agent's order; the agent's keys never appear.
  expect(text).toContain('1. Alpha')
  expect(text).toContain('2. Beta')
  expect(text).toContain('0. Other')
  expect(text).not.toContain('beta')
  // Every detail is shown expanded, and the reason sits under the recommended
  // option.
  expect(text).toContain('the first detail')
  expect(text).toContain('the second detail')
  expect(text).toContain('it is the cheapest option')
  expect(text).toContain('recommended')
  // A comment field belongs to the selected option only.
  expect(field(root, 'Comment on option 2')).not.toBeNull()
  expect(root.querySelector('textarea[aria-label="Comment on option 1"]')).toBeNull()

  const checked = root.querySelector<HTMLInputElement>('input[type="radio"]:checked')!
  expect(checked.value).toBe('2')
})

it('answers with the selected option and its comment in one click', async () => {
  vi.mocked(control.answerQuestion).mockResolvedValue(
    create(AnswerQuestionResponseSchema, { question: answered('q_1', 3n) }),
  )
  openQuestions.set('q_1', question({ id: 'q_1', options: [{ key: 'keep', label: 'Keep it' }] }))
  const root = render()

  chooseOption(root, 1)
  type(root, 'Comment on option 1', '  looks good  ')
  button(root, 'Answer').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
  })

  const sent = vi.mocked(control.answerQuestion).mock.calls[0][0]
  expect(sent.id).toBe('q_1')
  expect(sent.rev).toBe(2n)
  expect(sent.key).toBe('keep')
  // The comment is the operator's bytes verbatim, whitespace included.
  expect(sent.text).toBe('  looks good  ')
  // No confirmation: nothing was asked between the click and the call.
  expect(root.querySelector('.modal')).toBeNull()
})

it('sends Other as the answer with no key, and will not send it empty', async () => {
  vi.mocked(control.answerQuestion).mockResolvedValue(
    create(AnswerQuestionResponseSchema, { question: answered('q_1', 3n) }),
  )
  openQuestions.set('q_1', question({ id: 'q_1', options: [{ key: 'keep', label: 'Keep it' }] }))
  const root = render()

  // A question with options opens on nothing chosen, so Answer is disabled
  // until the operator picks a row.
  expect(button(root, 'Answer').disabled).toBe(true)

  // Typing in Other selects it.
  const words = '\n  my own words\n\n  ```\n  code\n  ```\n'
  type(root, 'Other answer', words)
  expect(root.querySelector<HTMLInputElement>('input[type="radio"]:checked')!.value).toBe('0')
  expect(button(root, 'Answer').disabled).toBe(false)

  button(root, 'Answer').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
  })
  const sent = vi.mocked(control.answerQuestion).mock.calls[0][0]
  expect(sent.key).toBe('')
  expect(sent.text).toBe(words)

  // Whitespace alone is no answer.
  type(root, 'Other answer', ' \n\t ')
  expect(button(root, 'Answer').disabled).toBe(true)
})

it('keeps every draft and says the question changed when the answer is refused stale', async () => {
  vi.mocked(control.answerQuestion).mockRejectedValue(
    new ConnectError('question changed', Code.FailedPrecondition),
  )
  // The refusal re-lists, and the current question is at rev 3.
  vi.mocked(control.listQuestions).mockResolvedValue(
    create(ListQuestionsResponseSchema, {
      questions: [
        question({
          id: 'q_1',
          rev: 3n,
          seq: 9n,
          body: 'the current body',
          options: [{ key: 'keep', label: 'Keep it' }],
        }),
      ],
      nextPageToken: '',
    }),
  )
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n, options: [{ key: 'keep', label: 'Keep it' }] }))
  const root = render()

  chooseOption(root, 1)
  type(root, 'Comment on option 1', 'my comment')
  type(root, 'Reply', 'my reply')
  button(root, 'Answer').click()

  await vi.waitFor(() => {
    expect(root.textContent).toContain('question changed (rev 2 → 3)')
  })
  // One call, no automatic retry.
  expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
  // The current question is swapped in, and nothing typed was lost.
  expect(root.textContent).toContain('the current body')
  expect(field(root, 'Comment on option 1').value).toBe('my comment')
  expect(field(root, 'Reply').value).toBe('my reply')
})

it('keeps the chosen option by key when a stale revision reorders the options', async () => {
  vi.mocked(control.answerQuestion)
    .mockRejectedValueOnce(new ConnectError('question changed', Code.FailedPrecondition))
    .mockResolvedValueOnce(
      create(AnswerQuestionResponseSchema, { question: answered('q_1', 4n) }),
    )
  // The refusal re-lists, and the asker has reordered the options: the chosen
  // one now sits last.
  vi.mocked(control.listQuestions).mockResolvedValue(
    create(ListQuestionsResponseSchema, {
      questions: [
        question({
          id: 'q_1',
          rev: 3n,
          seq: 9n,
          options: [
            { key: 'beta', label: 'Beta' },
            { key: 'alpha', label: 'Alpha' },
          ],
        }),
      ],
      nextPageToken: '',
    }),
  )
  openQuestions.set(
    'q_1',
    question({
      id: 'q_1',
      rev: 2n,
      options: [
        { key: 'alpha', label: 'Alpha' },
        { key: 'beta', label: 'Beta' },
      ],
    }),
  )
  const root = render()

  chooseOption(root, 1)
  type(root, 'Comment on option 1', 'my comment')
  button(root, 'Answer').click()

  await vi.waitFor(() => {
    expect(root.textContent).toContain('question changed (rev 2 → 3)')
  })
  // The same option is chosen, at the number it now sits at, with the comment
  // that was typed for it.
  expect(root.querySelector<HTMLInputElement>('input[type="radio"]:checked')!.value).toBe('2')
  expect(field(root, 'Comment on option 2').value).toBe('my comment')
  expect(root.querySelector('textarea[aria-label="Comment on option 1"]')).toBeNull()
  expect(button(root, 'Answer').disabled).toBe(false)

  // Answering now sends the option the operator chose, not whichever option
  // moved into its old place.
  button(root, 'Answer').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(2)
  })
  const sent = vi.mocked(control.answerQuestion).mock.calls[1][0]
  expect(sent.rev).toBe(3n)
  expect(sent.key).toBe('alpha')
  expect(sent.text).toBe('my comment')
})

it('keeps a removed option chosen and unavailable instead of picking another', async () => {
  vi.mocked(control.answerQuestion).mockRejectedValue(
    new ConnectError('question changed', Code.FailedPrecondition),
  )
  // The asker dropped the option the operator chose; the one that remains now
  // sits where it used to.
  vi.mocked(control.listQuestions).mockResolvedValue(
    create(ListQuestionsResponseSchema, {
      questions: [
        question({
          id: 'q_1',
          rev: 3n,
          seq: 9n,
          options: [{ key: 'beta', label: 'Beta' }],
        }),
      ],
      nextPageToken: '',
    }),
  )
  openQuestions.set(
    'q_1',
    question({
      id: 'q_1',
      rev: 2n,
      options: [
        { key: 'alpha', label: 'Alpha' },
        { key: 'beta', label: 'Beta' },
      ],
    }),
  )
  const root = render()

  chooseOption(root, 1)
  type(root, 'Comment on option 1', 'my comment')
  type(root, 'Other answer', 'my own words')
  type(root, 'Reply', 'my reply')
  // Typing Other selects it, so choose the option again before answering.
  chooseOption(root, 1)
  button(root, 'Answer').click()

  await vi.waitFor(() => {
    expect(root.textContent).toContain('question changed (rev 2 → 3)')
  })
  // Nothing is silently selected, Answer is disabled, and the operator is told
  // to choose again.
  expect(root.querySelector('input[type="radio"]:checked')).toBeNull()
  expect(button(root, 'Answer').disabled).toBe(true)
  expect(root.textContent).toContain('The option you chose is not in this revision')
  // Every word the operator typed survives the swap.
  expect(field(root, 'Other answer').value).toBe('my own words')
  expect(field(root, 'Reply').value).toBe('my reply')
  expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
})

it('sends a reply on Enter and leaves the question open', async () => {
  vi.mocked(control.replyQuestion).mockResolvedValue(
    create(ReplyQuestionResponseSchema, { question: question({ id: 'q_1', rev: 3n, seq: 9n }) }),
  )
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n }))
  const root = render()

  const words = '  first line\n\n    indented\nsecond line  \n'
  type(root, 'Reply', words)
  press(field(root, 'Reply'), 'Enter')

  await vi.waitFor(() => {
    expect(vi.mocked(control.replyQuestion)).toHaveBeenCalledTimes(1)
  })
  const sent = vi.mocked(control.replyQuestion).mock.calls[0][0]
  expect(sent.id).toBe('q_1')
  expect(sent.rev).toBe(2n)
  expect(sent.text).toBe(words)
  // A reply never closes the question: it is still the selected one.
  expect(openQuestions.has('q_1')).toBe(true)
  expect(root.textContent).toContain('title q_1')
})

it('treats Shift+Enter in the composer as a newline, not a send', () => {
  openQuestions.set('q_1', question({ id: 'q_1' }))
  const root = render()

  type(root, 'Reply', 'a reply')
  press(field(root, 'Reply'), 'Enter', { shiftKey: true })

  expect(vi.mocked(control.replyQuestion)).not.toHaveBeenCalled()
  expect(field(root, 'Reply').value).toBe('a reply')
})

it('renders the thread as chat rows with the system lines centred', () => {
  openQuestions.set(
    'q_1',
    question({
      id: 'q_1',
      title: 'Which volume?',
      events: [
        { seq: 1n, kind: 'create', authorKind: TURN_ASKER },
        { seq: 2n, kind: 'reply', authorKind: TURN_OPERATOR, text: 'one moment' },
        { seq: 3n, kind: 'reply', authorKind: TURN_ASKER, text: 'take your time' },
        { seq: 4n, kind: 'edit', authorKind: TURN_ASKER, rev: 2n },
        { seq: 5n, kind: 'withdraw', authorKind: TURN_OPERATOR },
      ],
    }),
  )
  const root = render()

  const log = root.querySelector('[role="log"]')!
  expect(log.textContent).toContain('Which volume?')
  // Operator replies sit on one side, asker replies on the other.
  expect(log.querySelector('.justify-end')!.textContent).toContain('one moment')
  const askerRows = Array.from(log.querySelectorAll('.justify-start')).map(
    (row) => row.textContent ?? '',
  )
  expect(askerRows.some((row) => row.includes('take your time'))).toBe(true)
  expect(askerRows.some((row) => row.includes('one moment'))).toBe(false)
  // Edits and withdrawals are centred system lines.
  expect(log.textContent).toContain('agent updated the question (rev 3)')
  expect(log.textContent).toContain('you dismissed the question')
})

it('dismisses from the secondary menu without a confirmation', async () => {
  vi.mocked(control.withdrawQuestion).mockResolvedValue(
    create(WithdrawQuestionResponseSchema, { question: question({ id: 'q_1', rev: 3n }) }),
  )
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n }))
  const root = render()

  // The operator's verb is Dismiss; the RPC is still WithdrawQuestion.
  button(root, 'Dismiss').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.withdrawQuestion)).toHaveBeenCalledTimes(1)
  })
  expect(vi.mocked(control.withdrawQuestion).mock.calls[0][0].expectRev).toBe(2n)
  expect(root.querySelector('.modal')).toBeNull()
  expect(root.textContent).not.toContain('Withdraw')
})

it('ignores digits while the actions menu is open and closes it on action', async () => {
  vi.mocked(control.withdrawQuestion).mockResolvedValue(
    create(WithdrawQuestionResponseSchema, { question: question({ id: 'q_1', rev: 3n }) }),
  )
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n, options: [{ key: 'keep', label: 'Keep it' }] }))
  const root = render()

  const menu = root.querySelector<HTMLDetailsElement>('details.dropdown')!
  expect(menu).not.toBeNull()

  // A digit behind an open menu belongs to the menu, not to the answer.
  menu.open = true
  flushSync()
  press(document.body, '1')
  expect(vi.mocked(control.answerQuestion)).not.toHaveBeenCalled()

  // The menu's own action closes it instead of leaving it hanging.
  button(root, 'Dismiss').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.withdrawQuestion)).toHaveBeenCalledTimes(1)
  })
  expect(menu.open).toBe(false)
})

it('answers with a digit and moves to the next question waiting on the operator', async () => {
  vi.mocked(control.answerQuestion).mockResolvedValue(
    create(AnswerQuestionResponseSchema, { question: answered('q_1', 3n) }),
  )
  openQuestions.set(
    'q_1',
    question({
      id: 'q_1',
      options: [
        { key: 'keep', label: 'Keep it' },
        { key: 'drop', label: 'Drop it' },
      ],
    }),
  )
  openQuestions.set('q_2', question({ id: 'q_2', createdAt: new Date('2026-01-02T00:00:00Z') }))
  const root = render()

  press(document.body, '2')
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
  })
  const sent = vi.mocked(control.answerQuestion).mock.calls[0][0]
  expect(sent.key).toBe('drop')
  // A digit answers with the option alone: no comment was typed and none rides
  // along.
  expect(sent.text).toBe('')

  // The view moves on to the next operator-turn question.
  await vi.waitFor(() => {
    expect(root.textContent).toContain('title q_2')
  })
})

it('returns to the list after the last question waiting on the operator', async () => {
  vi.mocked(control.answerQuestion).mockResolvedValue(
    create(AnswerQuestionResponseSchema, { question: answered('q_1', 3n) }),
  )
  openQuestions.set('q_1', question({ id: 'q_1', options: [{ key: 'keep', label: 'Keep it' }] }))
  // Waiting on the agent: never the next question to answer.
  openQuestions.set(
    'q_2',
    question({ id: 'q_2', turn: TURN_ASKER, createdAt: new Date('2026-01-02T00:00:00Z') }),
  )
  const root = render()

  press(document.body, '1')
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
  })
  await vi.waitFor(() => {
    expect(root.textContent).toContain('Select a question.')
  })
  // The asker-turn question is still listed, it is just not the view.
  expect(root.textContent).toContain('title q_2')
})

it('selects Other on 0, focuses it, and answers from it on Enter', async () => {
  vi.mocked(control.answerQuestion).mockResolvedValue(
    create(AnswerQuestionResponseSchema, { question: answered('q_1', 3n) }),
  )
  openQuestions.set('q_1', question({ id: 'q_1', options: [{ key: 'keep', label: 'Keep it' }] }))
  const root = render()

  press(document.body, '0')
  const other = field(root, 'Other answer')
  expect(document.activeElement).toBe(other)
  expect(root.querySelector<HTMLInputElement>('input[type="radio"]:checked')!.value).toBe('0')

  type(root, 'Other answer', 'my own words')
  press(other, 'Enter')
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
  })
  const sent = vi.mocked(control.answerQuestion).mock.calls[0][0]
  expect(sent.key).toBe('')
  expect(sent.text).toBe('my own words')
  // Nothing is left waiting on the operator, so the view is the list.
  await vi.waitFor(() => {
    expect(root.textContent).toContain('Select a question.')
  })
})

it('ignores digits while a text field has focus', () => {
  openQuestions.set('q_1', question({ id: 'q_1', options: [{ key: 'keep', label: 'Keep it' }] }))
  const root = render()

  // A comment field belongs to the selected option, so pick one first.
  chooseOption(root, 1)
  const comment = field(root, 'Comment on option 1')
  comment.focus()
  press(comment, '1')

  expect(vi.mocked(control.answerQuestion)).not.toHaveBeenCalled()
  expect(root.textContent).toContain('title q_1')
})

it('offers no reply box when the asker is closed, but still offers an answer', () => {
  openQuestions.set('q_1', question({ id: 'q_1', askerClosed: true }))
  const root = render()

  expect(root.querySelector('textarea[aria-label="Reply"]')).toBeNull()
  expect(root.textContent).toContain('The asker is closed')
  expect(root.querySelector('textarea[aria-label="Other answer"]')).not.toBeNull()
  expect(root.textContent).toContain('asker closed')
})

it('accepts the group recommendation in one click, with no preview step', async () => {
  vi.mocked(control.answerGroup).mockResolvedValue(create(AnswerGroupResponseSchema, {}))
  openQuestions.set(
    'q_1',
    question({
      id: 'q_1',
      groupId: 'g_1',
      recommended: 'keep',
      options: [{ key: 'keep', label: 'Keep it' }],
    }),
  )
  const root = render()

  button(root, 'Accept recommended for group').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerGroup)).toHaveBeenCalledTimes(1)
  })
  const sent = vi.mocked(control.answerGroup).mock.calls[0][0]
  expect(sent.groupId).toBe('g_1')
  expect((sent.items ?? []).map((item) => [item.id, item.rev])).toEqual([['q_1', 2n]])
  expect(root.querySelector('.modal')).toBeNull()
})

it('says when the watch is not live, so a stale queue does not look current', () => {
  watchState.set('stopped')
  openQuestions.set('q_1', question({ id: 'q_1' }))
  const root = render()

  expect(root.textContent).toContain('Questions are not updating')
  expect(button(root, 'Retry')).not.toBeNull()

  watchState.set('reconnecting')
  flushSync()
  expect(root.textContent).toContain('Questions disconnected; reconnecting')

  watchState.set('live')
  flushSync()
  expect(root.textContent).not.toContain('Questions disconnected')
  expect(root.textContent).not.toContain('Questions are not updating')
})
