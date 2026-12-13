import { create } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { Code, ConnectError } from '@connectrpc/connect'
import { flushSync, mount, unmount } from 'svelte'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  AnswerGroupResponseSchema,
  AnswerQuestionResponseSchema,
  ListQuestionsResponseSchema,
  QuestionSchema,
  ReplyQuestionResponseSchema,
  WithdrawQuestionResponseSchema,
} from '../gen/rafiki/v1/control_pb'
import type { Question } from '../gen/rafiki/v1/control_pb'
import { control } from '../lib/client'
import { openQuestions, STATE_OPEN, TURN_OPERATOR, watchState } from '../lib/questions.svelte'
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

function question(init: {
  id: string
  rev?: bigint
  seq?: bigint
  askerClosed?: boolean
  body?: string
  groupId?: string
  recommended?: string
  options?: { key: string; label: string; detail?: string }[]
}): Question {
  return create(QuestionSchema, {
    id: init.id,
    ledger: 'projects.rafiki',
    groupId: init.groupId ?? '',
    title: `title ${init.id}`,
    body: init.body ?? 'the body',
    rev: init.rev ?? 2n,
    seq: init.seq ?? 2n,
    state: STATE_OPEN,
    turn: TURN_OPERATOR,
    recommended: init.recommended ?? '',
    askerClosed: init.askerClosed ?? false,
    options: (init.options ?? []).map((option) => ({
      key: option.key,
      label: option.label,
      detail: option.detail ?? '',
    })),
    createdAt: timestampFromDate(new Date('2026-01-01T00:00:00Z')),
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

function type(root: ParentNode, label: string, text: string): void {
  const field = root.querySelector<HTMLTextAreaElement>(`textarea[aria-label="${label}"]`)!
  field.value = text
  field.dispatchEvent(new Event('input', { bubbles: true }))
  flushSync()
}

function chooseOption(root: ParentNode, key: string): void {
  const radio = root.querySelector<HTMLInputElement>(`input[type="radio"][value="${key}"]`)!
  radio.checked = true
  radio.dispatchEvent(new Event('change', { bubbles: true }))
  flushSync()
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

it('keeps the draft and says the question changed when the answer is refused stale', async () => {
  vi.mocked(control.answerQuestion).mockRejectedValue(
    new ConnectError('question changed', Code.FailedPrecondition),
  )
  vi.mocked(control.listQuestions).mockResolvedValue(
    create(ListQuestionsResponseSchema, { questions: [], nextPageToken: '' }),
  )
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n }))
  const root = render()

  const answer = root.querySelector<HTMLTextAreaElement>('textarea[aria-label="Answer"]')!
  answer.value = 'looks good'
  answer.dispatchEvent(new Event('input', { bubbles: true }))
  flushSync()

  const openButton = Array.from(root.querySelectorAll('button')).find(
    (button) => button.textContent?.trim() === 'Answer',
  )!
  openButton.click()
  flushSync()

  // The frozen payload is on screen, with the question, revision and text.
  const panel = root.textContent ?? ''
  expect(panel).toContain('q_1')
  expect(panel).toContain('rev 2')
  expect(panel).toContain('looks good')

  const confirm = Array.from(root.querySelectorAll('button')).find(
    (button) => button.textContent?.trim() === 'Confirm answer',
  )!
  confirm.click()

  await vi.waitFor(() => {
    expect(root.textContent).toContain('This question changed')
  })
  // One call, no automatic retry, and the draft is still in the frozen panel.
  expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
  expect(root.textContent).toContain('looks good')

  // The refused payload can never be confirmed again: the button is disabled
  // and a click on it sends nothing.
  const refused = Array.from(root.querySelectorAll('button')).find(
    (candidate) => candidate.textContent?.trim() === 'Confirm answer',
  )!
  expect(refused.disabled).toBe(true)
  refused.click()
  flushSync()
  expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)

  // Dismissing the refused panel restores the draft in the input, unchanged.
  const cancel = Array.from(root.querySelectorAll('button')).find(
    (button) => button.textContent?.trim() === 'Cancel',
  )!
  cancel.click()
  flushSync()
  const restored = root.querySelector<HTMLTextAreaElement>('textarea[aria-label="Answer"]')!
  expect(restored.value).toBe('looks good')
})

it('offers no reply box when the asker is closed, but still offers an answer', () => {
  openQuestions.set('q_1', question({ id: 'q_1', askerClosed: true }))
  const root = render()

  expect(root.querySelector('textarea[aria-label="Reply"]')).toBeNull()
  expect(root.textContent).toContain('The asker is closed')
  expect(root.querySelector('textarea[aria-label="Answer"]')).not.toBeNull()
  expect(root.textContent).toContain('asker closed')
})

it('sends the revision Answer was opened at, not the one current at confirm', async () => {
  vi.mocked(control.answerQuestion).mockResolvedValue(
    create(AnswerQuestionResponseSchema, {}),
  )
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n, seq: 2n }))
  const root = render()

  type(root, 'Answer', 'looks good')
  button(root, 'Answer').click()
  flushSync()

  // A push lands while the confirmation panel is on screen.
  openQuestions.set('q_1', question({ id: 'q_1', rev: 3n, seq: 9n }))
  flushSync()

  button(root, 'Confirm answer').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
  })
  expect(vi.mocked(control.answerQuestion).mock.calls[0][0].rev).toBe(2n)
})

it('sends the answer the operator typed byte for byte, whitespace included', async () => {
  vi.mocked(control.answerQuestion).mockResolvedValue(
    create(AnswerQuestionResponseSchema, {}),
  )
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n, seq: 2n }))
  const root = render()

  // A leading newline, trailing blank lines and indentation are the operator's
  // markdown, and answer_text is stored verbatim: none of it may be trimmed.
  const words = '\n  keep it\n\n  ```\n  indented code\n  ```\n\n'
  type(root, 'Answer', words)
  button(root, 'Answer').click()
  flushSync()
  button(root, 'Confirm answer').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
  })
  expect(vi.mocked(control.answerQuestion).mock.calls[0][0].text).toBe(words)
})

it('sends the reply the operator typed byte for byte, whitespace included', async () => {
  vi.mocked(control.replyQuestion).mockResolvedValue(create(ReplyQuestionResponseSchema, {}))
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n, seq: 2n }))
  const root = render()

  const words = '  first line\n\n    indented\nsecond line  \n'
  type(root, 'Reply', words)
  button(root, 'Reply').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.replyQuestion)).toHaveBeenCalledTimes(1)
  })
  expect(vi.mocked(control.replyQuestion).mock.calls[0][0].text).toBe(words)
})

it('uses trim only to decide that a keyless answer or a reply is empty', () => {
  vi.mocked(control.replyQuestion).mockResolvedValue(create(ReplyQuestionResponseSchema, {}))
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n, seq: 2n }))
  const root = render()

  // Whitespace alone is no words: nothing to answer and nothing to reply.
  type(root, 'Answer', ' \n\t ')
  expect(button(root, 'Answer').disabled).toBe(true)
  type(root, 'Reply', ' \n\t ')
  const reply = button(root, 'Reply')
  expect(reply.disabled).toBe(true)
  reply.click()
  flushSync()
  expect(vi.mocked(control.replyQuestion)).not.toHaveBeenCalled()
})

it('answers with an option even when the words are only whitespace, verbatim', async () => {
  vi.mocked(control.answerQuestion).mockResolvedValue(
    create(AnswerQuestionResponseSchema, {}),
  )
  openQuestions.set(
    'q_1',
    question({ id: 'q_1', rev: 2n, seq: 2n, options: [{ key: 'a', label: 'Keep it' }] }),
  )
  const root = render()

  // A chosen option is the answer; the words ride along as typed rather than
  // being rewritten or dropped.
  chooseOption(root, 'a')
  type(root, 'Answer', ' \n')
  const open = button(root, 'Answer')
  expect(open.disabled).toBe(false)
  open.click()
  flushSync()
  button(root, 'Confirm answer').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerQuestion)).toHaveBeenCalledTimes(1)
  })
  expect(vi.mocked(control.answerQuestion).mock.calls[0][0].key).toBe('a')
  expect(vi.mocked(control.answerQuestion).mock.calls[0][0].text).toBe(' \n')
})

it('binds a reply to the revision the draft was typed against', async () => {
  vi.mocked(control.replyQuestion).mockResolvedValue(create(ReplyQuestionResponseSchema, {}))
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n, seq: 2n }))
  const root = render()

  type(root, 'Reply', 'a reply')
  expect(root.textContent).toContain('against rev 2')

  // The asker edits while the operator is typing: rev 3 must not be sent.
  openQuestions.set('q_1', question({ id: 'q_1', rev: 3n, seq: 9n }))
  flushSync()

  button(root, 'Reply').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.replyQuestion)).toHaveBeenCalledTimes(1)
  })
  expect(vi.mocked(control.replyQuestion).mock.calls[0][0].rev).toBe(2n)
})

it('keeps the reply draft and refuses to re-send it when the reply is stale', async () => {
  vi.mocked(control.replyQuestion).mockRejectedValue(
    new ConnectError('question changed', Code.FailedPrecondition),
  )
  vi.mocked(control.listQuestions).mockResolvedValue(
    create(ListQuestionsResponseSchema, { questions: [], nextPageToken: '' }),
  )
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n, seq: 2n }))
  const root = render()

  type(root, 'Reply', 'a reply')
  button(root, 'Reply').click()

  await vi.waitFor(() => {
    expect(root.textContent).toContain('This question changed')
  })
  const field = root.querySelector<HTMLTextAreaElement>('textarea[aria-label="Reply"]')!
  expect(field.value).toBe('a reply')
  const send = button(root, 'Reply')
  expect(send.disabled).toBe(true)
  send.click()
  flushSync()
  expect(vi.mocked(control.replyQuestion)).toHaveBeenCalledTimes(1)
})

it('withdraws at the revision the dialog was raised against', async () => {
  vi.mocked(control.withdrawQuestion).mockResolvedValue(
    create(WithdrawQuestionResponseSchema, {}),
  )
  openQuestions.set('q_1', question({ id: 'q_1', rev: 2n, seq: 2n }))
  const root = render()

  button(root, 'Withdraw').click()
  flushSync()

  // The asker edits while the confirmation dialog is open.
  openQuestions.set('q_1', question({ id: 'q_1', rev: 3n, seq: 9n }))
  flushSync()

  const dialog = root.querySelector('.modal')!
  button(dialog, 'Withdraw').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.withdrawQuestion)).toHaveBeenCalledTimes(1)
  })
  expect(vi.mocked(control.withdrawQuestion).mock.calls[0][0].expectRev).toBe(2n)
})

it('previews the exact group list before answering', () => {
  openQuestions.set(
    'q_1',
    question({
      id: 'q_1',
      rev: 2n,
      groupId: 'g_1',
      recommended: 'a',
      options: [{ key: 'a', label: 'Keep it' }],
    }),
  )
  const root = render()

  const openGroup = Array.from(root.querySelectorAll('button')).find(
    (button) => button.textContent?.trim() === 'Accept recommended for group',
  )!
  openGroup.click()
  flushSync()

  const text = root.textContent ?? ''
  expect(text).toContain('Exactly these questions will be answered')
  expect(text).toContain('q_1')
  expect(text).toContain('Keep it')
  expect(vi.mocked(control.answerGroup)).not.toHaveBeenCalled()
})

it('keeps the group preview and refuses to re-send it when the group answer is stale', async () => {
  vi.mocked(control.answerGroup).mockRejectedValue(
    new ConnectError('question changed', Code.FailedPrecondition),
  )
  vi.mocked(control.listQuestions).mockResolvedValue(
    create(ListQuestionsResponseSchema, { questions: [], nextPageToken: '' }),
  )
  openQuestions.set(
    'q_1',
    question({
      id: 'q_1',
      rev: 2n,
      seq: 2n,
      groupId: 'g_1',
      recommended: 'a',
      options: [{ key: 'a', label: 'Keep it' }],
    }),
  )
  const root = render()

  button(root, 'Accept recommended for group').click()
  flushSync()
  button(root, 'Confirm 1 answer').click()

  await vi.waitFor(() => {
    expect(root.textContent).toContain('This question changed')
  })
  expect(vi.mocked(control.answerGroup)).toHaveBeenCalledTimes(1)
  // The previewed list stays on screen, so the operator sees what was refused.
  expect(root.textContent).toContain('Exactly these questions will be answered')
  expect(root.textContent).toContain('Keep it')

  // The refused group payload can never be confirmed again.
  const refused = button(root, 'Confirm 1 answer')
  expect(refused.disabled).toBe(true)
  refused.click()
  flushSync()
  expect(vi.mocked(control.answerGroup)).toHaveBeenCalledTimes(1)
})

it('sends the previewed group list, not one rebuilt at confirm time', async () => {
  vi.mocked(control.answerGroup).mockResolvedValue(create(AnswerGroupResponseSchema, {}))
  openQuestions.set(
    'q_1',
    question({
      id: 'q_1',
      rev: 2n,
      seq: 2n,
      groupId: 'g_1',
      recommended: 'a',
      options: [{ key: 'a', label: 'Keep it' }],
    }),
  )
  const root = render()

  button(root, 'Accept recommended for group').click()
  flushSync()

  // Another ready question joins the group while the preview is on screen.
  openQuestions.set(
    'q_2',
    question({
      id: 'q_2',
      rev: 1n,
      seq: 1n,
      groupId: 'g_1',
      recommended: 'a',
      options: [{ key: 'a', label: 'Keep it' }],
    }),
  )
  flushSync()

  button(root, 'Confirm 1 answer').click()
  await vi.waitFor(() => {
    expect(vi.mocked(control.answerGroup)).toHaveBeenCalledTimes(1)
  })
  const sent = vi.mocked(control.answerGroup).mock.calls[0][0]
  expect(sent.groupId).toBe('g_1')
  expect((sent.items ?? []).map((item) => [item.id, item.rev])).toEqual([['q_1', 2n]])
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
