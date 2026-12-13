import { create } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { Code, ConnectError } from '@connectrpc/connect'
import { flushSync, mount, unmount } from 'svelte'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { ListQuestionsResponseSchema, QuestionSchema } from '../gen/rafiki/v1/control_pb'
import type { Question } from '../gen/rafiki/v1/control_pb'
import { control } from '../lib/client'
import { openQuestions, STATE_OPEN, TURN_OPERATOR } from '../lib/questions.svelte'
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

beforeEach(() => {
  openQuestions.clear()
  vi.mocked(control.answerQuestion).mockReset()
})

afterEach(() => {
  if (app !== undefined) {
    void unmount(app)
    app = undefined
  }
  target?.remove()
  openQuestions.clear()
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
