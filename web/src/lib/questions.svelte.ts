import { create } from '@bufbuild/protobuf'
import type { Timestamp } from '@bufbuild/protobuf/wkt'
import type { Client } from '@connectrpc/connect'
import { Code, ConnectError } from '@connectrpc/connect'
import { SvelteMap } from 'svelte/reactivity'
import { writable } from 'svelte/store'
import type {
  Control,
  Question,
  QuestionChange,
  QuestionEvent,
  QuestionRev,
} from '../gen/rafiki/v1/control_pb'
import { QuestionRevSchema } from '../gen/rafiki/v1/control_pb'
import { control as defaultControl } from './client'
import { backoffDelay } from './transcript.svelte'
import { isTerminalStreamError } from './streamError'

/** The real Connect client. Tests pass a structural stand-in cast to this. */
export type ControlClient = Client<typeof Control>

/** The one non-final state; a question in any other state leaves the open view. */
export const STATE_OPEN = 'open'

/** Whose move it is, as the daemon derives it from the thread by seq. */
export const TURN_OPERATOR = 'operator'
export const TURN_ASKER = 'asker'

/**
 * Whether a question is the operator's to answer. Turn alone is not a waiting
 * signal: a final question still carries TURN_OPERATOR, because it is nobody's
 * move, so every queue, badge and round check goes through here.
 */
export function isAwaitingOperator(question: Question): boolean {
  return question.state === STATE_OPEN && question.turn === TURN_OPERATOR
}

/**
 * The tab's open-question view, one per browser tab. It is a SvelteMap so a
 * component that reads it in a `$derived` re-renders on every applied change.
 */
export const openQuestions = new SvelteMap<string, Question>()

/**
 * The watch's connection state. A screen that cannot say its queue is stale
 * shows an old question as the current one, which is exactly what the record
 * is meant to prevent, so the state is exported and rendered.
 *
 *   live          the stream is connected (its snapshot has begun)
 *   reconnecting  the stream ended or failed and a retry is scheduled, or the
 *                 tab just came back from being hidden and is resnapshotting
 *   stopped       nothing is retrying: never started, stopped, or refused
 *                 authentication (authState owns that banner)
 */
export type WatchState = 'live' | 'reconnecting' | 'stopped'

export const watchState = writable<WatchState>('stopped')

/** One page of ListQuestions is not enough for a large queue; bound the walk. */
const MAX_LIST_PAGES = 10

let client: ControlClient = defaultControl
let running = false
let paused = false
let generation = 0
let controller: AbortController | null = null
let reconnectTimer: ReturnType<typeof setTimeout> | null = null
let backoffAttempt = 0
let visibilityBound = false

/**
 * Snapshot buffering. A stream's first changes are the server's snapshot, and
 * the snapshot REPLACES the view: a question answered while this tab was
 * disconnected is absent from it, and merging would keep a stale copy forever.
 * Changes are held until the snapshot-end marker so the swap is one visible
 * step, never a half-built list.
 */
let buffering = false
let snapshot = new SvelteMap<string, Question>()
let snapshotRemovals = new SvelteMap<string, bigint>()

export function setControlForTest(injected: ControlClient): void {
  client = injected
}

/**
 * Starts the questions watch. A no-op while it is already running, so a shell
 * remount cannot open a second stream.
 */
export function startQuestions(): void {
  if (running) {
    return
  }
  running = true
  generation++
  backoffAttempt = 0
  watchState.set('reconnecting')
  bindVisibility()
  // A tab opened in the background spends no stream until it is shown.
  if (document.visibilityState === 'hidden') {
    paused = true
    return
  }
  paused = false
  void run(generation)
}

/** Stops the watch, drops the view and unbinds the visibility listener. */
export function stopQuestions(): void {
  if (!running && controller === null && reconnectTimer === null) {
    return
  }
  running = false
  paused = false
  generation++
  watchState.set('stopped')
  clearReconnect()
  controller?.abort()
  controller = null
  unbindVisibility()
  buffering = false
  snapshot = new SvelteMap()
  snapshotRemovals = new SvelteMap()
  openQuestions.clear()
}

/**
 * Reopens the stream with a fresh snapshot without emptying the view first.
 * The shell calls this after a login swaps the upstream: a watch that stopped
 * on Unauthenticated must reconnect with the new session.
 */
export function restartQuestions(): void {
  if (!running) {
    startQuestions()
    return
  }
  generation++
  clearReconnect()
  controller?.abort()
  controller = null
  backoffAttempt = 0
  watchState.set('reconnecting')
  // A hidden tab stays paused through a restart; the resume resnapshots.
  if (document.visibilityState === 'hidden') {
    paused = true
    return
  }
  paused = false
  void run(generation)
}

/**
 * Closes the stream while the tab is hidden, keeping the last view on screen.
 * The next resume resnapshots, so nothing missed while hidden is ever shown as
 * current. Pausing is part of the connection budget, not an optimisation.
 */
export function pauseQuestions(): void {
  if (!running || paused) {
    return
  }
  paused = true
  generation++
  clearReconnect()
  controller?.abort()
  controller = null
}

/** Resumes a paused watch, replacing the view with a fresh snapshot. */
export function resumeQuestions(): void {
  if (!running || !paused) {
    return
  }
  paused = false
  generation++
  backoffAttempt = 0
  watchState.set('reconnecting')
  void run(generation)
}

function bindVisibility(): void {
  if (visibilityBound) {
    return
  }
  visibilityBound = true
  document.addEventListener('visibilitychange', onVisibility)
}

function unbindVisibility(): void {
  if (!visibilityBound) {
    return
  }
  visibilityBound = false
  document.removeEventListener('visibilitychange', onVisibility)
}

function onVisibility(): void {
  if (document.visibilityState === 'hidden') {
    pauseQuestions()
  } else {
    resumeQuestions()
  }
}

async function run(gen: number): Promise<void> {
  if (gen !== generation || paused) {
    return
  }
  buffering = true
  snapshot = new SvelteMap()
  snapshotRemovals = new SvelteMap()
  controller = new AbortController()
  const { signal } = controller
  let received = false
  try {
    // An empty ledger watches every ledger of the caller's owner.
    const stream = client.watchQuestions({ ledger: '' }, { signal })
    for await (const change of stream) {
      if (gen !== generation) {
        return
      }
      if (!received) {
        received = true
        // A stream that delivered a change was healthy: the next reconnect
        // starts from a clean backoff, and the queue on screen is current.
        backoffAttempt = 0
        watchState.set('live')
      }
      applyChange(change)
    }
    if (gen !== generation || signal.aborted) {
      return
    }
    scheduleReconnect(gen)
  } catch (error) {
    if (gen !== generation || signal.aborted) {
      return
    }
    if (isTerminalStreamError(error)) {
      // Unauthenticated or a gate refusal: authState owns the response; the
      // watch stops rather than hammering a wall.
      running = false
      watchState.set('stopped')
      return
    }
    scheduleReconnect(gen)
  }
}

function applyChange(change: QuestionChange): void {
  switch (change.change.case) {
    case 'heartbeat':
      // A heartbeat carries nothing and changes nothing; it only proves the
      // stream is alive. It is never the snapshot-end marker.
      return
    case 'snapshotEnd':
      finishSnapshot()
      return
    case 'upsert':
      if (buffering) {
        applyUpsert(snapshot, change.change.value)
        return
      }
      applyUpsert(openQuestions, change.change.value)
      return
    case 'removedId':
      if (buffering) {
        // The snapshot copy may be NEWER than this removal (it was read after
        // the removal committed), so the removal is recorded with its seq and
        // applied by the same rule once the view is swapped.
        const held = snapshotRemovals.get(change.change.value)
        if (held === undefined || held < change.seq) {
          snapshotRemovals.set(change.change.value, change.seq)
        }
        return
      }
      applyRemoval(openQuestions, change.change.value, change.seq)
      return
    default:
      return
  }
}

function finishSnapshot(): void {
  if (!buffering) {
    return
  }
  buffering = false
  const next = snapshot
  const removals = snapshotRemovals
  snapshot = new SvelteMap()
  snapshotRemovals = new SvelteMap()
  openQuestions.clear()
  for (const [id, question] of next) {
    openQuestions.set(id, question)
  }
  for (const [id, seq] of removals) {
    applyRemoval(openQuestions, id, seq)
  }
}

function clearReconnect(): void {
  if (reconnectTimer !== null) {
    clearTimeout(reconnectTimer)
    reconnectTimer = null
  }
}

function scheduleReconnect(gen: number): void {
  if (gen !== generation) {
    return
  }
  watchState.set('reconnecting')
  const delay = backoffDelay(backoffAttempt)
  backoffAttempt++
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null
    if (gen !== generation || paused) {
      return
    }
    void run(gen)
  }, delay)
}

/**
 * applyUpsert applies a question only when its seq is higher than the copy the
 * view holds. Equal is ignored: the same change can reach a client twice (a
 * buffered change also present in the snapshot), and the wire's seq is the only
 * ordering that matters. Returns whether the view changed.
 */
export function applyUpsert(view: Map<string, Question>, question: Question): boolean {
  const held = view.get(question.id)
  if (held !== undefined && held.seq >= question.seq) {
    return false
  }
  view.set(question.id, question)
  return true
}

/**
 * applyRemoval drops a question that reached a final state, under the same seq
 * rule: a view holding a newer copy ignores the removal.
 */
export function applyRemoval(view: Map<string, Question>, id: string, seq: bigint): boolean {
  const held = view.get(id)
  if (held === undefined || held.seq >= seq) {
    return false
  }
  view.delete(id)
  return true
}

/** Queued questions grouped by ledger, each group in the daemon's own order. */
export interface LedgerGroup {
  ledger: string
  questions: Question[]
}

export function groupByLedger(questions: Iterable<Question>): LedgerGroup[] {
  const groups = new SvelteMap<string, Question[]>()
  for (const question of questions) {
    const rows = groups.get(question.ledger)
    if (rows === undefined) {
      groups.set(question.ledger, [question])
    } else {
      rows.push(question)
    }
  }
  return [...groups.entries()]
    .map(([name, rows]) => ({ ledger: name, questions: sortQuestions(rows) }))
    .sort((a, b) => a.ledger.localeCompare(b.ledger))
}

/** The queue's order: created_at, then id, which is what ListQuestions returns. */
export function sortQuestions(questions: Question[]): Question[] {
  return [...questions].sort((a, b) => {
    const aSeconds = a.createdAt?.seconds ?? 0n
    const bSeconds = b.createdAt?.seconds ?? 0n
    if (aSeconds !== bSeconds) {
      return aSeconds < bSeconds ? -1 : 1
    }
    const aNanos = a.createdAt?.nanos ?? 0
    const bNanos = b.createdAt?.nanos ?? 0
    if (aNanos !== bNanos) {
      return aNanos - bNanos
    }
    return a.id.localeCompare(b.id)
  })
}

/** The questions waiting on the operator, in queue order. */
export function operatorTurnQuestions(view: Iterable<Question> = openQuestions.values()): Question[] {
  const rows: Question[] = []
  for (const question of view) {
    if (isAwaitingOperator(question)) {
      rows.push(question)
    }
  }
  return sortQuestions(rows)
}

/** The operator-turn count the nav link shows. */
export function operatorTurnCount(view: Iterable<Question> = openQuestions.values()): number {
  let count = 0
  for (const question of view) {
    if (isAwaitingOperator(question)) {
      count++
    }
  }
  return count
}

/** The Other row's display number; an option at position n is numbered n. */
export const OTHER_NUMBER = 0

/**
 * One numbered row of the answer form. The number is display only: the agent's
 * key is what goes on the wire and is never shown.
 */
export interface OptionRow {
  number: number
  key: string
  label: string
  detail: string
  recommended: boolean
}

/** The question's options in the agent's order, numbered from 1. */
export function optionRows(question: Question): OptionRow[] {
  return question.options.map((option, index) => ({
    number: index + 1,
    key: option.key,
    label: option.label,
    detail: option.detail,
    recommended: question.recommended !== '' && option.key === question.recommended,
  }))
}

/**
 * The chosen answer row, held by the agent's KEY and never by a display number.
 * A revision can reorder, insert or remove options, and a number would then
 * silently point at a different option: the key is the only identity that
 * survives the change. `none` is nothing chosen yet; `other` is the Other row,
 * whose own text is the answer.
 */
export type AnswerChoice =
  | { kind: 'none' }
  | { kind: 'other' }
  | { kind: 'option'; key: string }

/**
 * The row the form opens on: the recommended option when one is named, Other
 * when the question offers no options at all, and nothing otherwise (the
 * operator picks, and Answer stays disabled until they do).
 */
export function initialChoice(question: Question | undefined): AnswerChoice {
  if (question === undefined) {
    return { kind: 'none' }
  }
  const recommended = question.options.find(
    (option) => question.recommended !== '' && option.key === question.recommended,
  )
  if (recommended !== undefined) {
    return { kind: 'option', key: recommended.key }
  }
  return question.options.length === 0 ? { kind: 'other' } : { kind: 'none' }
}

/**
 * Where the draft's choice sits in the CURRENT revision: an option's 1-based
 * number, OTHER_NUMBER for Other, and null when nothing is chosen or when the
 * revision no longer offers the chosen option (`choiceUnavailable` tells those
 * two apart). The number is derived, never stored, so a reordered revision
 * moves the selection with its option instead of re-pointing it.
 */
export function choiceNumber(question: Question, draft: AnswerDraft): number | null {
  const choice = draft.choice
  switch (choice.kind) {
    case 'none':
      return null
    case 'other':
      return OTHER_NUMBER
    case 'option': {
      const at = question.options.findIndex((option) => option.key === choice.key)
      return at < 0 ? null : at + 1
    }
  }
}

/** The display number the form opens on: 1..n, 0 for Other, null for nothing. */
export function initialNumber(question: Question | undefined): number | null {
  if (question === undefined) {
    return null
  }
  return choiceNumber(question, initialAnswerDraft(question))
}

/**
 * The operator's answer form. `choice` is the selected row held by agent key,
 * so a revision that reorders, inserts or removes options keeps the same option
 * chosen (or keeps it chosen and unavailable once it is gone).
 *
 * `comment` and `other` are the operator's words VERBATIM, never trimmed:
 * `answer_text` is stored as written (design §3), and leading/trailing
 * whitespace or newlines can be meaningful markdown. A comment belongs to the
 * option it was typed for, so choosing another option drops it.
 */
export interface AnswerDraft {
  choice: AnswerChoice
  comment: string
  other: string
}

export function initialAnswerDraft(question: Question | undefined): AnswerDraft {
  return { choice: initialChoice(question), comment: '', other: '' }
}

/** Chooses an option by agent key, dropping a comment typed for another one. */
export function chooseKey(draft: AnswerDraft, key: string): AnswerDraft {
  if (draft.choice.kind === 'option' && draft.choice.key === key) {
    return draft
  }
  return { ...draft, choice: { kind: 'option', key }, comment: '' }
}

/** Chooses the Other row, keeping its own text; a comment belongs to no option. */
export function chooseOther(draft: AnswerDraft): AnswerDraft {
  if (draft.choice.kind === 'other') {
    return draft
  }
  return { ...draft, choice: { kind: 'other' }, comment: '' }
}

/** Whether the draft chose an option this revision no longer offers. */
export function choiceUnavailable(question: Question, draft: AnswerDraft): boolean {
  const choice = draft.choice
  if (choice.kind !== 'option') {
    return false
  }
  return !question.options.some((option) => option.key === choice.key)
}

/** What Answer sends: the agent's key plus an optional comment, or Other's text. */
export interface AnswerPayload {
  key: string
  text: string
}

/**
 * answerPayload is what the Answer button sends, or null when there is nothing
 * to send: no row chosen, Other chosen with no words, or an option the current
 * revision no longer offers (that one is kept chosen and unavailable, never
 * silently swapped for whichever option now sits at the old position). Other's
 * text IS the answer, so it goes with no key and a blank Other is never
 * sendable. `trim()` decides emptiness only; it never rewrites what is sent.
 */
export function answerPayload(question: Question, draft: AnswerDraft): AnswerPayload | null {
  const choice = draft.choice
  switch (choice.kind) {
    case 'none':
      return null
    case 'other':
      if (draft.other.trim() === '') {
        return null
      }
      return { key: '', text: draft.other }
    case 'option': {
      const row = optionRows(question).find((candidate) => candidate.key === choice.key)
      if (row === undefined) {
        return null
      }
      return { key: row.key, text: draft.comment }
    }
  }
}

/** The payload a digit answers with: that option alone, never a comment. */
export function shortcutPayload(question: Question, number: number): AnswerPayload | null {
  const empty: AnswerDraft = { choice: { kind: 'none' }, comment: '', other: '' }
  if (number === OTHER_NUMBER) {
    return answerPayload(question, { ...empty, choice: { kind: 'other' } })
  }
  const row = optionRows(question).find((candidate) => candidate.number === number)
  if (row === undefined) {
    return null
  }
  return answerPayload(question, { ...empty, choice: { kind: 'option', key: row.key } })
}

/** The open questions in the order the screen lists them: ledger, then queue order. */
export function queueOrder(view: Iterable<Question> = openQuestions.values()): Question[] {
  return groupByLedger(view).flatMap((group) => group.questions)
}

/**
 * The next open operator-turn question after `currentId` in list order, or
 * undefined when nothing after it is waiting on the operator. That undefined is
 * what returns the view to the list.
 */
export function nextOperatorQuestion(
  view: Iterable<Question>,
  currentId: string,
): Question | undefined {
  const rows = queueOrder(view)
  const at = rows.findIndex((row) => row.id === currentId)
  const after = at < 0 ? rows : rows.slice(at + 1)
  return after.find((row) => isAwaitingOperator(row))
}

/** One rendered line of a question's conversation. */
export interface ThreadRow {
  seq: bigint
  /** operator and asker are chat rows; system is a centred line. */
  side: 'operator' | 'asker' | 'system'
  text: string
  author: string
  at?: Timestamp
}

/**
 * The question's thread as chat rows in seq order: the create event opens it
 * on the asker's side, a reply sits on its author's side, and an edit, an
 * answer and a withdrawal are system lines. An edit's rev is the revision it
 * replaced, so the line names the revision it produced.
 */
export function threadRows(question: Question): ThreadRow[] {
  return [...question.events]
    .sort((a, b) => (a.seq < b.seq ? -1 : a.seq > b.seq ? 1 : 0))
    .map((event) => eventRow(event, question))
}

/**
 * The words of an answered question: the event's own answer text when it has
 * any (Other's words, or the comment that rode with an option), else the option
 * the record names, by its label and falling back to the key. Empty only for a
 * record that carries neither, which the answer line then states plainly.
 */
function answerLabel(event: QuestionEvent, question: Question): string {
  const text = event.text.trim()
  if (text !== '') {
    return text
  }
  if (question.answerKey === '') {
    return ''
  }
  const option = question.options.find((candidate) => candidate.key === question.answerKey)
  return option?.label ?? question.answerKey
}

export function eventRow(event: QuestionEvent, question: Question): ThreadRow {
  const base = { seq: event.seq, author: event.author, at: event.createdAt }
  switch (event.kind) {
    case 'create':
      return { ...base, side: 'asker', text: question.title }
    case 'reply':
      return {
        ...base,
        side: event.authorKind === TURN_ASKER ? 'asker' : 'operator',
        text: event.text,
      }
    case 'edit':
      return { ...base, side: 'system', text: `agent updated the question (rev ${event.rev + 1n})` }
    case 'answer': {
      const label = answerLabel(event, question)
      return {
        ...base,
        side: 'system',
        text: label === '' ? 'you answered the question' : `Answered: ${label}`,
      }
    }
    case 'withdraw':
      return {
        ...base,
        side: 'system',
        text:
          event.authorKind === TURN_ASKER
            ? 'agent withdrew the question'
            : 'you dismissed the question',
      }
    default:
      return { ...base, side: 'system', text: `${event.kind} (rev ${event.rev})` }
  }
}

/**
 * The one stale-refusal notice: the revision the action was sent against and
 * the revision the question is at now. A refusal that did not move the
 * revision (a group answer refused for another question in the group) says so
 * without inventing numbers.
 */
export function staleNotice(from: bigint, to: bigint): string {
  if (from === to) {
    return 'question changed'
  }
  return `question changed (rev ${from} → ${to})`
}

/** The operator's per-question drafts: the answer form and the reply composer. */
export interface QuestionDraft {
  answer: AnswerDraft
  reply: string
}

export function emptyQuestionDraft(question: Question | undefined): QuestionDraft {
  return { answer: initialAnswerDraft(question), reply: '' }
}

/**
 * A stale refusal swaps in the current question and keeps every draft: the
 * chosen option, the comment, the Other text and the reply. The draft comes
 * back untouched and the notice names both revisions. Nothing is retried.
 *
 * The choice needs no remap: it is held by the agent's key, so an option list
 * that was reordered, shifted or shortened by the revision shows the same
 * option at the number it now sits at. An option the revision dropped stays
 * chosen and unavailable (answerPayload is null and choiceUnavailable says so)
 * rather than silently becoming whichever option now sits at the old position.
 */
export function mergeStaleDraft(
  draft: QuestionDraft,
  from: bigint,
  current: Question,
): { draft: QuestionDraft; notice: string } {
  return { draft, notice: staleNotice(from, current.rev) }
}

/**
 * Input types that take no typed text. A digit pressed on one of these is a
 * shortcut, not text, which is what keeps the option radios from going inert
 * under the operator's fingers. Every other type (text, search, email, number,
 * a date variant, or one this list has never heard of) is text entry.
 */
const NON_TEXT_INPUT_TYPES = new Set([
  'radio',
  'checkbox',
  'button',
  'submit',
  'reset',
  'range',
  'color',
  'file',
  'image',
  'hidden',
])

/**
 * Whether a node takes typed text, so a digit pressed there is that text. An
 * `<input>` counts only when its type takes text: a radio, a checkbox or a
 * button takes none, so digits stay live while one of those has focus.
 */
export function isTextEntry(node: Element | null): boolean {
  if (node === null) {
    return false
  }
  const tag = node.tagName.toLowerCase()
  if (tag === 'input') {
    const type = (node.getAttribute('type') ?? 'text').toLowerCase()
    return !NON_TEXT_INPUT_TYPES.has(type)
  }
  if (tag === 'textarea' || tag === 'select') {
    return true
  }
  if ((node as HTMLElement).isContentEditable === true) {
    return true
  }
  return node.closest('[contenteditable]') !== null
}

/**
 * The digit a keydown carries when no text field has focus: 0..9 for an
 * unmodified digit key, null for anything else. The event's target and the
 * focused element are both checked, because a digit typed into a field is that
 * field's text, never a shortcut.
 */
export function digitShortcut(event: KeyboardEvent, active: Element | null): number | null {
  if (event.ctrlKey || event.metaKey || event.altKey) {
    return null
  }
  const target = event.target instanceof Element ? event.target : null
  if (isTextEntry(target) || isTextEntry(active)) {
    return null
  }
  if (!/^[0-9]$/.test(event.key)) {
    return null
  }
  return Number(event.key)
}

/** One row of the "accept recommended for group" preview. */
export interface GroupAcceptRow {
  id: string
  title: string
  rev: bigint
  key: string
  label: string
}

/**
 * The exact group answer: exactly the questions the call will answer, at the
 * revisions they were read at. AnswerGroup refuses the whole call unless every
 * listed id is in the group, open, operator-turn, at the listed rev and
 * recommended, so the preview filters to those and the send uses the preview.
 */
export interface GroupPreview {
  groupId: string
  items: QuestionRev[]
  rows: GroupAcceptRow[]
}

export function previewGroupAccept(questions: Iterable<Question>, groupId: string): GroupPreview {
  const rows: GroupAcceptRow[] = []
  for (const question of questions) {
    if (question.groupId !== groupId) {
      continue
    }
    if (question.state !== STATE_OPEN || question.turn !== TURN_OPERATOR) {
      continue
    }
    if (question.recommended === '') {
      continue
    }
    const option = question.options.find((candidate) => candidate.key === question.recommended)
    rows.push({
      id: question.id,
      title: question.title,
      rev: question.rev,
      key: question.recommended,
      label: option?.label ?? '',
    })
  }
  rows.sort((a, b) => a.id.localeCompare(b.id))
  return {
    groupId,
    items: rows.map((row) => create(QuestionRevSchema, { id: row.id, rev: row.rev })),
    rows,
  }
}

/** A FailedPrecondition is "the question changed": nothing was written. */
export function isStaleRefusal(error: unknown): boolean {
  return error instanceof ConnectError && error.code === Code.FailedPrecondition
}

export function errorMessage(error: unknown): string {
  if (error instanceof ConnectError) {
    return error.rawMessage || error.message
  }
  if (error instanceof Error) {
    return error.message
  }
  return String(error)
}

/**
 * Adopts a record an RPC answered with. The view is the OPEN view, so a final
 * state leaves it at once instead of waiting for the watch's removal.
 */
function adopt(question: Question | undefined): Question | undefined {
  if (question === undefined) {
    return undefined
  }
  if (question.state === STATE_OPEN) {
    applyUpsert(openQuestions, question)
  } else {
    applyRemoval(openQuestions, question.id, question.seq)
  }
  return question
}

export async function replyToQuestion(
  id: string,
  rev: bigint,
  text: string,
): Promise<Question | undefined> {
  const response = await client.replyQuestion({ id, rev, text })
  return adopt(response.question)
}

export async function answerQuestion(
  id: string,
  rev: bigint,
  payload: AnswerPayload,
): Promise<Question | undefined> {
  const response = await client.answerQuestion({ id, rev, key: payload.key, text: payload.text })
  return adopt(response.question)
}

export async function sendGroupAccept(preview: GroupPreview): Promise<Question[]> {
  const response = await client.answerGroup({ groupId: preview.groupId, items: preview.items })
  for (const question of response.questions) {
    adopt(question)
  }
  return response.questions
}

export async function withdrawQuestion(
  id: string,
  expectRev: bigint,
): Promise<Question | undefined> {
  const response = await client.withdrawQuestion({ id, expectRev })
  return adopt(response.question)
}

/**
 * Re-lists the open queue and folds it into the view by seq. It never removes
 * an id the list does not carry: a question created after the read would be
 * dropped, and the watch is the authority for removals.
 */
export async function refreshQuestions(): Promise<void> {
  let pageToken = ''
  for (let page = 0; page < MAX_LIST_PAGES; page++) {
    const response = await client.listQuestions({ state: STATE_OPEN, pageToken })
    for (const question of response.questions) {
      applyUpsert(openQuestions, question)
    }
    pageToken = response.nextPageToken
    if (pageToken === '') {
      return
    }
  }
}
