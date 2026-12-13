import { create } from '@bufbuild/protobuf'
import type { Client } from '@connectrpc/connect'
import { Code, ConnectError } from '@connectrpc/connect'
import { SvelteMap } from 'svelte/reactivity'
import { writable } from 'svelte/store'
import type {
  Control,
  Question,
  QuestionChange,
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
    if (question.turn === TURN_OPERATOR) {
      rows.push(question)
    }
  }
  return sortQuestions(rows)
}

/** The operator-turn count the nav link shows. */
export function operatorTurnCount(view: Iterable<Question> = openQuestions.values()): number {
  let count = 0
  for (const question of view) {
    if (question.turn === TURN_OPERATOR) {
      count++
    }
  }
  return count
}

/**
 * A frozen answer: the exact payload the operator confirmed. It is captured
 * when Answer opens and never re-read from the live question, so a push that
 * lands while the confirmation is on screen cannot change what is sent.
 *
 * `text` is the operator's words VERBATIM, never trimmed: `answer_text` is
 * stored as they wrote it (design §3), and leading/trailing whitespace or
 * newlines can be meaningful markdown (an indented code block, a blank line).
 */
export interface FrozenAnswer {
  id: string
  rev: bigint
  key: string
  text: string
  title: string
  /** The chosen option's label, for the confirmation panel; empty for free text. */
  label: string
}

export function freezeAnswer(question: Question, key: string, text: string): FrozenAnswer {
  const option = question.options.find((candidate) => candidate.key === key)
  return {
    id: question.id,
    rev: question.rev,
    key,
    // Verbatim: the bytes the operator confirmed are the bytes that are sent.
    text,
    title: question.title,
    label: option?.label ?? '',
  }
}

/**
 * An answer is sendable when it names an option or carries the operator's
 * words. `trim()` decides EMPTINESS only (whitespace alone is no words); it
 * never rewrites what is sent.
 */
export function answerIsSendable(frozen: FrozenAnswer | null): frozen is FrozenAnswer {
  return frozen !== null && (frozen.key !== '' || frozen.text.trim() !== '')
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
 * A frozen group accept: exactly the questions the call will answer, at the
 * revisions they were previewed at. AnswerGroup refuses the whole call unless
 * every listed id is in the group, open, operator-turn, at the listed rev and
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

export async function answerQuestion(frozen: FrozenAnswer): Promise<Question | undefined> {
  const response = await client.answerQuestion({
    id: frozen.id,
    rev: frozen.rev,
    key: frozen.key,
    text: frozen.text,
  })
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
