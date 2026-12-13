<script lang="ts">
  import { timestampDate } from '@bufbuild/protobuf/wkt'
  import type { Timestamp } from '@bufbuild/protobuf/wkt'
  import type { Question } from '../gen/rafiki/v1/control_pb'
  import ConfirmDialog from '../lib/components/ConfirmDialog.svelte'
  import { relTime } from '../lib/format'
  import {
    TURN_ASKER,
    TURN_OPERATOR,
    answerIsSendable,
    answerQuestion,
    errorMessage,
    freezeAnswer,
    groupByLedger,
    isStaleRefusal,
    openQuestions,
    operatorTurnQuestions,
    previewGroupAccept,
    refreshQuestions,
    replyToQuestion,
    restartQuestions,
    sendGroupAccept,
    watchState,
    withdrawQuestion,
    type FrozenAnswer,
    type GroupPreview,
  } from '../lib/questions.svelte'
  import { pushToast } from '../lib/toasts'

  interface FrozenRef {
    id: string
    rev: bigint
    title: string
  }

  let selectedId = $state('')
  let replyDraft = $state('')
  // The reply and withdraw bind to the revision the operator opened them
  // against, exactly as the answer payload does: a watch push while a draft is
  // open must not turn into a reply to text they never read.
  let replyTarget = $state<FrozenRef | null>(null)
  let replyRefused = $state(false)
  let withdrawTarget = $state<FrozenRef | null>(null)
  let answerKey = $state('')
  let answerText = $state('')
  // The frozen answer is captured when Answer opens and is what Confirm sends:
  // a push that lands while the panel is on screen cannot change the payload.
  let frozen = $state<FrozenAnswer | null>(null)
  let frozenRefused = $state(false)
  let groupPreview = $state<GroupPreview | null>(null)
  let groupRefused = $state(false)
  let notice = $state('')
  let withdrawing = $state(false)
  let busy = $state(false)
  let refreshing = $state(false)

  const groups = $derived(groupByLedger(openQuestions.values()))
  const operator = $derived(operatorTurnQuestions())
  const selected = $derived(openQuestions.get(selectedId))
  const frozenSendable = $derived(answerIsSendable(frozen))
  const thread = $derived(
    [...(selected?.events ?? [])].sort((a, b) => (a.seq < b.seq ? -1 : a.seq > b.seq ? 1 : 0)),
  )

  // Selection follows the queue: when the selected question leaves the open
  // view (answered or withdrawn), the next operator-turn question takes over,
  // then the first question of any turn.
  $effect(() => {
    if (openQuestions.has(selectedId)) {
      return
    }
    const next = operator[0] ?? groups[0]?.questions[0]
    selectedId = next?.id ?? ''
  })

  // A different question is a different draft: nothing typed for one question
  // is ever sent against another. A stale refusal leaves the selection alone,
  // which is what keeps the draft.
  let draftedFor = ''
  $effect(() => {
    if (selectedId === draftedFor) {
      return
    }
    draftedFor = selectedId
    replyDraft = ''
    replyTarget = null
    replyRefused = false
    withdrawTarget = null
    answerKey = ''
    answerText = ''
    frozen = null
    frozenRefused = false
    groupPreview = null
    groupRefused = false
    notice = ''
  })

  function stale(): void {
    notice = 'This question changed. Your draft is kept; review the latest text and confirm again.'
    // The watch pushes the change, but a refused action is exactly the moment
    // the operator needs the current text, so re-list rather than wait.
    void refreshQuestions().catch(() => undefined)
  }

  function turnBadge(question: Question): string {
    return question.turn === TURN_OPERATOR ? 'operator' : 'asker'
  }

  function isOperatorTurn(question: Question): boolean {
    return question.turn === TURN_OPERATOR
  }

  function select(id: string): void {
    selectedId = id
  }

  async function refresh(): Promise<void> {
    refreshing = true
    try {
      await refreshQuestions()
    } catch (error) {
      pushToast({ kind: 'error', text: `refresh failed: ${errorMessage(error)}` })
    } finally {
      refreshing = false
    }
  }

  // The first keystroke freezes the reply against the revision on screen. After
  // a stale refusal the draft is kept but bound to nothing: editing it again
  // re-freezes against the current text, which is when the operator has re-read
  // the question.
  function noteReplyInput(): void {
    const question = selected
    if (question === undefined) {
      return
    }
    if (replyTarget === null || replyRefused) {
      replyTarget = { id: question.id, rev: question.rev, title: question.title }
      replyRefused = false
    }
  }

  async function sendReply(): Promise<void> {
    const target = replyTarget
    // The reply is the operator's bytes verbatim: `trim()` decides only whether
    // there is anything to send, it never rewrites the text.
    const text = replyDraft
    if (target === null || text.trim() === '' || replyRefused || busy) {
      return
    }
    busy = true
    try {
      await replyToQuestion(target.id, target.rev, text)
      replyDraft = ''
      replyTarget = null
      notice = ''
      pushToast({ kind: 'info', text: 'Reply sent' })
    } catch (error) {
      if (isStaleRefusal(error)) {
        replyRefused = true
        stale()
      } else {
        pushToast({ kind: 'error', text: `reply failed: ${errorMessage(error)}` })
      }
    } finally {
      busy = false
    }
  }

  function openAnswer(): void {
    const question = selected
    if (question === undefined) {
      return
    }
    frozen = freezeAnswer(question, answerKey, answerText)
    frozenRefused = false
    notice = ''
  }

  function dismissAnswer(): void {
    frozen = null
    frozenRefused = false
  }

  async function confirmAnswer(): Promise<void> {
    const payload = frozen
    // A refused payload is never re-sent: the operator re-opens Answer against
    // the current revision, which is the whole point of freezing it.
    if (payload === null || !frozenSendable || frozenRefused || busy) {
      return
    }
    busy = true
    try {
      await answerQuestion(payload)
      frozen = null
      answerKey = ''
      answerText = ''
      notice = ''
      pushToast({ kind: 'info', text: 'Answer sent' })
    } catch (error) {
      if (isStaleRefusal(error)) {
        frozenRefused = true
        stale()
      } else {
        pushToast({ kind: 'error', text: `answer failed: ${errorMessage(error)}` })
      }
    } finally {
      busy = false
    }
  }

  function openGroupAccept(): void {
    const question = selected
    if (question === undefined || question.groupId === '') {
      return
    }
    groupPreview = previewGroupAccept(openQuestions.values(), question.groupId)
    groupRefused = false
    notice = ''
  }

  function dismissGroupAccept(): void {
    groupPreview = null
    groupRefused = false
  }

  async function confirmGroupAccept(): Promise<void> {
    const preview = groupPreview
    if (preview === null || preview.rows.length === 0 || groupRefused || busy) {
      return
    }
    busy = true
    try {
      const answered = await sendGroupAccept(preview)
      groupPreview = null
      notice = ''
      pushToast({
        kind: 'info',
        text: `Answered ${answered.length} question${answered.length === 1 ? '' : 's'}`,
      })
    } catch (error) {
      if (isStaleRefusal(error)) {
        groupRefused = true
        stale()
      } else {
        pushToast({ kind: 'error', text: `group answer failed: ${errorMessage(error)}` })
      }
    } finally {
      busy = false
    }
  }

  // The dialog freezes the question it was raised against: the confirm is sent
  // at that revision, not at whatever the watch has pushed since.
  function openWithdraw(): void {
    const question = selected
    if (question === undefined || busy) {
      return
    }
    withdrawTarget = { id: question.id, rev: question.rev, title: question.title }
    withdrawing = true
  }

  function cancelWithdraw(): void {
    withdrawing = false
    withdrawTarget = null
  }

  async function confirmWithdraw(): Promise<void> {
    const target = withdrawTarget
    withdrawing = false
    withdrawTarget = null
    if (target === null || busy) {
      return
    }
    busy = true
    try {
      await withdrawQuestion(target.id, target.rev)
      notice = ''
      pushToast({ kind: 'info', text: 'Question withdrawn' })
    } catch (error) {
      if (isStaleRefusal(error)) {
        // Nothing to keep for a withdrawal, and the old revision must not be
        // re-sent: the operator re-opens the dialog against the current text.
        stale()
      } else {
        pushToast({ kind: 'error', text: `withdraw failed: ${errorMessage(error)}` })
      }
    } finally {
      busy = false
    }
  }

  function when(value: Timestamp | undefined): Date | undefined {
    return value === undefined ? undefined : timestampDate(value)
  }
</script>

<div class="flex h-full min-h-0 flex-col">
  <header class="flex flex-wrap items-center gap-2 border-b border-base-300 p-2">
    <h1 class="text-lg font-semibold">Questions</h1>
    <span class="badge badge-sm">{operator.length} waiting on you</span>
    <button
      type="button"
      class="btn btn-xs ml-auto"
      disabled={refreshing}
      onclick={() => void refresh()}
    >
      {refreshing ? 'Refreshing' : 'Refresh'}
    </button>
  </header>

  {#if $watchState !== 'live'}
    <div
      class="alert {$watchState === 'stopped' ? 'alert-error' : 'alert-warning'} m-2 text-sm"
      role="status"
    >
      {#if $watchState === 'stopped'}
        <span>Questions are not updating: the watch stopped.</span>
        <button type="button" class="btn btn-xs ml-2" onclick={() => restartQuestions()}>
          Retry
        </button>
      {:else}
        <span>Questions disconnected; reconnecting.</span>
      {/if}
    </div>
  {/if}

  <div class="flex min-h-0 flex-1">
    <nav class="w-80 shrink-0 overflow-auto border-r border-base-300 p-2" aria-label="Question queue">
      {#if groups.length === 0}
        <p class="p-2 text-sm opacity-70">No open questions.</p>
      {/if}
      {#each groups as group (group.ledger)}
        <section class="mb-3">
          <h2 class="mb-1 text-xs font-semibold uppercase opacity-60">
            {group.ledger || 'no ledger'}
          </h2>
          <ul class="space-y-1">
            {#each group.questions as question (question.id)}
              <li>
                <button
                  type="button"
                  class="w-full rounded-lg border p-2 text-left text-sm {question.id === selectedId
                    ? 'border-primary bg-base-200'
                    : 'border-base-300'}"
                  onclick={() => select(question.id)}
                >
                  <span class="block truncate font-medium">{question.title}</span>
                  <span class="mt-1 flex flex-wrap items-center gap-1">
                    <span
                      class="badge badge-xs {isOperatorTurn(question)
                        ? 'badge-warning'
                        : 'badge-ghost'}"
                      >{turnBadge(question)}</span
                    >
                    {#if question.askerClosed}
                      <span class="badge badge-xs badge-error">asker closed</span>
                    {/if}
                    <span class="text-xs opacity-60">{question.askedByName || question.askedBy}</span>
                  </span>
                </button>
              </li>
            {/each}
          </ul>
        </section>
      {/each}
    </nav>

    <section class="min-w-0 flex-1 overflow-auto p-3">
      {#if selected === undefined}
        <p class="text-sm opacity-70">Select a question.</p>
      {:else}
        <article class="space-y-3">
          <header class="space-y-1">
            <h2 class="text-lg font-semibold">{selected.title}</h2>
            <div class="flex flex-wrap items-center gap-2 text-xs">
              <span
                class="badge badge-sm {isOperatorTurn(selected) ? 'badge-warning' : 'badge-ghost'}"
                >{turnBadge(selected)}</span
              >
              {#if selected.askerClosed}
                <span class="badge badge-sm badge-error">asker closed</span>
              {/if}
              <span class="opacity-70">{selected.ledger || 'no ledger'}</span>
              <span class="opacity-70">rev {selected.rev}</span>
              <span class="opacity-70">{selected.askedByName || selected.askedBy}</span>
              <span class="opacity-60">{relTime(when(selected.createdAt))}</span>
            </div>
          </header>

          <p class="whitespace-pre-wrap text-sm">{selected.body}</p>

          {#if selected.options.length > 0}
            <div class="space-y-1">
              <h3 class="text-xs font-semibold uppercase opacity-60">Options</h3>
              {#each selected.options as option (option.key)}
                <label
                  class="flex cursor-pointer items-start gap-2 rounded-lg border border-base-300 p-2"
                >
                  <input
                    type="radio"
                    class="radio radio-sm"
                    name="answer-key"
                    value={option.key}
                    checked={answerKey === option.key}
                    onchange={() => (answerKey = option.key)}
                  />
                  <span class="min-w-0 flex-1">
                    <span class="block text-sm font-medium"
                      >{option.label}
                      {#if option.key === selected.recommended}
                        <span class="badge badge-xs badge-success">recommended</span>
                      {/if}</span
                    >
                    {#if option.detail !== ''}
                      <details class="mt-1">
                        <summary class="cursor-pointer text-xs opacity-70">details</summary>
                        <p class="mt-1 whitespace-pre-wrap text-xs opacity-80">{option.detail}</p>
                      </details>
                    {/if}
                  </span>
                </label>
              {/each}
              <label class="flex items-center gap-2 text-sm">
                <input
                  type="radio"
                  class="radio radio-sm"
                  name="answer-key"
                  value=""
                  checked={answerKey === ''}
                  onchange={() => (answerKey = '')}
                />
                no option, answer in my own words
              </label>
            </div>
          {/if}

          {#if selected.recommended !== '' || selected.reason !== ''}
            <div class="rounded-lg border border-base-300 p-2 text-sm">
              <h3 class="text-xs font-semibold uppercase opacity-60">Recommendation</h3>
              {#if selected.recommended !== ''}
                <p class="font-medium">
                  {selected.options.find((option) => option.key === selected.recommended)?.label ||
                    selected.recommended}
                  <span class="text-xs opacity-60">({selected.recommended})</span>
                </p>
              {/if}
              {#if selected.reason !== ''}
                <p class="mt-1 whitespace-pre-wrap opacity-80">{selected.reason}</p>
              {/if}
            </div>
          {/if}

          {#if notice !== ''}
            <div class="alert alert-warning text-sm" role="status">{notice}</div>
          {/if}

          <div class="space-y-2 rounded-lg border border-base-300 p-2">
            <h3 class="text-xs font-semibold uppercase opacity-60">Reply</h3>
            {#if selected.askerClosed}
              <p class="text-sm opacity-70">
                The asker is closed, so a reply would reach nobody. You can still answer (the
                record keeps the decision) or withdraw.
              </p>
            {:else}
              <textarea
                class="textarea textarea-bordered w-full"
                rows="2"
                aria-label="Reply"
                placeholder="Reply to the asker, or ask for a correction"
                bind:value={replyDraft}
                oninput={noteReplyInput}
              ></textarea>
              <div class="flex items-center gap-2">
                <button
                  type="button"
                  class="btn btn-sm"
                  disabled={busy || replyDraft.trim() === '' || replyTarget === null || replyRefused}
                  onclick={() => void sendReply()}
                >
                  Reply
                </button>
                {#if replyTarget !== null}
                  <span class="text-xs opacity-60">against rev {replyTarget.rev}</span>
                {/if}
              </div>
              {#if replyRefused}
                <p class="text-xs opacity-70">
                  Edit the reply to bind it to the current text before sending it again.
                </p>
              {/if}
            {/if}
          </div>

          <div class="space-y-2 rounded-lg border border-base-300 p-2">
            <h3 class="text-xs font-semibold uppercase opacity-60">Answer</h3>
            {#if frozen === null}
              <textarea
                class="textarea textarea-bordered w-full"
                rows="2"
                aria-label="Answer"
                placeholder={selected.options.length > 0
                  ? 'Optional words to go with the option'
                  : 'Your answer'}
                bind:value={answerText}
              ></textarea>
              <button
                type="button"
                class="btn btn-sm btn-primary"
                disabled={busy || (answerKey === '' && answerText.trim() === '')}
                onclick={openAnswer}
              >
                Answer
              </button>
            {:else}
              <div class="rounded-lg bg-base-200 p-2 text-sm">
                <p class="text-xs font-semibold uppercase opacity-60">
                  This exact answer will be sent
                </p>
                <dl class="mt-1 grid grid-cols-[6rem_1fr] gap-1">
                  <dt class="opacity-60">question</dt>
                  <dd class="break-all">{frozen.id}</dd>
                  <dt class="opacity-60">revision</dt>
                  <dd>{frozen.rev}</dd>
                  <dt class="opacity-60">option</dt>
                  <dd>
                    {#if frozen.key === ''}
                      none
                    {:else}
                      {frozen.label || frozen.key}
                      <span class="opacity-60">({frozen.key})</span>
                    {/if}
                  </dd>
                  <dt class="opacity-60">text</dt>
                  <dd class="whitespace-pre-wrap">{frozen.text === '' ? 'none' : frozen.text}</dd>
                </dl>
                <p class="mt-1 text-xs opacity-60">{frozen.title}</p>
              </div>
              <div class="flex gap-2">
                <button
                  type="button"
                  class="btn btn-sm btn-primary"
                  disabled={busy || frozenRefused || !frozenSendable}
                  onclick={() => void confirmAnswer()}
                >
                  Confirm answer
                </button>
                <button type="button" class="btn btn-sm" onclick={dismissAnswer}>Cancel</button>
              </div>
              {#if frozenRefused}
                <p class="text-xs opacity-70">
                  Re-open Answer to capture the current revision before confirming again.
                </p>
              {/if}
            {/if}
          </div>

          {#if selected.groupId !== ''}
            <div class="space-y-2 rounded-lg border border-base-300 p-2">
              <h3 class="text-xs font-semibold uppercase opacity-60">Group</h3>
              {#if groupPreview === null}
                <p class="text-sm opacity-70">
                  Accepting the recommendation for the group answers every ready question in it at
                  once.
                </p>
                <button
                  type="button"
                  class="btn btn-sm"
                  disabled={busy}
                  onclick={openGroupAccept}
                >
                  Accept recommended for group
                </button>
              {:else}
                <p class="text-xs font-semibold uppercase opacity-60">
                  Exactly these questions will be answered
                </p>
                {#if groupPreview.rows.length === 0}
                  <p class="text-sm opacity-70">
                    No question in this group is waiting on you with a recommendation.
                  </p>
                {:else}
                  <ul class="space-y-1 text-sm">
                    {#each groupPreview.rows as row (row.id)}
                      <li class="rounded border border-base-300 p-1">
                        <span class="break-all text-xs opacity-60">{row.id}</span>
                        <span class="ml-1">rev {row.rev}</span>
                        <span class="block truncate">{row.title}</span>
                        <span class="block text-xs opacity-70">
                          {row.label || row.key} ({row.key})
                        </span>
                      </li>
                    {/each}
                  </ul>
                {/if}
                <div class="flex gap-2">
                  <button
                    type="button"
                    class="btn btn-sm btn-primary"
                    disabled={busy || groupRefused || groupPreview.rows.length === 0}
                    onclick={() => void confirmGroupAccept()}
                  >
                    Confirm {groupPreview.rows.length} answer{groupPreview.rows.length === 1
                      ? ''
                      : 's'}
                  </button>
                  <button type="button" class="btn btn-sm" onclick={dismissGroupAccept}>
                    Cancel
                  </button>
                </div>
              {/if}
            </div>
          {/if}

          <div class="flex gap-2">
            <button
              type="button"
              class="btn btn-sm btn-error"
              disabled={busy}
              onclick={openWithdraw}
            >
              Withdraw
            </button>
          </div>

          <div class="space-y-1">
            <h3 class="text-xs font-semibold uppercase opacity-60">Thread</h3>
            {#if thread.length === 0}
              <p class="text-sm opacity-70">No entries yet.</p>
            {/if}
            <ul class="space-y-1">
              {#each thread as event (event.seq)}
                <li class="rounded-lg border border-base-300 p-2 text-sm">
                  <div class="flex flex-wrap items-center gap-1 text-xs opacity-70">
                    <span class="badge badge-xs">{event.kind}</span>
                    <span>{event.authorKind === TURN_ASKER ? 'asker' : 'operator'}</span>
                    <span class="opacity-60">{event.author}</span>
                    <span>rev {event.rev}</span>
                    <span class="opacity-60">{relTime(when(event.createdAt))}</span>
                  </div>
                  {#if event.text !== ''}
                    <p class="mt-1 whitespace-pre-wrap">{event.text}</p>
                  {/if}
                </li>
              {/each}
            </ul>
          </div>
        </article>
      {/if}
    </section>
  </div>
</div>

{#if withdrawing}
  <ConfirmDialog
    title="Withdraw question"
    body="This closes the question without an answer. The asker is told it was withdrawn."
    confirmLabel="Withdraw"
    danger
    onconfirm={() => void confirmWithdraw()}
    oncancel={cancelWithdraw}
  />
{/if}
