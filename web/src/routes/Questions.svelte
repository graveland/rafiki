<script lang="ts">
  import { timestampDate } from '@bufbuild/protobuf/wkt'
  import type { Timestamp } from '@bufbuild/protobuf/wkt'
  import type { Question } from '../gen/rafiki/v1/control_pb'
  import { relTime } from '../lib/format'
  import {
    OTHER_NUMBER,
    TURN_ASKER,
    TURN_OPERATOR,
    answerPayload,
    answerQuestion,
    choiceUnavailable,
    chooseKey,
    chooseOther,
    digitShortcut,
    emptyQuestionDraft,
    errorMessage,
    groupByLedger,
    isStaleRefusal,
    mergeStaleDraft,
    nextOperatorQuestion,
    openQuestions,
    operatorTurnQuestions,
    optionRows,
    previewGroupAccept,
    refreshQuestions,
    replyToQuestion,
    restartQuestions,
    sendGroupAccept,
    shortcutPayload,
    staleNotice,
    threadRows,
    watchState,
    withdrawQuestion,
    type AnswerPayload,
    type GroupPreview,
    type OptionRow,
    type QuestionDraft,
  } from '../lib/questions.svelte'
  import { pushToast } from '../lib/toasts'

  let selectedId = $state('')
  // Answering from the keyboard moves to the next question; when none is left
  // the view is the list, and the selection effect must not pick one back.
  let listMode = $state(false)
  let draft = $state<QuestionDraft>(emptyQuestionDraft(undefined))
  let notice = $state('')
  let busy = $state(false)
  let refreshing = $state(false)
  let otherField = $state<HTMLTextAreaElement>()
  let actionsMenu = $state<HTMLDetailsElement>()

  const groups = $derived(groupByLedger(openQuestions.values()))
  const operator = $derived(operatorTurnQuestions())
  const selected = $derived(openQuestions.get(selectedId))
  const rows = $derived(selected === undefined ? [] : optionRows(selected))
  const answer = $derived(selected === undefined ? null : answerPayload(selected, draft.answer))
  const otherChosen = $derived(draft.answer.choice.kind === 'other')
  // A stale refusal can swap in a revision that no longer offers the chosen
  // option: it stays chosen, Answer stays disabled and the operator is told.
  const unavailable = $derived(selected !== undefined && choiceUnavailable(selected, draft.answer))
  const thread = $derived(selected === undefined ? [] : threadRows(selected))
  const group = $derived(groupPreview(selected))

  function isChosen(row: OptionRow): boolean {
    return draft.answer.choice.kind === 'option' && draft.answer.choice.key === row.key
  }

  function groupPreview(question: Question | undefined): GroupPreview | null {
    if (question === undefined || question.groupId === '') {
      return null
    }
    return previewGroupAccept(openQuestions.values(), question.groupId)
  }

  // Selection follows the queue: when the selected question leaves the open
  // view (answered or dismissed, here or in another tab), the next
  // operator-turn question takes over, then the first question of any turn.
  // The list is where the operator lands when nothing is waiting on them.
  $effect(() => {
    if (listMode) {
      return
    }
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
    draft = emptyQuestionDraft(selected)
    notice = ''
  })

  function select(id: string): void {
    listMode = false
    selectedId = id
  }

  function turnBadge(question: Question): string {
    return question.turn === TURN_OPERATOR ? 'operator' : 'asker'
  }

  function isOperatorTurn(question: Question): boolean {
    return question.turn === TURN_OPERATOR
  }

  function when(value: Timestamp | undefined): Date | undefined {
    return value === undefined ? undefined : timestampDate(value)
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

  /**
   * A stale refusal swaps in the current question and keeps every draft: the
   * selection, the comment, the Other text and the reply. `from` is the
   * revision the action was sent against. Nothing is retried.
   */
  async function swapInCurrent(id: string, from: bigint): Promise<void> {
    try {
      await refreshQuestions()
    } catch {
      // The watch pushes the change too; a failed read only delays the swap,
      // and the notice still names the revision the action was refused at.
    }
    const current = openQuestions.get(id)
    if (current === undefined) {
      notice = staleNotice(from, from)
      return
    }
    const merged = mergeStaleDraft(draft, from, current)
    draft = merged.draft
    notice = merged.notice
  }

  /** Sends one answer. Returns whether it was accepted, so a caller may move on. */
  async function sendAnswer(question: Question, payload: AnswerPayload): Promise<boolean> {
    if (busy) {
      return false
    }
    busy = true
    try {
      await answerQuestion(question.id, question.rev, payload)
      notice = ''
      pushToast({ kind: 'info', text: 'Answer sent' })
      return true
    } catch (error) {
      if (isStaleRefusal(error)) {
        await swapInCurrent(question.id, question.rev)
      } else {
        pushToast({ kind: 'error', text: `answer failed: ${errorMessage(error)}` })
      }
      return false
    } finally {
      busy = false
    }
  }

  /** Answers with `payload` and moves to the next operator-turn question. */
  async function answerWith(question: Question, payload: AnswerPayload | null): Promise<void> {
    if (payload === null) {
      return
    }
    const next = nextOperatorQuestion(openQuestions.values(), question.id)
    if (await sendAnswer(question, payload)) {
      advance(next)
    }
  }

  function advance(next: Question | undefined): void {
    if (next === undefined) {
      listMode = true
      selectedId = ''
      return
    }
    listMode = false
    selectedId = next.id
  }

  function answerSelected(): void {
    const question = selected
    if (question === undefined) {
      return
    }
    closeActions()
    void answerWith(question, answerPayload(question, draft.answer))
  }

  function choose(key: string): void {
    draft.answer = chooseKey(draft.answer, key)
  }

  function chooseOtherRow(): void {
    draft.answer = chooseOther(draft.answer)
  }

  function focusOther(): void {
    chooseOtherRow()
    otherField?.focus()
  }

  /** Enter in Other answers with it and moves on; Shift+Enter is a newline. */
  function onOtherKeydown(event: KeyboardEvent): void {
    if (event.key !== 'Enter' || event.shiftKey || event.isComposing) {
      return
    }
    const question = selected
    if (question === undefined) {
      return
    }
    event.preventDefault()
    void answerWith(question, answerPayload(question, chooseOther(draft.answer)))
  }

  /**
   * Digits act on the selected question while no text field has focus and the
   * actions menu is closed: 1..9 answer with that option, 0 selects Other and
   * focuses its textarea. The agent's key never appears here; only the display
   * number does.
   */
  function onKeydown(event: KeyboardEvent): void {
    // The Dismiss menu is open in front of the form: a digit belongs to the
    // menu, and answering behind it would act on a screen the operator is not
    // looking at.
    if (actionsMenu?.open === true) {
      return
    }
    const digit = digitShortcut(event, document.activeElement)
    if (digit === null) {
      return
    }
    const question = selected
    if (question === undefined) {
      return
    }
    if (digit === OTHER_NUMBER) {
      event.preventDefault()
      focusOther()
      return
    }
    if (!rows.some((row) => row.number === digit)) {
      return
    }
    event.preventDefault()
    void answerWith(question, shortcutPayload(question, digit))
  }

  async function sendReply(): Promise<void> {
    const question = selected
    // The reply is the operator's bytes verbatim: `trim()` decides only whether
    // there is anything to send, it never rewrites the text.
    const text = draft.reply
    if (question === undefined || text.trim() === '' || busy) {
      return
    }
    busy = true
    try {
      await replyToQuestion(question.id, question.rev, text)
      draft.reply = ''
      notice = ''
      pushToast({ kind: 'info', text: 'Reply sent' })
    } catch (error) {
      if (isStaleRefusal(error)) {
        await swapInCurrent(question.id, question.rev)
      } else {
        pushToast({ kind: 'error', text: `reply failed: ${errorMessage(error)}` })
      }
    } finally {
      busy = false
    }
  }

  /** Enter sends the reply; Shift+Enter is a newline. */
  function onReplyKeydown(event: KeyboardEvent): void {
    if (event.key !== 'Enter' || event.shiftKey || event.isComposing) {
      return
    }
    event.preventDefault()
    void sendReply()
  }

  async function acceptGroup(): Promise<void> {
    const question = selected
    const preview = group
    if (question === undefined || preview === null || preview.rows.length === 0 || busy) {
      return
    }
    busy = true
    try {
      const answered = await sendGroupAccept(preview)
      notice = ''
      pushToast({
        kind: 'info',
        text: `Answered ${answered.length} question${answered.length === 1 ? '' : 's'}`,
      })
    } catch (error) {
      if (isStaleRefusal(error)) {
        await swapInCurrent(question.id, question.rev)
      } else {
        pushToast({ kind: 'error', text: `group answer failed: ${errorMessage(error)}` })
      }
    } finally {
      busy = false
    }
  }

  /** Closes the secondary actions menu, so an action never leaves it hanging. */
  function closeActions(): void {
    if (actionsMenu !== undefined) {
      actionsMenu.open = false
    }
  }

  /** Dismiss is the operator's withdraw: it closes the question without an answer. */
  async function dismiss(): Promise<void> {
    closeActions()
    const question = selected
    if (question === undefined || busy) {
      return
    }
    busy = true
    try {
      await withdrawQuestion(question.id, question.rev)
      notice = ''
      pushToast({ kind: 'info', text: 'Question dismissed' })
    } catch (error) {
      if (isStaleRefusal(error)) {
        await swapInCurrent(question.id, question.rev)
      } else {
        pushToast({ kind: 'error', text: `dismiss failed: ${errorMessage(error)}` })
      }
    } finally {
      busy = false
    }
  }
</script>

<svelte:window onkeydown={onKeydown} />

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
      {#each groups as ledgerGroup (ledgerGroup.ledger)}
        <section class="mb-3">
          <h2 class="mb-1 text-xs font-semibold uppercase opacity-60">
            {ledgerGroup.ledger || 'no ledger'}
          </h2>
          <ul class="space-y-1">
            {#each ledgerGroup.questions as question (question.id)}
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
        <div class="flex flex-col gap-3 lg:flex-row lg:items-start">
          <article class="min-w-0 flex-1 space-y-3">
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

            {#if notice !== ''}
              <div class="alert alert-warning text-sm" role="status">{notice}</div>
            {/if}

            <div class="space-y-2">
              <h3 class="text-xs font-semibold uppercase opacity-60">Answer</h3>

              {#if unavailable}
                <div class="alert alert-warning text-sm" role="status">
                  The option you chose is not in this revision. Choose an option again.
                </div>
              {/if}

              {#each rows as row (row.number)}
                <div
                  class="rounded-lg border p-2 {isChosen(row)
                    ? 'border-primary bg-base-200'
                    : 'border-base-300'}"
                >
                  <label class="flex cursor-pointer items-start gap-2">
                    <input
                      type="radio"
                      class="radio radio-sm"
                      name="answer-number"
                      value={row.number}
                      checked={isChosen(row)}
                      onchange={() => choose(row.key)}
                    />
                    <span class="min-w-0 flex-1">
                      <span class="block text-sm font-medium">
                        {row.number}. {row.label}
                        {#if row.recommended}
                          <span class="badge badge-xs badge-success ml-1">recommended</span>
                        {/if}
                      </span>
                      {#if row.detail !== ''}
                        <span class="mt-1 block whitespace-pre-wrap text-xs opacity-80"
                          >{row.detail}</span
                        >
                      {/if}
                      {#if row.recommended && selected.reason !== ''}
                        <span class="mt-1 block whitespace-pre-wrap text-xs opacity-70"
                          >{selected.reason}</span
                        >
                      {/if}
                    </span>
                  </label>
                  {#if isChosen(row)}
                    <textarea
                      class="textarea textarea-bordered mt-2 w-full"
                      rows="2"
                      aria-label="Comment on option {row.number}"
                      placeholder="Optional comment to go with this option"
                      bind:value={draft.answer.comment}
                    ></textarea>
                  {/if}
                </div>
              {/each}

              <div
                class="rounded-lg border p-2 {otherChosen
                  ? 'border-primary bg-base-200'
                  : 'border-base-300'}"
              >
                <label class="flex cursor-pointer items-start gap-2">
                  <input
                    type="radio"
                    class="radio radio-sm"
                    name="answer-number"
                    value={OTHER_NUMBER}
                    checked={otherChosen}
                    onchange={() => chooseOtherRow()}
                  />
                  <span class="min-w-0 flex-1">
                    <span class="block text-sm font-medium">0. Other</span>
                    <span class="block text-xs opacity-70">Your own words are the answer.</span>
                  </span>
                </label>
                <textarea
                  class="textarea textarea-bordered mt-2 w-full"
                  rows="3"
                  aria-label="Other answer"
                  placeholder="Required: your answer in your own words"
                  required
                  bind:this={otherField}
                  value={draft.answer.other}
                  oninput={(event) => {
                    draft.answer.other = event.currentTarget.value
                    chooseOtherRow()
                  }}
                  onkeydown={onOtherKeydown}
                ></textarea>
              </div>

              <div class="flex flex-wrap items-center gap-2">
                <button
                  type="button"
                  class="btn btn-sm btn-primary"
                  disabled={busy || answer === null}
                  onclick={answerSelected}
                >
                  Answer
                </button>
                {#if group !== null}
                  <button
                    type="button"
                    class="btn btn-sm"
                    disabled={busy || group.rows.length === 0}
                    onclick={() => void acceptGroup()}
                  >
                    Accept recommended for group
                  </button>
                {/if}
                <details class="dropdown dropdown-end ml-auto" bind:this={actionsMenu}>
                  <summary class="btn btn-sm btn-ghost" aria-label="More actions">⋯</summary>
                  <ul class="dropdown-content menu z-10 w-40 rounded-box bg-base-100 p-2 shadow">
                    <li>
                      <button type="button" disabled={busy} onclick={() => void dismiss()}>
                        Dismiss
                      </button>
                    </li>
                  </ul>
                </details>
              </div>
            </div>
          </article>

          <aside
            class="min-w-0 space-y-2 rounded-lg border border-base-300 p-2 lg:w-96 lg:shrink-0"
            aria-label="Conversation"
          >
            <h3 class="text-xs font-semibold uppercase opacity-60">Conversation</h3>
            {#if thread.length === 0}
              <p class="text-sm opacity-70">No entries yet.</p>
            {/if}
            <div class="space-y-2" role="log">
              {#each thread as row (row.seq)}
                {#if row.side === 'system'}
                  <p class="text-center text-xs opacity-60">{row.text}</p>
                {:else if row.side === 'operator'}
                  <div class="flex justify-end">
                    <div class="max-w-[85%] rounded-lg bg-primary px-2 py-1 text-primary-content">
                      <p class="whitespace-pre-wrap text-sm">{row.text}</p>
                      <p class="mt-1 text-right text-xs opacity-70">
                        {relTime(when(row.at))}
                      </p>
                    </div>
                  </div>
                {:else}
                  <div class="flex justify-start">
                    <div class="max-w-[85%] rounded-lg bg-base-200 px-2 py-1">
                      <p class="text-xs opacity-60">
                        {selected.askedByName || row.author}
                      </p>
                      <p class="whitespace-pre-wrap text-sm">{row.text}</p>
                      <p class="mt-1 text-xs opacity-70">{relTime(when(row.at))}</p>
                    </div>
                  </div>
                {/if}
              {/each}
            </div>

            {#if selected.askerClosed}
              <p class="text-sm opacity-70">
                The asker is closed, so a reply would reach nobody. You can still answer (the
                record keeps the decision) or dismiss.
              </p>
            {:else}
              <textarea
                class="textarea textarea-bordered w-full"
                rows="2"
                aria-label="Reply"
                placeholder="Reply to the asker, or ask for a correction"
                bind:value={draft.reply}
                onkeydown={onReplyKeydown}
              ></textarea>
              <div class="flex items-center gap-2">
                <button
                  type="button"
                  class="btn btn-sm"
                  disabled={busy || draft.reply.trim() === ''}
                  onclick={() => void sendReply()}
                >
                  Reply
                </button>
                {#if selected.turn === TURN_ASKER}
                  <span class="text-xs opacity-60">waiting on agent</span>
                {/if}
              </div>
            {/if}
          </aside>
        </div>
      {/if}
    </section>
  </div>
</div>
