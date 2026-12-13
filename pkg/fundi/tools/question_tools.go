// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
)

// QuestionService is the asking child's view of operator questions, bound to
// the child by the daemon; nil means the child may not ask (parented, script,
// native or ownerless), and every question tool is then absent.
//
// The binding carries the caller, so no method takes an identity: a tool
// argument can never name a different asker or owner. The daemon enforces the
// design's rules on every call (asking-capable child, the exact asked_by for
// writes, revision checks, field caps, secret refusal), which is why the tools
// below are thin: they bind arguments and render the record.
type QuestionService interface {
	Create(ctx context.Context, in QuestionCreate) (QuestionView, error)
	Update(ctx context.Context, id string, expectRev int64, in QuestionCreate) (QuestionView, error)
	Withdraw(ctx context.Context, id string, expectRev int64) (QuestionView, error)
	Reply(ctx context.Context, id string, rev int64, text string) (QuestionView, error)
	List(ctx context.Context, f QuestionFilter) ([]QuestionView, error)
	Get(ctx context.Context, id string) (QuestionView, error)
}

// QuestionOption is one answer a question offers. Detail is markdown shown
// collapsed; a question with no options is answered with free text.
type QuestionOption struct {
	Key    string `json:"key"`
	Label  string `json:"label"`
	Detail string `json:"detail,omitempty"`
}

// QuestionEvent is one entry in a question's thread: the create, every edit,
// reply, answer and withdrawal, in seq order. Rev is the revision the entry
// was made against.
type QuestionEvent struct {
	Seq        int64
	AuthorKind string // "operator" or "asker"
	Author     string
	Kind       string // "create", "reply", "edit", "answer" or "withdraw"
	Rev        int64
	Text       string
	Time       time.Time
}

// QuestionView is one question as it stands: the record clients show and the
// authoritative decision an agent reads before acting on an answer.
//
// AnsweredRev is a pointer because a revision of 0 is not a revision, and an
// unanswered question has none. AskerClosed says the child that asked is gone,
// so the operator can still answer (recorded only) but cannot reply.
type QuestionView struct {
	ID          string
	Ledger      string
	GroupID     string
	Title       string
	Body        string
	Options     []QuestionOption
	Recommended string
	Reason      string
	Rev         int64
	Seq         int64
	State       string // "open", "answered" or "withdrawn"
	Turn        string // "operator" (waiting on them) or "asker" (waiting on you)
	AnswerKey   string
	AnswerText  string
	AnsweredRev *int64
	AskerClosed bool
	Events      []QuestionEvent
}

// QuestionCreate is a question's content: for Create the ledger, group and
// new_group too; for Update only the content fields, because an update
// rewrites the question whole rather than patching it.
type QuestionCreate struct {
	Ledger      string
	Title       string
	Body        string
	Options     []QuestionOption
	Recommended string
	Reason      string
	GroupID     string
	NewGroup    bool
}

// QuestionFilter selects questions. A zero field does not filter. Since is an
// RFC3339 time; Limit is the page size, defaulted and capped by the daemon.
type QuestionFilter struct {
	State   string
	Turn    string
	Ledger  string
	GroupID string
	Since   string
	Limit   int
}

const (
	questionCreateDescription = "Ask the operator a question they will answer from their " +
		"queue, by phone or TUI. The body must be answerable on its own: quote the design " +
		"statement, the case and the cost; a file path is a pointer for further reading, " +
		"never a substitute (the operator may be on a phone). Give options with a key, label " +
		"and detail when the answer is a choice, and a recommendation with its reason. Use " +
		"new_group to start a round of related questions and group_id for the rest of the " +
		"round. The answer arrives later as a question event in your inbox; do not wait in a loop. " +
		"An operator reply on the thread is addressed to you; answer it with question_reply."

	questionUpdateDescription = "Revise an open question you asked: rewrite the title, body " +
		"or options, change the recommendation. An update rewrites the question whole, so " +
		"send every field it should have: options, recommended and reason are cleared when " +
		"omitted. expect_rev is the rev you last saw; a mismatch is refused. Every edit bumps " +
		"rev, and an answer the operator began on the old rev is refused, so they reread."

	questionWithdrawDescription = "Close an open question you asked without an answer, " +
		"because it no longer matters. To change a question, update it instead."

	questionReplyDescription = "Add to the thread of a question you asked, e.g. answering " +
		"the operator's request for detail. rev is the rev you last saw. A reply bumps rev. Use " +
		"it to answer an operator's reply on the thread."

	questionListDescription = "Your questions. Default: open ones. Filter by state (open, " +
		"answered, withdrawn, all), turn (meaningful only for open questions: operator = " +
		"waiting on the operator, asker = waiting on you; a final question reads operator " +
		"because it is nobody's move), ledger, group_id, since."

	questionGetDescription = "One question with its full thread and answer. This record is " +
		"the authoritative decision: read it before acting on an answer whose detail is no " +
		"longer in your context, and check its state before acting on a delayed reply. A thread " +
		"reply does not answer the question; only state answered does."
)

func init() {
	DefaultBlueprint.Register(&QuestionCreateBlueprint{})
	DefaultBlueprint.Register(&QuestionUpdateBlueprint{})
	DefaultBlueprint.Register(&QuestionWithdrawBlueprint{})
	DefaultBlueprint.Register(&QuestionReplyBlueprint{})
	DefaultBlueprint.Register(&QuestionListBlueprint{})
	DefaultBlueprint.Register(&QuestionGetBlueprint{})
}

// questionOptionsProperty is the options argument question_create and
// question_update share.
func questionOptionsProperty() SchemaProperty {
	return SchemaProperty{
		Name: "options", Type: "array",
		Description: "Answer choices, at most 10. Omit for a free-text question. Option keys must be unique on the question.",
		Items: &Schema{
			Type: "object",
			Properties: []SchemaProperty{
				{Name: "key", Type: "string", Description: "Short identifier the operator answers with: 1 to 8 characters of a-z or 0-9."},
				{Name: "label", Type: "string", Description: "One line the operator picks by, 1 to 200 characters."},
				{Name: "detail", Type: "string", Description: "Markdown shown collapsed, at most 4096 bytes: what choosing this key means."},
			},
			Required: []string{"key", "label"},
		},
	}
}

// questionIDRefusal names a blank id before it reaches the daemon, which
// answers one with the same not-found it gives a foreign id.
func questionIDRefusal(verb, id string) error {
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("%s: id is required", verb)
	}
	return nil
}

// questionContentRefusal refuses a blank title or body here rather than after
// a round trip. The daemon re-checks every cap; this only makes the refusal
// reach the model one call sooner.
func questionContentRefusal(verb, title, body string) error {
	if strings.TrimSpace(title) == "" {
		return fmt.Errorf("%s: title is required", verb)
	}
	if body == "" {
		return fmt.Errorf("%s: body is required", verb)
	}
	return nil
}

// questionRevRefusal names a revision the caller cannot have seen. The daemon
// refuses a stale one; a missing one is a malformed call, not a stale read.
func questionRevRefusal(verb, field string, rev int64) error {
	if rev < 1 {
		return fmt.Errorf("%s: %s is required and must be the revision you last saw (1 or higher)", verb, field)
	}
	return nil
}

// --- question_create ---

type QuestionCreateBlueprint struct{}

func (QuestionCreateBlueprint) Name() string        { return "question_create" }
func (QuestionCreateBlueprint) Description() string { return questionCreateDescription }
func (QuestionCreateBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "ledger", Type: "string",
				Description: "Ledger path the question belongs to, e.g. projects.rafiki.memory_v2. Omit for your own agent ledger."},
			{Name: "title", Type: "string",
				Description: "One line the operator reads in the queue, 1 to 200 characters."},
			{Name: "body", Type: "string",
				Description: "The question itself, markdown, at most 16384 bytes. Must be answerable on its own: quote the design statement, the case and the cost, not just a file path."},
			questionOptionsProperty(),
			{Name: "recommended", Type: "string",
				Description: "The key of the option you recommend. Omit when there is no clear answer."},
			{Name: "reason", Type: "string",
				Description: "Why you recommend it, at most 4096 bytes."},
			{Name: "group_id", Type: "string",
				Description: "Join an existing group of related questions, as returned by the question that started it."},
			{Name: "new_group", Type: "boolean",
				Description: "Start a round: mint a new group id for this question and pass it as group_id to the rest of the round."},
		},
		Required: []string{"title", "body"},
	}
}

func (QuestionCreateBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (QuestionCreateBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Questions == nil {
		return nil, nil
	}
	return &questionCreateTool{QuestionCreateBlueprint: QuestionCreateBlueprint{}, svc: opts.Questions}, nil
}

type questionCreateTool struct {
	QuestionCreateBlueprint
	svc QuestionService
}

func (t *questionCreateTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		Ledger      string           `json:"ledger,omitempty"`
		Title       string           `json:"title"`
		Body        string           `json:"body"`
		Options     []QuestionOption `json:"options,omitempty"`
		Recommended string           `json:"recommended,omitempty"`
		Reason      string           `json:"reason,omitempty"`
		GroupID     string           `json:"group_id,omitempty"`
		NewGroup    bool             `json:"new_group,omitempty"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("question_create: invalid input: %w", err)
	}
	if err := questionContentRefusal("question_create", params.Title, params.Body); err != nil {
		return ToolResult{}, err
	}
	if params.NewGroup && params.GroupID != "" {
		return ToolResult{}, fmt.Errorf("question_create: pass either new_group or group_id, not both")
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	view, err := t.svc.Create(ctx, QuestionCreate{
		Ledger:      params.Ledger,
		Title:       params.Title,
		Body:        params.Body,
		Options:     params.Options,
		Recommended: params.Recommended,
		Reason:      params.Reason,
		GroupID:     params.GroupID,
		NewGroup:    params.NewGroup,
	})
	if err != nil {
		return ToolResult{}, fmt.Errorf("question_create: %w", err)
	}
	return NewTextResult(renderQuestion(view)), nil
}

// --- question_update ---

type QuestionUpdateBlueprint struct{}

func (QuestionUpdateBlueprint) Name() string        { return "question_update" }
func (QuestionUpdateBlueprint) Description() string { return questionUpdateDescription }
func (QuestionUpdateBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "id", Type: "string", Description: "The question id, e.g. q_01J..."},
			{Name: "expect_rev", Type: "integer",
				Description: "The rev you last saw. A question edited since is refused rather than overwritten."},
			{Name: "title", Type: "string", Description: "The revised title, 1 to 200 characters."},
			{Name: "body", Type: "string", Description: "The revised body, at most 16384 bytes. An update rewrites the question whole, so send everything it should say."},
			questionOptionsProperty(),
			{Name: "recommended", Type: "string", Description: "The key of the option you recommend, or empty for none."},
			{Name: "reason", Type: "string", Description: "Why you recommend it, at most 4096 bytes, or empty for none."},
		},
		Required: []string{"id", "expect_rev", "title", "body"},
	}
}

func (QuestionUpdateBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (QuestionUpdateBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Questions == nil {
		return nil, nil
	}
	return &questionUpdateTool{QuestionUpdateBlueprint: QuestionUpdateBlueprint{}, svc: opts.Questions}, nil
}

type questionUpdateTool struct {
	QuestionUpdateBlueprint
	svc QuestionService
}

func (t *questionUpdateTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		ID          string           `json:"id"`
		ExpectRev   int64            `json:"expect_rev"`
		Title       string           `json:"title"`
		Body        string           `json:"body"`
		Options     []QuestionOption `json:"options,omitempty"`
		Recommended string           `json:"recommended,omitempty"`
		Reason      string           `json:"reason,omitempty"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("question_update: invalid input: %w", err)
	}
	if err := questionIDRefusal("question_update", params.ID); err != nil {
		return ToolResult{}, err
	}
	if err := questionRevRefusal("question_update", "expect_rev", params.ExpectRev); err != nil {
		return ToolResult{}, err
	}
	if err := questionContentRefusal("question_update", params.Title, params.Body); err != nil {
		return ToolResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	view, err := t.svc.Update(ctx, params.ID, params.ExpectRev, QuestionCreate{
		Title:       params.Title,
		Body:        params.Body,
		Options:     params.Options,
		Recommended: params.Recommended,
		Reason:      params.Reason,
	})
	if err != nil {
		return ToolResult{}, fmt.Errorf("question_update: %w", err)
	}
	return NewTextResult(renderQuestion(view)), nil
}

// --- question_withdraw ---

type QuestionWithdrawBlueprint struct{}

func (QuestionWithdrawBlueprint) Name() string        { return "question_withdraw" }
func (QuestionWithdrawBlueprint) Description() string { return questionWithdrawDescription }
func (QuestionWithdrawBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "id", Type: "string", Description: "The question id, e.g. q_01J..."},
			{Name: "expect_rev", Type: "integer",
				Description: "The rev you last saw. A question edited since is refused rather than withdrawn."},
		},
		Required: []string{"id", "expect_rev"},
	}
}

func (QuestionWithdrawBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (QuestionWithdrawBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Questions == nil {
		return nil, nil
	}
	return &questionWithdrawTool{QuestionWithdrawBlueprint: QuestionWithdrawBlueprint{}, svc: opts.Questions}, nil
}

type questionWithdrawTool struct {
	QuestionWithdrawBlueprint
	svc QuestionService
}

func (t *questionWithdrawTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		ID        string `json:"id"`
		ExpectRev int64  `json:"expect_rev"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("question_withdraw: invalid input: %w", err)
	}
	if err := questionIDRefusal("question_withdraw", params.ID); err != nil {
		return ToolResult{}, err
	}
	if err := questionRevRefusal("question_withdraw", "expect_rev", params.ExpectRev); err != nil {
		return ToolResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	view, err := t.svc.Withdraw(ctx, params.ID, params.ExpectRev)
	if err != nil {
		return ToolResult{}, fmt.Errorf("question_withdraw: %w", err)
	}
	return NewTextResult(renderQuestion(view)), nil
}

// --- question_reply ---

type QuestionReplyBlueprint struct{}

func (QuestionReplyBlueprint) Name() string        { return "question_reply" }
func (QuestionReplyBlueprint) Description() string { return questionReplyDescription }
func (QuestionReplyBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "id", Type: "string", Description: "The question id, e.g. q_01J..."},
			{Name: "rev", Type: "integer",
				Description: "The rev you last saw. The reply is made against it and bumps rev."},
			{Name: "text", Type: "string", Description: "The reply, markdown. At most 8192 bytes."},
		},
		Required: []string{"id", "rev", "text"},
	}
}

func (QuestionReplyBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (QuestionReplyBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Questions == nil {
		return nil, nil
	}
	return &questionReplyTool{QuestionReplyBlueprint: QuestionReplyBlueprint{}, svc: opts.Questions}, nil
}

type questionReplyTool struct {
	QuestionReplyBlueprint
	svc QuestionService
}

func (t *questionReplyTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		ID   string `json:"id"`
		Rev  int64  `json:"rev"`
		Text string `json:"text"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("question_reply: invalid input: %w", err)
	}
	if err := questionIDRefusal("question_reply", params.ID); err != nil {
		return ToolResult{}, err
	}
	if err := questionRevRefusal("question_reply", "rev", params.Rev); err != nil {
		return ToolResult{}, err
	}
	if params.Text == "" {
		return ToolResult{}, fmt.Errorf("question_reply: text is required")
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	view, err := t.svc.Reply(ctx, params.ID, params.Rev, params.Text)
	if err != nil {
		return ToolResult{}, fmt.Errorf("question_reply: %w", err)
	}
	return NewTextResult(renderQuestion(view)), nil
}

// --- question_list ---

type QuestionListBlueprint struct{}

func (QuestionListBlueprint) Name() string        { return "question_list" }
func (QuestionListBlueprint) Description() string { return questionListDescription }
func (QuestionListBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "state", Type: "string",
				Description: "open, answered, withdrawn, or all. Defaults to open.",
				Enum:        []string{"open", "answered", "withdrawn", "all"}},
			{Name: "turn", Type: "string",
				Description: "operator = waiting on the operator, asker = waiting on you. Omit for both.",
				Enum:        []string{"operator", "asker"}},
			{Name: "ledger", Type: "string", Description: "Only questions in this ledger path."},
			{Name: "group_id", Type: "string", Description: "Only questions in this round."},
			{Name: "since", Type: "string", Description: "RFC3339 time; only questions created at or after it."},
			{Name: "limit", Type: "integer", Description: "Maximum rows to return. The daemon's default and cap apply when omitted."},
		},
	}
}

func (QuestionListBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (QuestionListBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Questions == nil {
		return nil, nil
	}
	return &questionListTool{QuestionListBlueprint: QuestionListBlueprint{}, svc: opts.Questions}, nil
}

type questionListTool struct {
	QuestionListBlueprint
	svc QuestionService
}

func (t *questionListTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		State   string `json:"state,omitempty"`
		Turn    string `json:"turn,omitempty"`
		Ledger  string `json:"ledger,omitempty"`
		GroupID string `json:"group_id,omitempty"`
		Since   string `json:"since,omitempty"`
		Limit   int    `json:"limit,omitempty"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("question_list: invalid input: %w", err)
	}
	// The tool owns the queue's two defaults: no state means the open
	// questions an agent still has to act on, and "all" is the absence of a
	// filter the daemon understands.
	state := params.State
	switch state {
	case "", "open":
		state = "open"
	case "all":
		state = ""
	}
	if params.Since != "" {
		if _, err := time.Parse(time.RFC3339, params.Since); err != nil {
			return ToolResult{}, fmt.Errorf("question_list: since must be an RFC3339 time: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	views, err := t.svc.List(ctx, QuestionFilter{
		State:   state,
		Turn:    params.Turn,
		Ledger:  params.Ledger,
		GroupID: params.GroupID,
		Since:   params.Since,
		Limit:   params.Limit,
	})
	if err != nil {
		return ToolResult{}, fmt.Errorf("question_list: %w", err)
	}
	return NewTextResult(renderQuestionList(views)), nil
}

// --- question_get ---

type QuestionGetBlueprint struct{}

func (QuestionGetBlueprint) Name() string        { return "question_get" }
func (QuestionGetBlueprint) Description() string { return questionGetDescription }
func (QuestionGetBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "id", Type: "string", Description: "The question id, e.g. q_01J..."},
		},
		Required: []string{"id"},
	}
}

func (QuestionGetBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (QuestionGetBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Questions == nil {
		return nil, nil
	}
	return &questionGetTool{QuestionGetBlueprint: QuestionGetBlueprint{}, svc: opts.Questions}, nil
}

type questionGetTool struct {
	QuestionGetBlueprint
	svc QuestionService
}

func (t *questionGetTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		ID string `json:"id"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("question_get: invalid input: %w", err)
	}
	if err := questionIDRefusal("question_get", params.ID); err != nil {
		return ToolResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	view, err := t.svc.Get(ctx, params.ID)
	if err != nil {
		return ToolResult{}, fmt.Errorf("question_get: %w", err)
	}
	return NewTextResult(renderQuestion(view)), nil
}

// --- rendering ---

// renderQuestionList renders one line per question, in the daemon's order: the
// queue an agent scans before deciding what to read in full.
func renderQuestionList(views []QuestionView) string {
	if len(views) == 0 {
		return "No questions."
	}
	lines := make([]string, 0, len(views))
	for _, v := range views {
		lines = append(lines, fmt.Sprintf("%s rev %d %s %s %q", v.ID, v.Rev, v.State, v.Turn, v.Title))
	}
	return strings.Join(lines, "\n")
}

// renderQuestion renders the whole record, then the thread in seq order. It is
// the authoritative decision, so every field the answer depends on is here:
// the agent reads this instead of trusting a retelling.
func renderQuestion(v QuestionView) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s rev %d seq %d state %s turn %s\n", v.ID, v.Rev, v.Seq, v.State, v.Turn)
	fmt.Fprintf(&b, "ledger: %s\n", v.Ledger)
	if v.GroupID != "" {
		fmt.Fprintf(&b, "group: %s\n", v.GroupID)
	}
	fmt.Fprintf(&b, "title: %s\n", v.Title)
	if len(v.Options) > 0 {
		b.WriteString("options:\n")
		for _, o := range v.Options {
			fmt.Fprintf(&b, "  %s %s\n", o.Key, o.Label)
			if o.Detail != "" {
				writeIndented(&b, o.Detail, "    ")
			}
		}
	}
	if v.Recommended != "" {
		fmt.Fprintf(&b, "recommended: %s\n", v.Recommended)
	}
	if v.Reason != "" {
		fmt.Fprintf(&b, "reason: %s\n", v.Reason)
	}
	if v.AnswerKey != "" {
		fmt.Fprintf(&b, "answer_key: %s\n", v.AnswerKey)
	}
	if v.AnswerText != "" {
		b.WriteString("answer_text:\n")
		writeIndented(&b, v.AnswerText, "  ")
	}
	if v.AnsweredRev != nil {
		fmt.Fprintf(&b, "answered_rev: %d\n", *v.AnsweredRev)
	}
	if v.AskerClosed {
		b.WriteString("asker_closed: true\n")
	}
	b.WriteString("body:\n")
	writeIndented(&b, v.Body, "  ")
	b.WriteString("thread:\n")
	events := append([]QuestionEvent(nil), v.Events...)
	sort.SliceStable(events, func(i, j int) bool { return events[i].Seq < events[j].Seq })
	for _, e := range events {
		fmt.Fprintf(&b, "  %d %s %s %s rev %d %s\n", e.Seq, e.AuthorKind, eventAuthor(e), e.Kind, e.Rev, eventTime(e))
		if e.Text != "" {
			writeIndented(&b, e.Text, "    ")
		}
	}
	return strings.TrimRight(b.String(), "\n")
}

// eventAuthor renders an event's author (a user id for the operator, a child id
// for the asker), or a dash when the record carries none, so a thread line
// keeps its shape.
func eventAuthor(e QuestionEvent) string {
	if e.Author == "" {
		return "-"
	}
	return e.Author
}

// eventTime renders an event's time, or a dash when the record carries none.
func eventTime(e QuestionEvent) string {
	if e.Time.IsZero() {
		return "-"
	}
	return e.Time.UTC().Format(time.RFC3339)
}

// writeIndented writes text under prefix, one line each, dropping the trailing
// newline a body or reply often ends with.
func writeIndented(b *strings.Builder, text, prefix string) {
	for _, line := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		b.WriteString(prefix)
		b.WriteString(line)
		b.WriteString("\n")
	}
}
