// SPDX-License-Identifier: Apache-2.0

// Package questions defines operator questions: a record the operator opens,
// never a retelling.
//
// A question is one row with its latest text, the state it is in and the answer
// if any, plus an append-only thread of events. Clients always show the record,
// so an answer binds to the revision the operator selected it on and an edit
// can never be confused with a reply. Turn -- whose move it is -- is derived
// from the thread by seq, never by timestamp.
//
// The package is stdlib plus pkg/inject on purpose: the pgx-free client, the
// TUI and the daemon all import it, and the store that talks to Postgres lives
// in pkg/questionsdb.
package questions

import (
	"time"
)

// State is a question's lifecycle state. Open is the only non-final one:
// answered and withdrawn are final, and only an open question can be edited,
// answered or withdrawn.
type State string

const (
	StateOpen      State = "open"
	StateAnswered  State = "answered"
	StateWithdrawn State = "withdrawn"
)

// Final reports whether s is an end state a question cannot leave.
func (s State) Final() bool { return s == StateAnswered || s == StateWithdrawn }

// Valid reports whether s is a recognised state.
func (s State) Valid() bool {
	switch s {
	case StateOpen, StateAnswered, StateWithdrawn:
		return true
	}
	return false
}

// Turn is whose move it is, and it is meaningful only while the question is
// open: Operator means the question waits on the operator, Asker means it waits
// on the agent that asked. A final question reads TurnOperator because it is
// nobody's move, which is why turn alone is not a waiting signal. Ask
// [Question.AwaitingOperator] instead.
type Turn string

const (
	TurnOperator Turn = "operator"
	TurnAsker    Turn = "asker"
)

// Valid reports whether t is a recognised turn.
func (t Turn) Valid() bool { return t == TurnOperator || t == TurnAsker }

// AuthorKind names who wrote a thread entry: a named user, or the child that
// asked.
type AuthorKind string

const (
	AuthorOperator AuthorKind = "operator"
	AuthorAsker    AuthorKind = "asker"
)

// Valid reports whether k is a recognised author kind.
func (k AuthorKind) Valid() bool { return k == AuthorOperator || k == AuthorAsker }

// EventKind names what a thread entry is. Every mutation of a question is one
// of these, written in the transaction that changed the question.
type EventKind string

const (
	// EventCreate is the question's first entry, seq 1, written by the asker.
	EventCreate EventKind = "create"
	// EventReply is a thread entry. An asker's reply bumps the revision; an
	// operator's is delivered.
	EventReply EventKind = "reply"
	// EventEdit replaces an open question's content and bumps the revision.
	EventEdit EventKind = "edit"
	// EventAnswer is the operator's final decision.
	EventAnswer EventKind = "answer"
	// EventWithdraw closes a question without an answer.
	EventWithdraw EventKind = "withdraw"
)

// Option is one answer a question offers. Detail is markdown shown collapsed;
// empty Options on a question means free text.
type Option struct {
	Key    string `json:"key"`
	Label  string `json:"label"`
	Detail string `json:"detail,omitempty"`
}

// Event is one entry in a question's thread: the create, every edit, reply,
// answer and withdrawal.
//
// Rev is the revision the action was taken against, which for an edit is the
// revision it replaced; an answer's Rev is the revision the operator answered
// on, the same value the record keeps in AnsweredRev.
type Event struct {
	Seq        int64
	AuthorKind AuthorKind
	Author     string
	Kind       EventKind
	Rev        int64
	Text       string
	CreatedAt  time.Time
}

// Question is one question as it stands: the record clients show.
//
// DeliveredSeq is the highest operator event seq the asker has been given. A
// question whose DeliveredSeq is below the seq of its newest operator event has
// something waiting for the asker; see pkg/questionsdb's CatchUp.
//
// Events is the thread in seq order. Every read and write in pkg/questionsdb
// returns it populated, so a caller publishing a change never has to read the
// record twice.
type Question struct {
	ID           string
	Owner        string
	Ledger       string
	GroupID      string
	AskedBy      string
	AskedByName  string
	Title        string
	Body         string
	Options      []Option
	Recommended  string
	Reason       string
	Rev          int64
	Seq          int64
	DeliveredSeq int64
	State        State
	AnswerKey    string
	AnswerText   string
	// AnsweredRev and AnsweredAt are nil until the question is answered. They
	// are pointers rather than zero values because a revision of 0 is not a
	// revision, and the answer time is a fact about the record, not an epoch.
	AnsweredRev *int64
	AnsweredAt  *time.Time
	AnsweredBy  string
	CreatedAt   time.Time
	UpdatedAt   time.Time
	Turn        Turn
	Events      []Event
}

// Open reports whether the question can still be edited, answered or
// withdrawn.
func (q Question) Open() bool { return q.State == StateOpen }

// AwaitingOperator reports whether the question is the operator's to answer. It
// is the ONE waiting predicate, and the one a queue, a badge or an
// accept-the-round check reads: Turn alone is not a waiting signal, because a
// final question still reads TurnOperator (see Turn).
func (q Question) AwaitingOperator() bool {
	return q.State == StateOpen && q.Turn == TurnOperator
}

// Option returns the option with key, if the question offers one.
func (q Question) Option(key string) (Option, bool) {
	for _, o := range q.Options {
		if o.Key == key {
			return o, true
		}
	}
	return Option{}, false
}

// Actor is who is acting on a question: a named user (AuthorOperator, whose ID
// is the user id) or the asking child (AuthorAsker, whose ID is the child id).
type Actor struct {
	Kind AuthorKind
	ID   string
}

// CreateInput is a new question's content. Ledger is the ledger path; the store
// defaults an empty Ledger the way task_add defaults, to the asker's own child
// ledger. NewGroup mints a group id; GroupID joins an existing one, which must
// belong to the same owner, ledger and asker.
type CreateInput struct {
	Ledger      string
	Title       string
	Body        string
	Options     []Option
	Recommended string
	Reason      string
	GroupID     string
	NewGroup    bool
}

// UpdateInput replaces an open question's content. Every field is required
// except Recommended and Reason: an update is the question rewritten, not a
// patch.
type UpdateInput struct {
	Title       string
	Body        string
	Options     []Option
	Recommended string
	Reason      string
}

// GroupItem names one question in an AnswerGroup call, at the revision the
// caller saw.
type GroupItem struct {
	ID  string
	Rev int64
}

// ListFilter selects questions. A zero field does not filter. State and Turn
// are refused when set to an unrecognised value.
//
// Since keeps questions created at or after that time. PageToken is a value a
// previous call returned; Limit is the page size, defaulted and capped by the
// store.
type ListFilter struct {
	State     State
	Turn      Turn
	Ledger    string
	GroupID   string
	AskedBy   string
	Since     time.Time
	PageToken string
	Limit     int
}
