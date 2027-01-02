// SPDX-License-Identifier: Apache-2.0

// Package tui is the rafiki cockpit: a tree rail beside one child's
// conversation, over the Connect control plane.
//
// State lives in three pure subpackages -- session (one conversation), rail
// (the tree, activity and attention) and streams (subscription lifetimes).
// This package is the bubbletea shell over them: layout, keys and rendering.
// See docs/plans/2026-08-30-rafiki-tui-c1b-design.md.
package tui

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"charm.land/bubbles/v2/key"
	"charm.land/bubbles/v2/textarea"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	uv "github.com/charmbracelet/ultraviolet"
	"github.com/charmbracelet/x/ansi"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/clientstate"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/quotafmt"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/slashcmd"
	"go.graveland.dev/rafiki/pkg/tui/rail"
	"go.graveland.dev/rafiki/pkg/tui/session"
	"go.graveland.dev/rafiki/pkg/tui/streams"
)

// noticeWindow is how long an informational notice replaces the status line.
const noticeWindow = 6 * time.Second

// alertWindow is how long a failure stays on screen.
const alertWindow = 30 * time.Second

// A paste is folded into a token once it passes EITHER bound.
//
// Lines alone was not enough: a minified file, a long URL or one wide log line
// is a SINGLE line of many thousands of characters, and it went straight into
// the box — pinning the input at its ten-row cap where it stops showing the
// end of what you typed, which is what folding exists to prevent. The
// character bound sits near what the box can show at that cap, so the rule is
// roughly "more than fits on screen".
const (
	pasteLineThreshold = 6
	pasteCharThreshold = 800
)

// imageExts are the extensions recognised as an attachable image. A closed
// list, not a sniff: this decides whether an ordinary pasted string is treated
// as a file reference at all, and a false positive turns a path-shaped message
// into a failed file read.
var imageExts = map[string]string{
	".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
	".gif": "image/gif", ".webp": "image/webp",
}

// maxAttachmentBytes bounds what a paste can stage. The daemon resizes images
// on ingest (pkg/imagefit, called from connectapi's contentFromBlocks), so this
// is no longer Anthropic's 5MB image limit; it bounds the upload and the
// daemon's decode, and a 6K Retina screenshot PNG is around 20MB.
const maxAttachmentBytes = 32 << 20

// stagedAttachment is an image staged for the next prompt.
type stagedAttachment struct {
	token     string
	notice    string
	mediaType string
	data      []byte
}

// attachIfImagePath reads content as a path to an image and stages it.
//
// It reports false for anything that is not a single line naming a readable
// image file, so ordinary text is untouched. Every rejection after that point
// is reported rather than silent: someone who drags a file and sees their path
// turn into plain text has no idea why.
func (c *Cockpit) attachIfImagePath(content string) (stagedAttachment, bool) {
	line := strings.TrimSpace(content)
	// Terminals quote a dragged path when it contains spaces.
	line = strings.Trim(line, "'\"")
	if line == "" || strings.Contains(line, "\n") {
		return stagedAttachment{}, false
	}
	media, ok := imageExts[strings.ToLower(filepath.Ext(line))]
	if !ok {
		return stagedAttachment{}, false
	}
	if strings.HasPrefix(line, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			line = filepath.Join(home, line[2:])
		}
	}
	info, err := os.Stat(line)
	if err != nil || info.IsDir() {
		return stagedAttachment{}, false
	}
	if info.Size() > maxAttachmentBytes {
		c.setNotice("image is " + humanBytes(info.Size()) + "; the limit is " +
			humanBytes(maxAttachmentBytes))
		return stagedAttachment{}, true
	}
	data, err := os.ReadFile(line)
	if err != nil {
		c.setNotice("could not read " + filepath.Base(line) + ": " + err.Error())
		return stagedAttachment{}, true
	}
	name := filepath.Base(line)
	return stagedAttachment{
		token:     "[" + name + "]",
		notice:    "attached " + name + " (" + humanBytes(int64(len(data))) + ")",
		mediaType: media,
		data:      data,
	}, true
}

func humanBytes(n int64) string {
	switch {
	case n >= 1<<20:
		return strconv.FormatFloat(float64(n)/(1<<20), 'f', 1, 64) + " MB"
	case n >= 1<<10:
		return strconv.FormatFloat(float64(n)/(1<<10), 'f', 1, 64) + " KB"
	default:
		return itoa(n) + " B"
	}
}

// pastedText is one folded paste, held until the prompt is sent.
type pastedText struct {
	token string
	text  string
}

// The input box grows with its content between these bounds.
const (
	minInputHeight = 1
	maxInputHeight = 10
)

// The rail sizes to its content between these bounds -- see railWidthFor for
// why content and not the window. railMin is the old fixed width, which is
// still the floor; railMaxPct stops one long name eating the transcript.
const (
	railMin    = 22
	railMaxPct = 40
)

// maxSessions bounds retained transcripts. An evicted session falls back to a
// full replay on next focus, which is exactly what `attach` did before the
// cockpit -- the eviction path is the already-shipped path, not a new one.
const maxSessions = 12

// previewDebounce is how long the rail cursor must rest on a child before the
// cockpit acts on it: fetching the transcript it has no copy of, and moving
// the focus subscription to it. GetHistory is one unpaginated query over the
// WHOLE conversation -- the most expensive RPC this client issues -- and a
// subscription move is churn, so a held arrow key must fire neither per row it
// passes. Ticks queue one per keystroke and each carries the selection counter
// it was armed under, so only the tick matching the final rest acts.
const previewDebounce = 150 * time.Millisecond

// ── Messages ────────────────────────────────────────────────────────────────

// eventMsg carries one Update cycle's worth of events -- usually one, but
// waitForEvent drains whatever else is already queued so a burst (a full
// event-log replay, or any other high-volume moment) collapses into ONE
// Update/View cycle instead of one per event. See waitForEvent's doc.
type eventMsg struct{ evs []*rafikiv1.Event }

// railEventMsg is eventMsg for the RAIL stream. It updates the rail and
// nothing else — see applyRailEvent for why the session must never be fed
// from this side. waitForRailEvent is its only producer; before that existed
// the Update case below was dead code — no error, no failing test, just rail
// events misrouted into eventMsg's handler, which re-arms only the focus
// waiter.
type railEventMsg struct{ evs []*rafikiv1.Event }
type eventFeedClosedMsg struct{ rail bool }
type tickMsg time.Time

// quotaTickMsg drives the periodic quota poll, separate from tickMsg's 250ms
// animation cadence -- this data changes slowly and a poll is a network round
// trip, not a local frame counter increment.
type quotaTickMsg time.Time

// quotaMsg carries a poll result. resp is nil on any error (unreachable
// daemon, older daemon with no such RPC, NotFound because this user has
// never made a passthrough call) -- every one of those cases means "show
// nothing", so the error itself is not worth threading further.
type quotaMsg struct {
	resp *rafikiv1.GetRateLimitStatusResponse
}

type seedMsg struct {
	children []*rafikiv1.ChildSummary
	err      error
	// membershipOnly marks a reply applied with rail.Reconcile: the periodic
	// poll's, or the one a child_closed event asked for. It reconciles who
	// exists and never rewrites a row's status, because its snapshot is older
	// than any event that landed while the RPC was out.
	membershipOnly bool
}

// seedRetryMsg fires when a failed seed's backoff timer expires. It carries the
// MODE of the attempt that failed, so a failed reconcile retries as a reconcile
// and keeps its "never rewrite status" promise instead of silently escalating to
// a status-refreshing full seed. Escalation is not needed to stay correct: the
// retry issues a FRESH ListChildren, so its snapshot is as new as any full
// seed's. A gap request arriving during the backoff still wins -- maybeReseed
// dispatches a full seed and this pending retry defers to it.
type seedRetryMsg struct {
	membershipOnly bool
}

// sendFailedMsg carries enough of the attempt to retry it: the input pane is
// already cleared by the time a send fails, so without the draft here a refused
// message would be gone.
type sendFailedMsg struct {
	err     error
	childID string
	// mode is the mode actually sent — the key's mode, or PROMPT when a slash
	// command overrode a steer — so a retry is the same request.
	mode   rafikiv1.SendMode
	text   string
	images []stagedAttachment
	// attempt names the local optimistic send this failure retires. Removing it
	// by text would take another send that happens to say the same thing with
	// it.
	attempt uint64
}

// sendAcceptedMsg carries the inbox row id a successful Send RPC returned, and
// the local attempt it belongs to. That id is the ONLY handle a delivery
// receipt names, so a row that never receives one can never be acknowledged.
type sendAcceptedMsg struct {
	childID string
	attempt uint64
	inboxID string
}

// previewTickMsg fires previewDebounce after the rail cursor landed on a row
// whose transcript the pane is not already live on. Several can be pending at
// once -- one per keystroke -- and that is fine: each acts only if the cursor
// is still where it was when the tick was armed (seq), so a sweep costs one
// fetch-or-swap at the final rest, not one per row.
type previewTickMsg struct {
	// seq is the selection counter the tick was armed under. A newer arrow
	// bumped it; a stale tick must do nothing.
	seq int
}

// searchTickMsg fires searchDebounce after a query, sort or state change. It
// carries the gen AND the request the change returned: a gen that no longer
// matches means a newer change superseded this one, and its own tick owns the
// request, so the stale one is ignored whole.
type searchTickMsg struct {
	gen int
	req searchPage
}

// searchPreviewTickMsg fires previewDebounce after the search cursor landed
// on a row, so a held arrow key over the search rail costs one
// conversation-keyed GetHistory, not one per row.
type searchPreviewTickMsg struct {
	seq int
}

// searchPageMsg is one ListConversations response or failure, carrying the
// gen it was issued under so applyPage can drop a stale page whole.
type searchPageMsg struct {
	gen    int
	parent string
	resp   *rafikiv1.ListConversationsResponse
	err    error
}

// searchHistoryMsg is one conversation-keyed GetHistory for the row the
// search cursor rests on. Its events carry no child identity, which is what
// lets them apply into a session keyed by the conversation.
type searchHistoryMsg struct {
	convID string
	events []*rafikiv1.Event
	err    error
}

type tasksLoadedMsg struct {
	childID string
	rows    []*rafikiv1.TaskRow
}

// historyMsg carries one child's persisted conversation, plus the event-log
// ordinal that was current when the fetch was ISSUED -- the stream that then
// opens resumes from that, so anything logged during the fetch still arrives.
type historyMsg struct {
	childID string
	events  []*rafikiv1.Event
	after   int32
	err     error
}

// ── Options ─────────────────────────────────────────────────────────────────

// Options configures the cockpit.
type Options struct {
	HTTPClient *http.Client
	BaseURL    string
	// ChildID is the initially focused child. Empty opens rail-first, with
	// nothing focused -- which is what a bare `rafiki attach` does.
	ChildID string
	// Subject is the rail subscription's scope. Nil means `all`.
	Subject *rafikiv1.EventSubject
	// OpenCreate opens straight into the create form, for `rafiki create` with
	// nothing to go on. CreateDefaults prefills it -- with exactly what a bare
	// create would have spawned, so the default case costs one ⏎ and shows
	// what it is about to do rather than replacing it with a questionnaire.
	OpenCreate     bool
	CreateDefaults SpawnDefaults
	// ProfileMCPServers is the PROFILE's declared MCP server set, carried by
	// every spawn form the cockpit opens on its own (`n`, fork, switch and
	// search fork). It is separate from CreateDefaults.MCPServers, which is the
	// initial create form's preset-aware set: a preset that states a server
	// set leaves CreateDefaults.MCPServers nil so the daemon applies the
	// preset, and the later forms -- which carry no preset -- must still honor
	// the profile rather than fall back to every server.
	ProfileMCPServers *[]string
	// ExecutorSelector rides on every spawn this cockpit issues, for its whole
	// lifetime -- not just the first. It carries either the LOCAL SESSION
	// EXECUTOR's selector (runCreateForm stands one up for fundi-only forms)
	// or the caller's own --executor-selector declaration. Which of the two it
	// is decides which kinds it may pin -- see
	// Options.ExecutorSelectorFromFlag and buildSpawnRequest. The executor
	// form field is the per-spawn explicit choice (an ExecutorRef) and is
	// separate from this.
	ExecutorSelector string
	// ExecutorSelectorFromFlag marks ExecutorSelector as the caller's own
	// --executor-selector declaration rather than the local session
	// executor's selector. The distinction decides WHICH KINDS the selector
	// applies to: a declared policy applies to every kind (the flag branch of
	// `rafiki create` honors it for launch-required kinds, and the form path
	// must not silently drop it), while a session executor's selector applies
	// to fundi only -- it can never serve a kind that must be LAUNCHED, and
	// pinning one to this machine would reproduce exactly the bug
	// docs/plans/2026-09-06-executor-selection-design.md §1 exists to fix.
	ExecutorSelectorFromFlag bool
	// ProfileName scopes every clientstate read/write this cockpit does for
	// ModelView and LastModel -- two daemons need not share a model catalog,
	// so a remembered choice from one profile is a wrong answer for another.
	// Currency is unaffected: it stays global regardless of profile.
	ProfileName string
	// ShowProfileBadge names ProfileName in the footer. Decided by the caller,
	// not here: this package must not read the client's profile manifest to
	// count how many are configured (the same "2+ profiles" threshold
	// cmd/rafiki's profileIndicator applies to table output) -- it only knows
	// what it is told.
	ShowProfileBadge bool
	// LastSecrets reads the secret set the last spawn on this profile sent, and
	// whether one was recorded at all: a recorded EMPTY set means "none" and a
	// missing one means "nothing to remember". It is a function because client
	// state belongs to the caller and the spawn form must not learn how it is
	// stored; nil means nothing is remembered, and the row stays blank.
	LastSecrets func() ([]string, bool)
	// Images is how the transcript draws image attachments: "auto" (detect
	// Kitty graphics support), "kitty" (force) or "off"; "" means auto. See
	// `rafiki attach --images`.
	Images string
}

// SpawnDefaults prefills the create form. Empty fields keep the form's own
// defaults; cwd falls back to the client's working directory.
type SpawnDefaults struct {
	Name string
	Kind string
	// Model is a plain prefill; leave it EMPTY when Preset is set — the
	// daemon resolves the preset's model.
	Model    string
	Executor string
	Cwd      string
	// MaxCost is a declared budget (USD), shown in the profile's display
	// currency. Nil means "the caller declared nothing", which is NOT the same
	// as unlimited: the remembered budget still applies. A declared one always
	// wins, like every other declared field here.
	MaxCost *float64
	// Preset is sent with every spawn issued from the form and resolved
	// daemon-side via Controller.Spawn.
	Preset string
	// WorkspaceTools is a DECLARED workspace tools mode ("native" or "rafiki")
	// that prefills the claude-only workspace tools row. Empty leaves the row on
	// its own default, which sends "" — the same value an absent
	// `--workspace-tools` sends — and lets the daemon choose the mode this
	// machine can actually serve.
	WorkspaceTools string
	// Secrets is a DECLARED secret set, shown in the secrets row. Nil means the
	// caller declared nothing, so the remembered set still applies; a non-nil
	// empty slice is a declared NONE, which the row shows as "none" because a
	// blank row means ABSENT (the daemon's own default).
	Secrets *[]string
	// MCPServers is the DECLARED MCP server set that prefills the initial
	// create form (the request's resolved value: the flag's, else the profile's,
	// else absent when the preset states one). The form has no row for it, so
	// the value rides the spawn unchanged; nil is ABSENT (the daemon's default,
	// all), and a non-nil empty slice is the explicit empty set (none). The
	// forms opened after it take Options.ProfileMCPServers instead.
	MCPServers *[]string
	// ClaudeMCPServers and ClaudeTools are DECLARED lists for Claude Code's
	// own tools (`-i --claude-mcp-servers`, `-i --claude-tools`) that prefill
	// the Claude's-own-tools row's choice. Nil means the caller declared
	// nothing, so the daemon's choice stands; a non-nil empty slice is a
	// declared none.
	ClaudeMCPServers *[]string
	ClaudeTools      *[]string
}

// ── Model ───────────────────────────────────────────────────────────────────

// Cockpit is the bubbletea model.
type Cockpit struct {
	cfg     streams.Config
	client  rafikiv1connect.ControlClient
	subject *rafikiv1.EventSubject

	rail     *rail.Rail
	sessions map[string]*session.Session
	lru      []string // least-recently-focused first

	panes map[string]*paneState
	ta    textarea.Model
	keys  keyMap

	railCh    chan *rafikiv1.Event
	focusCh   chan *rafikiv1.Event
	stopRail  func()
	stopFocus func()

	width, height int
	ready         bool
	quitting      bool
	status        string
	// optimistic is the sends this client has issued and not yet seen acknowledged,
	// per child, plus receipts that beat their Send responses.
	// They are drawn as an OVERLAY at the foot of the transcript -- a grey ghost
	// until acknowledged, then removed -- and never folded
	// into session.Blocks, which is canonical stored state. See optimistic.go.
	optimistic optimisticLedger
	showHelp   bool
	helpTop    int
	railHidden bool
	// detail is the ^O level of detail. expandArgs and expandInjected are
	// derived from it by cycleDetail and are what the renderer reads.
	// Injected messages are always drawn; the level only decides how many
	// rows (see renderer.expandInjected). A VIEW flag only: the blocks stay in
	// the session, so a level change applies to history already fetched, with
	// no refetch.
	detail         detailLevel
	expandArgs     bool
	expandInjected bool
	// timeMode is the ^T density of timing in the transcript: periodic dividers
	// and turn durations (the default), a stamp on every message, or none.
	timeMode timeMode
	// railPeek records that an explicit request revealed a rail the default look
	// hides — ⇥ onto a hidden rail, or ^R below two rows — so committing or
	// cancelling puts it back. Picking an agent is a round trip, not a mode
	// change: you wanted a different conversation, not a permanently wider
	// piece of furniture.
	railPeek bool
	// tasks holds the focused child's ledger, keyed by child id so a hop back
	// shows the last known list rather than an empty box while the refetch is
	// in flight.
	tasks map[string][]*rafikiv1.TaskRow
	// taskRefresh says the event just processed was a tasks_changed for the
	// focused child, so the next Update should issue one fetch. applyEvent is
	// a void fold, so the request rides out to the caller instead of a tea.Cmd
	// being minted mid-fold.
	taskRefresh bool
	// pastes holds folded pastes in insertion order, keyed by the token
	// standing in for each. Cleared on send: the tokens leave with the text.
	pastes []pastedText
	// attachments are non-text payloads staged for the next prompt. Same
	// lifetime as pastes and cleared with them: a token you deleted took its
	// payload with it.
	attachments []stagedAttachment
	// quota is the last polled Anthropic subscription rate-limit snapshot, or
	// nil before the first poll returns (or on a daemon too old to serve the
	// RPC, or when this user has no passthrough usage). quotaReadout() gates
	// display on staleness too -- absence and staleness are the same "don't
	// show a possibly-wrong number" decision, just two different reasons.
	quota *rafikiv1.GetRateLimitStatusResponse
	// notice is a transient line shown instead of status, for things the user
	// needs to see once (the quit confirmation) rather than a standing state.
	notice      string
	noticeUntil time.Time
	// noticeAlert marks the notice as a failure: drawn in the error colour and
	// held for alertWindow instead of noticeWindow.
	noticeAlert bool
	// frame is the animation tick for the rail and transcript spinners,
	// advanced once per tickMsg (250ms). It free-runs regardless of whether
	// anything is actually working -- AnimatedGlyph and the transcript tail
	// indicator only read it for rows that are -- so it never needs resetting.
	frame int
	// focus is the pane taking un-global keys. Zero value focusInput is
	// correct: a session starts ready to type.
	focus focusPane
	// selected is the rail CURSOR, distinct from the focused child. Browsing
	// moves the pane, not the typed-to agent: the focus subscription follows
	// the VIEWED child (see previewSettle), debounced, and hop on ⏎ is what
	// hands the keys to the input.
	selected string
	// selectedSeq counts rail-cursor moves. previewTickMsg carries the value
	// it was armed under; a tick whose seq is stale means the cursor moved on
	// and a newer tick owns the action. A counter, not a timestamp: "the
	// cursor rested" must not depend on the tick firing at 150.0ms exactly.
	selectedSeq int
	// collapsed holds the rail rows whose descendants are hidden. Session
	// state only: a launch folds every top-level row (foldTopLevel). railTop is the first rail row
	// drawn when the tree is taller than the pane (see railWindow).
	collapsed map[string]bool
	railTop   int
	// The memory browser covers both panes without changing their focus.
	tree        *treeBrowser
	memoryMove  memoryTreeMoveReceipt
	treePrompt  *treePrompt
	treeAsk     *treeAsk
	treeRelease *rafikiv1.TaskRow
	treeDraft   treeDraftState
	treeBusy    bool

	// questions is the ^Q overlay, nil while it is closed. questionView is the
	// WatchQuestions feed's held state and lives as long as the cockpit: the
	// status line counts open operator-turn questions with the overlay shut,
	// and closing it must never cost the count.
	questions    *questionsOverlay
	questionView questionsView

	// search is the conversation-search model (searchrail.go), and searchOpen
	// says the rail column is showing it instead of the agent list. The agent
	// rail's own state (cursor, folds, scroll) is never touched while search
	// is open, which is what makes leaving search restore it exactly.
	search     *searchRail
	searchOpen bool
	// searchFrom is the focus pane search mode was entered from, restored on
	// the way out.
	searchFrom focusPane
	// searchReading is search's second stop: ⏎ on a row with no agent to
	// switch to hands the keys to that conversation's transcript, so the scroll
	// keys move through it as they do from the input pane. Focus stays
	// focusRail -- the rail column is still what is drawn -- and esc gives the
	// keys back to the search list.
	searchReading bool
	// searchTyping is search's query-edit mode. While it is set every printable
	// key extends the query, so a row verb on a plain letter (`f`) could never
	// be typed; while it is clear those keys are the row verbs and `/` returns
	// to editing. Opening search starts outside editing, so `f` forks the row
	// under the cursor straight away and `/` is what starts a query.
	searchTyping bool
	// searchConv is the conversation the search cursor rests on and searchSeq
	// counts its changes: the debounced transcript fetch is armed under a seq
	// and a stale one is ignored, exactly like the agent rail's preview.
	// searchTop is the first search row drawn when the list is taller than the
	// pane. searchHistInFlight marks a conversation-keyed GetHistory already
	// running: ApplyHistory bypasses the ordinal cursor, so two responses for
	// one conversation would render every block twice.
	searchConv         string
	searchSeq          int
	searchTop          int
	searchHistInFlight map[string]bool
	// historyInFlight marks a GetHistory already running, per child. History is
	// not deduplicated -- ApplyHistory deliberately bypasses the ordinal cursor
	// because the two ordinal spaces are unrelated -- so two responses for one
	// child would append every block twice. The set lives where fetches are
	// issued; historyMsg clears it on arrival.
	historyInFlight map[string]bool
	// focusChild names the child that owns the focus subscription -- the fact
	// c.stopFocus encodes, but readable. It follows the VIEWED child: browsing
	// moves it (debounced), ⏎ and esc move it back. ONE slot, owned by
	// startFocus.
	focusChild string
	// reseeding is REQUESTED by applyEvent when it sees traffic from a child it
	// does not know; reseedInFlight says one ListChildren is already running.
	// Both are needed: without the second, every event arriving during the RPC
	// queues another one, and the cockpit self-amplifies against a daemon that
	// is already slow -- which is the exact condition the self-heal exists for.
	// seedAttempt counts consecutive ListChildren failures so the retry backs
	// off on the same capped schedule as the stream layer, and resets on any
	// success.
	reseeding      bool
	reseedInFlight bool
	seedAttempt    int
	// membershipChanged is requested by a child_closed event: the daemon's
	// store shrank, so the rail must be reconciled from ListChildren. It is
	// separate from reseeding because a close is not a GAP -- nothing was
	// missed -- and the reconcile therefore must not rewrite a row's status
	// from a snapshot that may be older than the events already folded (see
	// rail.Reconcile). The rail is not patched from the event itself: a close
	// cascades, one event per child, and membership has one authority.
	membershipChanged bool

	// form is the open create modal, nil when none. A modal owns every key
	// while it is up, so this is checked before the global bindings.
	form         *spawnForm
	budgetForm   *budgetForm
	settingsForm *settingsForm
	renameForm   *renameForm
	tagForm      *tagForm
	// secrets is the open secret-definitions pane, nil when none. It is a
	// full-screen modal like the memory browser: it owns every key and draws
	// its own screen, because a definitions list beside a transcript is a list
	// of daemon-wide records that belongs to no agent.
	secrets *secretsPane
	// presets is the open presets pane, nil when none. The same kind of modal
	// as the secrets pane for the same reason: presets are owner-wide records
	// that belong to no one agent.
	presets *presetsPane
	// context is the open context breakdown pane, nil when none. It is a
	// full-screen modal like the secrets pane and owns every key while up.
	context *contextPane
	// claudeTools is the open claude tool checklist modal, nil when none. It
	// stacks over the settings form or the context pane and owns every key.
	claudeTools *claudeToolsPane
	// agentTools is the open rafiki agent tool checklist modal, nil when none.
	// It stacks over the settings form and owns every key.
	agentTools *agentToolsPane
	// secretDefs is the last ListSecretDefinitions answer, kept for the spawn
	// form's tab completion whether or not the pane is open; secretDefsErr is
	// why a listing failed, shown by the pane and never by the form.
	secretDefs    []*rafikiv1.SecretDefinition
	secretDefsErr string
	// lastSecrets is Options.LastSecrets, stored so seedRemembered can read the
	// remembered set without the form holding the accessor itself.
	lastSecrets func() ([]string, bool)
	// profileMCPServers is Options.ProfileMCPServers: the profile's declared
	// server set, carried unchanged by every spawn form the cockpit opens on
	// its own. The constructor's create form is then prefilled with
	// CreateDefaults.MCPServers, which is preset-aware and may replace it.
	profileMCPServers *[]string
	// picker is the full model browser opened from the form's model row, nil
	// when none. It stacks ON TOP of the form -- esc returns to the form
	// rather than dismissing both, because the other fields are still half
	// filled in.
	picker *modelPicker
	// execPicker mirrors picker for the executor field: the full browser
	// opened from the form's executor row (^O), or auto-opened when a
	// submit would leave the daemon to guess between several eligible
	// executors. Same stacking rule: esc returns to the form.
	execPicker *executorPicker
	// models caches the daemon's answer per KIND, so the form's typeahead
	// filters locally on every keystroke instead of asking per character, and
	// so the full picker opens instantly rather than re-fetching what the
	// typeahead already has. Kind is the key because the two kinds have
	// genuinely different model universes.
	models     map[string][]*rafikiv1.ModelRow
	modelsErr  map[string]string
	modelsBusy map[string]bool
	// executors caches ListExecutors' answer per kind, same reasoning as
	// models: the typeahead-equivalent consumer here is the pre-submit
	// ambiguity check, which must never spend a round trip on the common path.
	executors     map[string][]*rafikiv1.ExecutorRow
	executorsErr  map[string]string
	executorsBusy map[string]bool
	// query is the open filter+sort band, nil when none. It sits OVER the
	// picker or the form rather than replacing them, so every keystroke
	// re-sorts the rows still visible above it.
	query *queryDialog
	// modelView is the shared sort and vision filter. On the cockpit rather
	// than either view: the typeahead and the full browser are two windows
	// onto one question, and sorting in one must hold in the other.
	modelView modelView
	// confirmAsk is the pending yes/no question raised by `x` and by quit, nil
	// when none. It owns the next key like endAsk and stays drawn until answered.
	confirmAsk *confirmAsk
	// endAsk is the pending "include subagents?" question, nil when none.
	endAsk *endAsk
	// resumeAsk is the pending "resume and send?" question after a message
	// was refused because its target had exited, nil when none.
	resumeAsk *resumeAsk
	// compactAsk is the pending "compact before forking?" question a fork
	// poses when the borrowed history no longer fits the destination model,
	// nil when none. It is raised BY the create form, so it outranks the form
	// in handleKey rather than following it.
	compactAsk *compactAsk
	// questionsAsk is the "this switch closes a child with open questions"
	// warning, raised by the create form and answered like compactAsk. Nil
	// when none.
	questionsAsk *questionsSwitchAsk

	// currency is the display conversion loaded once at construction, the
	// same way modelView is -- a `rafiki config set` takes effect on the
	// next cockpit start, not live.
	currency *clientstate.Currency

	// executorSelector rides on every spawn issued via the create form. See
	// Options.ExecutorSelector and Options.ExecutorSelectorFromFlag.
	executorSelector string
	// executorSelectorFromFlag records that executorSelector is the caller's
	// own declared policy rather than a session executor's. See
	// Options.ExecutorSelectorFromFlag.
	executorSelectorFromFlag bool

	// profileName scopes ModelView/LastModel reads and writes. See
	// Options.ProfileName.
	profileName string
	// showProfileBadge names profileName in the footer. See
	// Options.ShowProfileBadge.
	showProfileBadge bool

	// caps resolves this terminal's Kitty graphics support, and images is the
	// shared thumbnail store every pane's renderer draws from. imagesHidden
	// is ^Y's toggle; imagesDirty records "a thumbnail arrived, every pane is
	// stale", coalesced onto tickMsg; capsLogged keeps the startup log line to
	// the settled verdict rather than one per query response.
	caps         *termCaps
	images       *imageStore
	imagesHidden bool
	imagesDirty  bool
	capsLogged   bool

	// osc7501 emits per-top-level-child records to an iTerm2 3.7.5+ terminal's
	// tab status. It stays off under tmux and off until the terminal answers
	// its support query; the cockpit folds every message into it for that
	// decision and re-syncs it after each rail fold.
	osc7501 *osc7501Emitter
}

// NewCockpit builds the cockpit. A non-empty opts.ChildID opens session-first on
// that child; an empty one opens rail-first with nothing focused.
func NewCockpit(opts Options) *Cockpit {
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	cfg := streams.Config{HTTPClient: httpClient, BaseURL: opts.BaseURL}

	ta := textarea.New()
	ta.Placeholder = "Type a message…"
	ta.ShowLineNumbers = false
	ta.CharLimit = 0
	// Grow with the prompt, within bounds. A fixed three rows wasted two of
	// them on the common one-line prompt and hid everything past the third on
	// a long one. MaxHeight is a real cap rather than a formality: the input
	// and the transcript share the window, and a prompt that can swallow the
	// conversation it is about is worse than one that scrolls.
	ta.DynamicHeight = true
	ta.MinHeight = minInputHeight
	ta.MaxHeight = maxInputHeight
	ta.SetHeight(minInputHeight)
	// A textarea is constructed BLURRED, and bubbles' Update returns
	// immediately while it is -- so an unfocused one silently swallows every
	// printable key. The cockpit shipped without this call and could not be
	// typed into at all. The returned blink command is dropped because Init
	// already issues textarea.Blink; what matters here is the focus flag.
	_ = ta.Focus()

	subject := opts.Subject
	if subject == nil {
		subject = &rafikiv1.EventSubject{Scope: &rafikiv1.EventSubject_All{All: true}}
	}

	c := &Cockpit{
		cfg:                      cfg,
		client:                   rafikiv1connect.NewControlClient(httpClient, opts.BaseURL),
		subject:                  subject,
		rail:                     rail.New(),
		sessions:                 make(map[string]*session.Session),
		panes:                    map[string]*paneState{},
		ta:                       ta,
		keys:                     defaultKeyMap(),
		railCh:                   make(chan *rafikiv1.Event, 256),
		focusCh:                  make(chan *rafikiv1.Event, 256),
		status:                   "connecting…",
		modelView:                loadModelView(opts.ProfileName),
		currency:                 clientstate.LoadScoped(clientstate.Scope{}).Currency,
		executorSelector:         opts.ExecutorSelector,
		executorSelectorFromFlag: opts.ExecutorSelectorFromFlag,
		profileName:              opts.ProfileName,
		showProfileBadge:         opts.ShowProfileBadge,
		lastSecrets:              opts.LastSecrets,
		profileMCPServers:        opts.ProfileMCPServers,
		historyInFlight:          make(map[string]bool),
		questionView:             newQuestionsView(),
		searchHistInFlight:       make(map[string]bool),
		optimistic:               newOptimisticLedger(time.Now),
		caps:                     newTermCaps(opts.Images, os.Getenv),
		images:                   newImageStore(nil),
		osc7501:                  newOSC7501Emitter(os.Getenv),
	}
	if opts.OpenCreate {
		c.form = c.newSpawnForm()
		c.form.prefill(opts.CreateDefaults, c.currency)
		c.seedRemembered()
		c.form.refreshSuggestions(nil, c.modelView)
	}
	if opts.ChildID != "" {
		c.rail.SetFocus(opts.ChildID)
		c.sessions[opts.ChildID] = session.New(opts.ChildID)
		c.lru = []string{opts.ChildID}
	} else {
		// A bare `rafiki attach` has nothing focused, so the input box can do
		// nothing at all — Send returns early on an empty child. Opening on it
		// puts the cursor in a box that cannot accept work and hides the one
		// thing there is to do. Start on the rail; the seed narrows it further
		// once the children are known.
		c.focus = focusRail
		c.ta.Blur()
	}
	return c
}

func (c *Cockpit) focused() string { return c.rail.Focus() }

// drawImages reports whether the transcript should render Kitty placeholder
// rows right now: the terminal resolved to kitty mode AND the user has not
// toggled thumbnails off with ^Y.
func (c *Cockpit) drawImages() bool {
	return c.caps.mode() == imageModeKitty && !c.imagesHidden
}

// invalidatePanes marks every pane's cache stale — the whole loop, in one
// place, because every image-mode change must reach every pane.
func (c *Cockpit) invalidatePanes() {
	for _, p := range c.panes {
		p.invalidate()
	}
}

// retransmitCmd re-sends every ready thumbnail's transmit sequence. It is the
// backlog for a terminal whose kitty support resolved AFTER thumbnails were
// readied, and the manual recovery ^L returns to a terminal that discarded
// its images; nil when nothing is pending.
func (c *Cockpit) retransmitCmd() tea.Cmd {
	if c.caps.mode() != imageModeKitty {
		return nil
	}
	if s := c.images.transmits(); s != "" {
		return tea.Raw(s)
	}
	return nil
}

// syncOSC maps the rail's current top-level displays to OSC 7501 records and
// returns them as one tea.Raw, or nil when nothing changed. It is called after
// every fold of the rail, because the rail is where the display state that the
// terminal mirrors actually lives.
func (c *Cockpit) syncOSC() tea.Cmd {
	var cmds []tea.Cmd
	if s := c.osc7501.Sync(c.rail.TopLevelDisplays()); s != "" {
		cmds = append(cmds, tea.Raw(s))
	}
	// A held `done` (the settle delay that keeps a waking coordinator from
	// flashing done) is emitted only once its delay elapses, so arm a tick for
	// it: with no further state arriving to re-sync, that tick is what emits it.
	if d, ok := c.osc7501.pendingDelay(); ok {
		cmds = append(cmds, osc7501SettleTick(d))
	}
	return tea.Batch(cmds...)
}

// osc7501SettleMsg fires when a held done's settle delay has elapsed; the
// cockpit re-syncs the emitter so it can emit the done.
type osc7501SettleMsg struct{}

func osc7501SettleTick(d time.Duration) tea.Cmd {
	return tea.Tick(d, func(time.Time) tea.Msg { return osc7501SettleMsg{} })
}

// observeCaps folds one terminal-capability message into the resolver. A
// mode change invalidates every pane and re-sends the backlog of thumbnails
// readied before the capability resolved. The verdict is logged once it
// settles — including a settled placeholder, which no mode change announces —
// and again on any later flip.
func (c *Cockpit) observeCaps(msg tea.Msg) tea.Cmd {
	changed := c.caps.observe(msg)
	if c.caps.settled() && (!c.capsLogged || changed) {
		c.capsLogged = true
		slog.Info("tui: terminal images", c.caps.logAttrs()...)
	}
	if !changed {
		return nil
	}
	c.invalidatePanes()
	return c.retransmitCmd()
}

// ImageCleanup returns the Kitty sequence deleting every image this cockpit
// transmitted, or "" when it transmitted none. The caller writes it to the
// terminal after the program exits, whichever way it exited.
func (c *Cockpit) ImageCleanup() string { return c.images.cleanup() }

// OSCCleanup returns the OSC 7501 sequences clearing every record this cockpit
// emitted, or "" when it emitted none. The caller writes it after the program
// exits, whichever way it exited.
func (c *Cockpit) OSCCleanup() string { return c.osc7501.cleanup() }

// viewing is the child whose transcript the conversation pane renders: the
// rail cursor while the rail holds focus, the committed agent otherwise, and
// NO child while the search rail is up.
//
// The subscription FOLLOWS this child: browsing moves it (rest-gated, see
// previewSettle), ⏎ and esc move it back, and applyEvent feeds exactly the
// owner. So the pane is never a stale snapshot -- a working agent's transcript
// tracks it live -- while the typed-to agent stays a separate thing (the rail's
// focus), which is the whole point of browsing without committing: reading one
// agent and talking to another never collide.
//
// Search and memory mode answer "none" because they do not draw an
// agent: the rail cursor is then just a leftover, and anything that reads
// viewing() on the event side -- the badge a landed fetch clears, the stream it
// opens, the ledger it fetches -- would act on an agent nobody is looking at.
func (c *Cockpit) viewing() string {
	if c.tree != nil || c.searchOpen {
		return ""
	}
	if c.focus == focusRail && c.selected != "" {
		return c.selected
	}
	return c.focused()
}

// setNotice shows one transient line in place of the status. It expires on the
// existing 250ms tick rather than on a timer of its own.
func (c *Cockpit) setNotice(s string) {
	c.notice = s
	c.noticeAlert = false
	c.noticeUntil = time.Now().Add(noticeWindow)
}

// setAlert shows a failure the user must not miss: red, and held long enough to
// be found after looking away. Use it for anything the user would otherwise have
// to guess at (a refused close, a failed resume, a half-finished switch).
func (c *Cockpit) setAlert(s string) {
	c.notice = s
	c.noticeAlert = true
	c.noticeUntil = time.Now().Add(alertWindow)
}

// Init seeds the rail from ListChildren and starts the event pump.
func (c *Cockpit) Init() tea.Cmd {
	cmds := []tea.Cmd{c.seedCmd(), waitForRailEvent(c.railCh), waitForEvent(c.focusCh), tick(), textarea.Blink, c.fetchQuotaCmd(), quotaTick(), reseedTick(), c.openQuestionsWatch(0)}
	// The capability queries must go out before anything is drawn, or the
	// answers — and with them this session's images — are guesses. Raw: these
	// are queries for the terminal, not cells for the grid.
	if q := c.caps.queries(); q != "" {
		cmds = append(cmds, tea.Raw(q))
	}
	// The OSC 7501 support probe goes out with the capability queries, for the
	// same reason: before anything is drawn, so the emitter is not guessing.
	// An unsupporting terminal ignores it, and the reply is what turns the
	// emitter on.
	if q := c.osc7501.query(); q != "" {
		cmds = append(cmds, tea.Raw(q))
	}
	if c.form != nil {
		// A form opened at CONSTRUCTION never saw the `n` keypress that
		// normally starts the catalog fetch, so its typeahead would sit empty
		// until something else asked. The executor cache warms the same way:
		// the pre-submit ambiguity check reads ONLY what is already cached, so
		// on the common `rafiki create` path it must have been fetched before
		// the first Enter, not after. A claude form also asks what Claude's own
		// tools a spawn with its values would get, so the row is populated
		// before it is first looked at.
		cmds = append(cmds, c.fetchModelsCmd(c.form.kind()), c.fetchExecutorsCmd(c.form.kind()),
			c.fetchSecretDefsCmd(), c.claudeToolsPlanAsk(true))
	}
	return tea.Batch(cmds...)
}

func (c *Cockpit) seedCmd() tea.Cmd { return c.seedCmdFor(false) }

// reconcileCmd is seedCmd for the periodic membership poll: the reply is
// applied with rail.Reconcile, which never rewrites a row's status.
func (c *Cockpit) reconcileCmd() tea.Cmd { return c.seedCmdFor(true) }

func (c *Cockpit) seedCmdFor(membershipOnly bool) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := c.client.ListChildren(ctx,
			connect.NewRequest(&rafikiv1.ListChildrenRequest{}))
		if err != nil {
			return seedMsg{err: err, membershipOnly: membershipOnly}
		}
		return seedMsg{children: resp.Msg.GetChildren(), membershipOnly: membershipOnly}
	}
}

// openSpawnForm opens the create form fresh, fetching the model catalog NOW
// rather than when the model row is reached: the typeahead has to be instant
// when it gets there, and a round trip started on first keystroke is not.
// Shared by the `n` key, a bare attach with no children to land on, and ^R
// pressed against an empty rail -- all three are "nothing to view", and the
// form is the one thing there is to do about that.
func (c *Cockpit) openSpawnForm() tea.Cmd {
	c.form = c.newSpawnForm()
	c.seedRemembered()
	c.form.refreshSuggestions(c.models[c.form.kind()], c.modelView)
	// The definitions arrive for the secrets row's completion; a listing that
	// fails costs names only, because all and none still complete.
	return tea.Batch(c.fetchModelsCmd(c.form.kind()), c.fetchSecretDefsCmd(), textinput.Blink, c.claudeToolsPlanAsk(true))
}

// forkSelected opens the create form pointed at the selected child's history:
// the spawn it produces borrows that history up to the source's last
// completed turn, and BOTH conversations keep running. The model row seeds
// from the source's own model — the common fork is "this conversation, a
// second copy", and a fork that wants a DIFFERENT model edits one field (or
// takes `M`, which seeds empty and closes the source when it lands).
func (c *Cockpit) forkSelected() tea.Cmd {
	id := c.selected
	if id == "" {
		return nil
	}
	c.form = c.newSpawnForm()
	c.form.setForkFrom(id)
	if n, ok := c.rail.Get(id); ok {
		c.form.inputs[fieldModel].SetValue(n.Model)
	}
	c.form.refreshSuggestions(c.models[c.form.kind()], c.modelView)
	return tea.Batch(c.fetchModelsCmd(c.form.kind()), c.fetchSecretDefsCmd(), textinput.Blink)
}

// switchModelSelected opens the model switch form on the selected child.
func (c *Cockpit) switchModelSelected() tea.Cmd {
	return c.switchModelOf(c.selected, "")
}

// switchModelOf opens the create form as a model SWITCH of id: same borrowed
// history, and the name row holds the source's name. Submitted as it stands,
// the fork spawns, the source closes and the new child takes the name — so
// from the rail it looks like the conversation changed models, while the old
// conversation stays in the lineage at its old model. Rename it (or clear the
// row) and the same form branches instead: the source keeps running and the
// fork lands under the new name (spawnForm.branches).
//
// Every row opens prefilled from the source's rail row — name, model, cwd and
// cap — so the form shows what the result would be; the model is the /model
// line's argument when it gave one. What a row holds is what the fork gets.
func (c *Cockpit) switchModelOf(id, model string) tea.Cmd {
	if id == "" {
		return nil
	}
	c.form = c.newSpawnForm()
	c.form.setForkFrom(id)
	c.form.switchSource = id
	if n, ok := c.rail.Get(id); ok {
		c.form.sourceKind = n.Kind
		if n.Kind == protocol.KindClaude {
			// Stay on claude by default: it restarts in place. The kind row is
			// open so a fork onto any other model is one keystroke away.
			c.form.setKind(protocol.KindClaude)
		}
		c.form.sourceName = strings.TrimSpace(n.Name)
		c.form.sourceModel = n.Model
		// The source's workspace tools mode is part of "the same conversation":
		// every row of this form opens prefilled from the source's rail row, and
		// what a row holds is what the fork gets. What the source REPORTS is its
		// RESOLVED mode, so a "" is the built-ins and is re-declared as the
		// native pin: left on the row's default instead, the daemon would decide
		// again and a source that resolved to native (because it pinned them)
		// would come back on executor-routed tools — a tool swap mid-conversation
		// nobody asked for.
		mode := n.WorkspaceTools
		if mode == "" {
			mode = protocol.WorkspaceToolsNative
		}
		for i, m := range workspaceModes {
			if m.value == mode {
				c.form.workspaceIx = i
			}
		}
		c.form.inputs[fieldName].SetValue(c.form.sourceName)
		c.form.inputs[fieldModel].SetValue(n.Model)
		if n.Cwd != "" {
			c.form.inputs[fieldCwd].SetValue(n.Cwd)
		}
		if n.MaxCost > 0 {
			c.form.inputs[fieldMaxCost].SetValue(costField(n.MaxCost, c.currency))
		}
	}
	if model != "" {
		c.form.inputs[fieldModel].SetValue(model)
	}
	c.form.refreshSuggestions(c.models[c.form.kind()], c.modelView)
	return tea.Batch(c.fetchModelsCmd(c.form.kind()), c.fetchSecretDefsCmd(), textinput.Blink, c.claudeToolsPlanAsk(true))
}

// modelLine recognises the /model line the cockpit handles itself and returns
// its argument. It is deliberately not a slashcmd: the daemon never sees it, so
// nothing but a person at this keyboard can switch a conversation's model.
func modelLine(text string) (arg string, ok bool) {
	fields := strings.Fields(text)
	if len(fields) == 0 || fields[0] != "/model" || len(fields) > 2 {
		return "", false
	}
	if len(fields) == 2 {
		arg = fields[1]
	}
	return arg, true
}

// tagSelected opens the tag modal on the selected child, naming its last
// completed turn.
func (c *Cockpit) tagSelected() tea.Cmd {
	id := c.selected
	if id == "" {
		return nil
	}
	name := id
	if n, ok := c.rail.Get(id); ok && n.Name != "" {
		name = n.Name
	}
	c.tagForm = newTagForm(id, name)
	return textinput.Blink
}

// landRailFirst decides where a bare `rafiki attach` should start, once the
// children are known.
//
// One child is not a choice: open it, because making someone pick from a list
// of one is a keystroke that carries no information. No children is not a
// choice either, and there is nothing to view -- go straight to the create
// form rather than stranding focus on an empty conversation pane with no way
// back to it. Only a real choice lands on the rail, with the first row
// already under the cursor so ↑/↓ and ⏎ work without a priming keystroke.
func (c *Cockpit) landRailFirst() tea.Cmd {
	nodes := c.railNodes()
	switch len(nodes) {
	case 0:
		return c.openSpawnForm()
	case 1:
		c.rail.SetFocus(nodes[0].ChildID)
		c.selected = nodes[0].ChildID
		cmd := c.openFocus(nodes[0].ChildID)
		return tea.Batch(cmd, c.setFocus(focusInput))
	default:
		if c.selected == "" {
			c.selected = nodes[0].ChildID
		}
		// Preview the first row too: ↑/↓ and ⏎ work without a priming
		// keystroke, and the pane already shows what ⏎ would open -- live,
		// since the subscription follows the viewed row once the cursor rests
		// (and it has been resting since the seed).
		return tea.Batch(c.setFocus(focusRail), c.previewCmd(c.selected))
	}
}

// inSubject narrows ListChildren to what the rail subscription actually covers.
//
// ListChildrenRequest has no subject filter -- only statuses -- so an unfiltered
// seed installs a row for every live child on the daemon, including whole trees
// the subscription excludes. Those rows are frozen by construction: their events
// never match the subject, so the glyph stays at its seed-time status forever,
// they never earn an attention badge, and ^↑/^↓ will still park focus on them.
// Rail.Seed's refresh path deliberately does not overwrite Status, so a re-seed
// cannot repair them either. They also bloat Rail.Cursor, making every reconnect
// replay rows the server then discards.
//
// A subject the client cannot evaluate (an unrecognised scope) narrows to
// nothing rather than everything: a rail that is missing rows is visibly wrong,
// while a rail full of frozen ones looks fine and lies.
func (c *Cockpit) inSubject(all []*rafikiv1.ChildSummary) []*rafikiv1.ChildSummary {
	switch scope := c.subject.GetScope().(type) {
	case *rafikiv1.EventSubject_All:
		return all
	case *rafikiv1.EventSubject_Child:
		for _, s := range all {
			if s.GetChildId() == scope.Child {
				return []*rafikiv1.ChildSummary{s}
			}
		}
		return nil
	case *rafikiv1.EventSubject_Subtree:
		parent := make(map[string]string, len(all))
		for _, s := range all {
			parent[s.GetChildId()] = s.GetLabels()[rail.ParentLabel]
		}
		descends := func(id string) bool {
			// Bounded by the node count so a malformed parent label cannot
			// spin here; the daemon's lineage rules make a cycle impossible
			// but nothing in a label enforces that.
			for i := 0; i < len(parent); i++ {
				p, ok := parent[id]
				if !ok || p == "" {
					return false
				}
				if p == scope.Subtree {
					return true
				}
				id = p
			}
			return false
		}
		out := make([]*rafikiv1.ChildSummary, 0, len(all))
		for _, s := range all {
			if s.GetChildId() == scope.Subtree {
				if c.subject.GetIncludeSelf() {
					out = append(out, s)
				}
				continue
			}
			if descends(s.GetChildId()) {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

// ── Update ──────────────────────────────────────────────────────────────────

func (c *Cockpit) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		c.width, c.height = msg.Width, msg.Height
		c.ta.SetWidth(msg.Width - 4)
		c.ready = true
		// The pixel-size fallback (cellSize from window/pixels) derives from
		// this; do not return its value — a resize never changes image mode.
		c.caps.observe(msg)
		return c, nil

	case tasksLoadedMsg:
		if c.tasks == nil {
			c.tasks = map[string][]*rafikiv1.TaskRow{}
		}
		c.tasks[msg.childID] = msg.rows
		return c, nil

	case secretDefsMsg:
		return c, c.applySecretDefs(msg)

	case secretMutationMsg:
		return c, c.applySecretMutation(msg)

	case presetsListMsg:
		return c, c.applyPresetsList(msg)

	case presetsSaveMsg:
		return c, c.applyPresetsSave(msg)

	case presetsDeleteMsg:
		return c, c.applyPresetsDelete(msg)

	case presetEditorResult:
		return c, c.applyPresetEditor(msg)

	case presetClaudeToolsPlanTickMsg:
		return c, c.presetClaudeToolsPlanSettle(msg)

	case presetClaudeToolsPlanMsg:
		c.applyPresetClaudeToolsPlan(msg)
		return c, nil

	case contextBreakdownMsg:
		return c, c.applyContextBreakdown(msg)

	case seedMsg:
		c.reseedInFlight = false
		if msg.err != nil {
			c.seedAttempt++
			c.status = "list children: " + msg.err.Error()
			// A failed seed must not wait for the next unrelated event to retry
			// -- against the slow daemon the self-heal exists for, the next
			// event may be a long time coming. This also covers the INITIAL
			// seed, which today leaves a cockpit with no rail stream at all when
			// it fails. The retry keeps this attempt's MODE (see seedRetryMsg).
			return c, c.retrySeed(msg.membershipOnly)
		}
		c.seedAttempt = 0
		first := c.stopRail == nil
		inSubject := c.inSubject(msg.children)
		seed := c.rail.Seed
		if msg.membershipOnly {
			seed = c.rail.Reconcile
		}
		// A child whose kind this client did not know when a send was issued
		// holds that send on the receipt path, which a fundi child never
		// satisfies (see textAckFor). The seed below is what teaches the kind,
		// but the echo has usually already landed by then and nothing re-runs
		// the matcher on its own -- so remember who was unknown and rescue
		// their rows once the kinds are in.
		var unknownKind []string
		for id, st := range c.optimistic.children {
			if len(st.sends) > 0 && !c.kindKnown(id) {
				unknownKind = append(unknownKind, id)
			}
		}
		var cmds []tea.Cmd
		retired := seed(inSubject)
		if first {
			c.foldTopLevel()
		}
		for _, id := range unknownKind {
			if !c.textAckFor(id) {
				continue
			}
			if s := c.sessions[id]; s != nil {
				c.ackPendingBlocks(id, s.Blocks, false)
			}
		}
		for _, n := range retired {
			// The daemon no longer lists this child, so it was closed: by
			// another cockpit, by the CLI, or by the daemon's own grace
			// reaper. Drop the row and everything held for it, exactly as a
			// local close does.
			wasViewed := c.viewing() == n.ChildID
			name := n.Name
			if name == "" {
				name = n.ChildID
			}
			cmds = append(cmds, c.forgetChild(n.ChildID))
			if wasViewed {
				// The pane just jumped to a neighbour; say why.
				c.setNotice(name + " was closed elsewhere")
			}
		}
		if len(retired) > 0 && !first {
			cmds = append(cmds, c.refocus())
		}
		// Seed each child's spend before any turn_end arrives: the rail resumes
		// from the log head, so turns that predate this client are otherwise
		// invisible to the cost readout. CostUsd nil (no rollup) seeds nothing;
		// SetCost assigns rather than adds, so a re-seed cannot double the number.
		for _, s := range inSubject {
			if s.CostUsd != nil {
				c.rail.SetCost(s.GetChildId(), s.GetCostUsd())
			}
		}
		if first {
			c.status = "connected"
			c.stopRail = streams.StartRail(context.Background(), c.cfg, c.subject,
				c.rail.Cursor, c.railCh)
			// openFocus, NOT hop: hop refuses a no-op move, and the initial
			// child is already focused (NewCockpit set it so the first frame
			// renders the right pane). Routing this through hop made the call
			// unconditionally return nil, so `attach <id>` and `create` opened
			// a cockpit whose only event source was the rail -- six small types,
			// no messages, no deltas, no history: a permanently empty pane.
			if f := c.focused(); f != "" {
				// fetchTasks as well as openFocus, matching hop: without it
				// `attach <id>` on an agent that already has a ledger showed no
				// box until a task_* call happened to complete, which is the
				// case the box exists for.
				return c, tea.Batch(c.openFocus(f), c.fetchTasks(f), c.syncOSC())
			}
			return c, tea.Batch(c.landRailFirst(), c.syncOSC())
		}
		// A re-seed request that arrived while this RPC was in flight must
		// not be dropped -- maybeReseed picks it up.
		return c, tea.Batch(append(cmds, c.maybeReseed(nil), c.syncOSC())...)

	case seedRetryMsg:
		// The timer fired. If a seed is already running -- an unknown-child
		// event may have fired one during the backoff, and that one is a FULL
		// seed, which subsumes a reconcile -- let it: its completion re-checks
		// reseeding, so skipping loses nothing.
		if c.reseedInFlight {
			return c, nil
		}
		c.reseedInFlight = true
		return c, c.seedCmdFor(msg.membershipOnly)

	case eventFeedClosedMsg:
		// Only the cockpit owns these channels. Transport failures reconnect
		// without closing them. An unexpected local close stops this waiter,
		// not the cockpit or its unsaved work.
		feed := "focus"
		if msg.rail {
			feed = "rail"
		}
		c.setNotice(feed + " event feed closed; cockpit remains open")
		return c, nil

	case railEventMsg:
		// Rail-stream events update the rail ONLY. The session is fed by the
		// focus stream alone; see applyRailEvent.
		for _, ev := range msg.evs {
			if ev == nil {
				// streams.StartRail's resync sentinel: the rail stream
				// re-opened, and a child closed mid-gap is retired only by
				// ListChildren. The sentinel must not reach applyRailEvent --
				// it is not an event from any child.
				c.reseeding = true
				continue
			}
			if ev.GetChildClosed() != nil {
				// A child left the daemon's store. Reconcile membership from
				// ListChildren rather than dropping the one row here: a close
				// cascades (one event per child) and ListChildren is the
				// authority for what is still there.
				c.membershipChanged = true
				continue
			}
			if d := ev.GetMessageDelivered(); d != nil {
				// The receipt is OPTIMISTIC STATE, not transcript: it is the only
				// thing that advances an unfocused child's row, and it must never
				// reach Session.Apply from this feed. A rail-delivered event one
				// ordinal ahead of the focus stream's own copy would advance that
				// session's cursor past an event it never applied.
				c.insertAccepted(ev.GetChildId(), c.optimistic.deliver(ev.GetChildId(), d.GetMessageId()))
			}
			if (ev.GetTurnEnd() != nil || ev.GetChildExited() != nil) && ev.GetChildId() != c.focusChild {
				// A child's exit ends its send exactly as its turn end does: a
				// claude child publishes no turn_end for a mid-turn kill or
				// crash, because its only one comes from the result frame. Both
				// follow the same per-feed rule -- the two feeds are not
				// ordered against each other, so a rail ending can arrive
				// BEFORE the focus stream's linked message for the focused
				// child. Retiring its accepted send here would take the
				// transcript block away from a capture still on its way, so
				// the focused child's ending belongs to its own feed.
				c.endAcceptedSends(ev.GetChildId())
			}
			c.applyRailEvent(ev)
		}
		return c, tea.Batch(waitForRailEvent(c.railCh), c.maybeReseed(nil), c.syncOSC())

	case eventMsg:
		for _, ev := range msg.evs {
			if ev.GetChildClosed() != nil {
				// The focus stream is child-scoped, so the closed child is the
				// one being viewed. Same reconcile; forgetChild stops this
				// stream once the reply says the child is gone.
				c.membershipChanged = true
				continue
			}
			c.applyEvent(ev)
		}
		var cmd tea.Cmd
		if c.taskRefresh {
			c.taskRefresh = false
			// The event that flipped this came from the child the pane is on:
			// while browsing that is the previewed one, not the typed-to agent,
			// and the task box shows viewing()'s ledger.
			cmd = c.fetchTasks(c.viewing())
		}
		return c, tea.Batch(waitForEvent(c.focusCh), c.maybeReseed(cmd), c.syncOSC(), c.maybeRollHistory())

	case rollHistoryMsg:
		c.applyHistoryRoll(msg)
		return c, nil

	case olderHistoryMsg:
		c.applyOlderHistory(msg)
		return c, nil

	case historyMsg:
		delete(c.historyInFlight, msg.childID)
		s := c.sessions[msg.childID]
		if s == nil {
			// Evicted while the fetch was in flight. The next focus or preview
			// of this child starts the fetch again; there is no session to
			// apply into, and inventing one here would seed a transcript whose
			// stream nobody is opening.
			return c, nil
		}
		if msg.err != nil {
			if msg.childID == c.viewing() {
				// A conversation the daemon cannot resolve is normal, not fatal
				// -- a child that has never taken a turn has no conversation row
				// -- so fall back to replaying the whole log, which is exactly
				// what the cockpit did before it asked for history at all. The
				// status line says why the pane may be thinner than expected.
				c.status = "history unavailable: " + connect.CodeOf(msg.err).String()
				c.startFocus(msg.childID, -1)
				return c, nil
			}
			// A late fetch: the cursor moved on while it ran, so nothing on
			// screen explains -- and opening the stream here would yank the
			// subscription to a child nobody is looking at. Drop the empty
			// session; the next visit re-fetches.
			delete(c.sessions, msg.childID)
			c.evictPane(msg.childID)
			return c, nil
		}
		for _, ev := range msg.events {
			s.ApplyHistory(ev)
		}
		c.seedScrollback(msg.childID, false, s, msg.events)
		c.seedResultFromSummary(msg.childID, s)
		// The message may have been persisted while this child was not being
		// streamed, in which case the history is the acknowledgement. Only a
		// fundi row is retired here: a fetched transcript cannot say whether a
		// row it holds is this send's capture or one this client had not loaded.
		c.ackPendingFromHistory(msg.childID, s.Blocks)
		// A claude send the receipt accepted is still waiting for its captured
		// row, and a rebuild dropped the provisional block that stood for it.
		// Put it back where its linked capture will land — last, above any open
		// placeholder — so the transcript keeps the send it was given.
		for _, send := range c.optimistic.accepted(msg.childID) {
			s.InsertProvisional(send.inboxID, send.displayText())
		}
		// The cursor takes the LOG watermark captured before the fetch -- never
		// a conversation ordinal; ApplyHistory's doc has the full hazard. It is
		// the resume point the subscription opens from. A session holding history
		// but no cursor would otherwise resume from 0, and the log's Read is
		// exclusive on afterOrdinal, so its first event would be skipped silently.
		resume := msg.after
		if len(msg.events) == 0 {
			// Nothing persisted: the log is all there is, so replay it whole
			// rather than resuming from its head and showing an empty pane.
			resume = -1
		}
		if !s.HasCursor {
			s.Cursor = resume
			s.HasCursor = true
		}
		if msg.childID == c.viewing() {
			// Displayed is read -- up to the watermark captured BEFORE the fetch:
			// anything logged during it still arrives (and still badges until it
			// is applied). And the subscription follows the view: the stream opens
			// HERE, resuming from the watermark, whether this child is the
			// committed agent or the row the cursor rests on. That is what makes
			// a preview live -- the pane tracks a working agent at delta
			// granularity instead of re-reading the whole conversation per rail
			// event.
			c.rail.MarkRead(msg.childID, msg.after)
			c.startFocus(msg.childID, resume)
			return c, nil
		}
		// A late fetch for a child the cursor moved past: warm the session for
		// the next visit. Nothing is displayed, so nothing is read, and nothing
		// opens a stream here.
		return c, nil

	case sendFailedMsg:
		// Only THIS attempt goes: two sends can carry identical text, and a
		// failure of one says nothing about the other.
		c.optimistic.fail(msg.childID, msg.attempt)
		if c.askToResume(msg) {
			return c, nil
		}
		// The input was cleared before the RPC, so a failure must hand the
		// message back or it is gone. An abort carries nothing to return.
		if msg.mode != rafikiv1.SendMode_SEND_MODE_ABORT {
			c.restoreDraft(&resumeAsk{text: msg.text, images: msg.images})
		}
		c.status = "send failed: " + msg.err.Error() + " (your message is back in the input)"
		c.setAlert(c.status)
		return c, nil

	case sendAcceptedMsg:
		// The inbox id is the handle every delivery receipt names. Recording it
		// also joins a receipt that beat this response (see optimisticLedger),
		// and a joined receipt puts the send straight into the transcript.
		c.insertAccepted(msg.childID, c.optimistic.settle(msg.childID, msg.attempt, msg.inboxID))
		return c, nil

	case modelsLoadedMsg:
		c.applyModelsLoaded(msg)
		return c, nil

	case executorsLoadedMsg:
		c.applyExecutorsLoaded(msg)
		return c, nil

	case spawnedMsg:
		return c, c.applySpawned(msg)

	case killedMsg:
		c.applyKilled(msg)
		return c, nil

	case closedMsg:
		return c, c.applyClosed(msg)

	case closedAllMsg:
		return c, c.applyClosedAll(msg)

	case protectedMsg:
		c.applyProtected(msg)
		return c, nil

	case resumedMsg:
		return c, c.applyResumed(msg)

	case budgetSetMsg:
		c.applyBudgetSet(msg)
		return c, nil

	case settingsOpenMsg:
		return c, c.applySettingsOpen(msg)

	case settingsSetMsg:
		c.applySettingsSet(msg)
		return c, nil

	case claudeToolsListMsg:
		c.applyClaudeToolsList(msg)
		return c, nil

	case agentToolsListMsg:
		c.applyAgentToolsList(msg)
		return c, nil

	case claudeToolsPlanTickMsg:
		return c, c.claudeToolsPlanSettle(msg)

	case claudeToolsPlanMsg:
		c.applyClaudeToolsPlan(msg)
		return c, nil

	case contextClaudeToolsMsg:
		return c, c.applyContextClaudeTools(msg)

	case renamedMsg:
		c.applyRenamed(msg)
		return c, nil

	case switchedMsg:
		c.applySwitched(msg)
		return c, nil

	case taggedMsg:
		c.applyTagged(msg)
		return c, nil

	case tickMsg:
		if c.notice != "" && time.Now().After(c.noticeUntil) {
			c.notice = ""
			c.noticeAlert = false
		}
		c.frame++
		// Buffered delivery receipts expire on the frame the cockpit already
		// runs, rather than on a poller of their own: nothing else here needs a
		// timer, and a receipt past its TTL is only unusable state.
		c.optimistic.expire()
		// Readiness is coalesced here on purpose: a history replay readies
		// dozens of thumbnails in a burst, and each invalidation re-renders
		// every transcript through glamour.
		var cmds []tea.Cmd
		if c.caps.mode() == imageModeKitty {
			cw, ch := c.caps.cellSize()
			for _, q := range c.images.takeQueued(c.caps.smallIDs()) {
				cmds = append(cmds, thumbCmd(q, cw, ch))
			}
		}
		if c.imagesDirty {
			c.imagesDirty = false
			c.invalidatePanes()
		}
		return c, tea.Batch(append([]tea.Cmd{tick()}, cmds...)...)

	case thumbReadyMsg:
		ok := c.images.ready(msg)
		c.imagesDirty = true
		if msg.err != nil {
			slog.Warn("tui: image thumbnail failed", "error", msg.err)
		}
		if ok && c.caps.mode() == imageModeKitty {
			return c, tea.Raw(msg.transmit)
		}
		return c, nil

	case uv.KittyGraphicsEvent:
		return c, c.observeCaps(msg)

	case tea.TerminalVersionMsg:
		return c, c.observeCaps(msg)

	case uv.PrimaryDeviceAttributesEvent:
		return c, c.observeCaps(msg)

	case uv.CellSizeEvent:
		return c, c.observeCaps(msg)

	case uv.PixelSizeEvent:
		return c, c.observeCaps(msg)

	case tea.ColorProfileMsg:
		return c, c.observeCaps(msg)

	case uv.UnknownOscEvent, tea.ProgramStatusSupportMsg:
		// The OSC 7501 support reply is what turns the emitter on (step 0).
		// A first reply re-syncs immediately, so a state that changed before
		// support resolved is not left unshown.
		wasSupported := c.osc7501.supported
		c.osc7501.observe(msg)
		if c.osc7501.supported && !wasSupported {
			return c, c.syncOSC()
		}
		return c, nil

	case osc7501SettleMsg:
		// A held done's settle delay elapsed; re-sync so it is emitted unless
		// a newer state superseded it in the meantime.
		return c, c.syncOSC()

	case previewTickMsg:
		return c, c.previewSettle(msg.seq)

	case searchPageMsg:
		// A failure only releases the level's in-flight mark; a later cursor
		// move or re-expand can try again. A stale page or a stale failure (the
		// gen moved on while the RPC ran) is dropped whole: it answers a
		// question nobody is asking any more, and releasing its level would let
		// the newer gen issue a second top page that applyPage then appends
		// twice.
		if msg.err != nil {
			if !c.search.pageFailed(msg.gen, msg.parent) {
				return c, nil
			}
			if c.searchOpen {
				c.setNotice("search failed: " + trimRPCError(msg.err))
			}
			return c, nil
		}
		if !c.search.applyPage(msg.gen, msg.parent, msg.resp) {
			return c, nil
		}
		return c, c.syncSearchPreview(false)

	case searchTickMsg:
		// The query debounce firing. A stale gen means a newer change
		// superseded this one and its own tick owns the request; a top level
		// that already has rows means the page for this gen already landed. In
		// both cases the request must not be issued again: applyPage appends,
		// so a second response for one level would render its rows twice.
		// The request still goes out when search is closed, so the result set
		// is warm the next time the rail opens.
		if c.search == nil || msg.gen != c.search.gen || len(c.search.kids[""]) > 0 {
			return c, nil
		}
		return c, c.searchPageCmd(msg.req)

	case searchPreviewTickMsg:
		return c, c.searchPreviewSettle(msg.seq)

	case searchHistoryMsg:
		delete(c.searchHistInFlight, msg.convID)
		if msg.err != nil {
			if c.searchOpen && msg.convID == c.searchConv {
				c.setNotice("history unavailable: " + trimRPCError(msg.err))
			}
			return c, nil
		}
		if p := c.panes[msg.convID]; p != nil && p.scrollback != nil && (p.scrollback.page != 0 || p.scrollback.inFlight) {
			return c, nil // a refresh must not displace the reader or invalidate its request
		}
		// A fresh session per response: GetHistory is the conversation as it
		// stands now, and ApplyHistory appends rather than reconciling, so
		// folding a second read into the first session would render every
		// block twice. The session already on screen was the initial paint and
		// is replaced whole.
		s := session.New(msg.convID)
		for _, ev := range msg.events {
			s.ApplyHistory(ev)
		}
		c.pane(msg.convID).invalidate()
		c.seedScrollback(msg.convID, true, s, msg.events)
		c.sessions[msg.convID] = s
		c.touch(msg.convID)
		// A search session has no stream to resume, so no cursor is set.
		return c, nil

	case quotaTickMsg:
		return c, tea.Batch(c.fetchQuotaCmd(), quotaTick())

	case reseedTickMsg:
		// Reconciliation, not retry: while a ListChildren is already running,
		// or while the backoff is retrying a daemon that just failed, adding a
		// second caller only doubles the load exactly when it hurts. The tick
		// is re-armed either way -- skipping one poll must not stop polling.
		if c.reseedInFlight || c.seedAttempt > 0 {
			return c, reseedTick()
		}
		c.reseedInFlight = true
		return c, tea.Batch(c.reconcileCmd(), reseedTick())

	case quotaMsg:
		c.quota = msg.resp
		return c, nil

	case treeWatchOpened:
		return c, c.applyTreeWatchOpen(msg)
	case treeWatchEvent:
		return c, c.applyTreeWatchEvent(msg)
	case treeLiveTick:
		return c, c.refreshStaleTree(msg, time.Now())
	case treeTaskSummary:
		return c, c.applyTreeLedgers(msg)
	case memoryPanelMsg:
		return c, c.applyMemoryPanel(msg)
	case memoryPendingPage:
		c.applyMemoryPending(msg)
		return c, nil
	case treeReadMsg:
		return c, c.applyTreeRead(msg)
	case treeWriterResult:
		c.applyTreeWriter(msg)
		return c, nil

	case treeMutationResult:
		return c, c.applyTreeMutation(msg)
	case treeSaveResult:
		return c, c.applyTreeSave(msg)
	case treeEditorLaunch:
		return c, tea.ExecProcess(msg.cmd, msg.done)
	case treeEditorResult:
		return c, c.applyTreeEditor(msg)
	case textEditorLaunch:
		return c, tea.ExecProcess(msg.cmd, msg.done)

	case questionsWatchOpened:
		return c, c.applyQuestionsWatchOpen(msg)
	case questionsWatchEvent:
		return c, c.applyQuestionsWatchEvent(msg)
	case questionsHistoryMsg:
		c.applyQuestionsHistory(msg)
		return c, nil
	case questionDoneMsg:
		return c, c.applyQuestionDone(msg)

	case tea.PasteMsg:
		if cmd, owned := c.pasteToModal(msg.Content); owned {
			return c, cmd
		}
		return c, c.handlePaste(msg.Content)

	case clipboardPasteMsg:
		return c, c.applyClipboardPaste(msg)

	case tea.KeyPressMsg:
		return c.handleKey(msg)
	}

	var cmd tea.Cmd
	c.ta, cmd = c.ta.Update(msg)
	return c, cmd
}

// fetchTasks loads the focused child's ledger. A failure yields no message at
// all: the box is a readout, and an unreachable ledger should hide it rather
// than raise an error over the conversation.
func (c *Cockpit) fetchTasks(childID string) tea.Cmd {
	if _, ok := c.rail.Get(childID); !ok {
		return nil
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := c.client.ListTasks(ctx,
			connect.NewRequest(&rafikiv1.ListTasksRequest{OwnerChildId: childID}))
		if err != nil {
			return nil
		}
		return tasksLoadedMsg{childID: childID, rows: resp.Msg.GetTasks()}
	}
}

// applyRailEvent folds one event from the RAIL stream into the rail.
//
// It must never reach the focused session. The rail and focus pumps are two
// independent goroutines writing one cockpit, with no ordering between them,
// and the session's ordinal cursor is only sound within ONE ordered feed: the
// focus stream's. A rail-delivered agent_status landing ahead of the focus
// stream's user_message for the same child advances the cursor past an event
// that was never applied, and Session's dedup then eats the user_message as
// an already-applied duplicate — the transcript never shows the message and
// the ⏳ pending echo never clears. Observed 2026-09-09
// (c_01M235RH46KEAJHCFK1SBTQM39): "go for it" was consumed by the daemon in
// 4ms and ran a twelve-minute turn, and the ⏳ sat through all of it because
// agent_status(148) beat user_message(147) to the session.
//
// Everything the rail needs, the rail stream delivers itself. Everything the
// session needs arrives on the focus stream (TIER_ALL, unfiltered), so
// nothing is lost by the split — and re-seed discovery stays here, because
// the rail is the always-on feed that sees children this client does not
// know.
func (c *Cockpit) applyRailEvent(ev *rafikiv1.Event) {
	id := ev.GetChildId()

	// Self-heal. child_spawned is the only event that introduces a rail row,
	// and a child spawned while this client was disconnected has its
	// child_spawned in the past -- the server replays only children named in
	// the cursor, so that row would never appear and the child would be
	// invisible for the rest of the session. Seeing traffic from a child we do
	// not know is the signal to re-seed from ListChildren, which is idempotent
	// and preserves reading history.
	if _, known := c.rail.Get(id); !known && id != "" && ev.GetChildSpawned() == nil {
		c.reseeding = true
	}

	if len(ev.GetChildSpawned().GetAdoptedChildIds()) != 0 {
		c.reseeding = true
	}
	c.rail.Apply(ev)
}

// maybeReseed turns a pending re-list request into the actual ListChildren.
// reseedInFlight keeps every event arriving during the RPC from queueing
// another one — the cockpit would otherwise self-amplify against a daemon
// that is already slow, which is the exact condition the self-heal exists
// for.
//
// Two requests share this gate and they are NOT the same call: a GAP
// (reseeding: a reconnect, unknown-child traffic, a resume) asks for the full
// seed, which repairs a row's status from the snapshot, while a close
// (membershipChanged) asks for a membership reconcile, which must not. A gap
// outranks a close — its seed reports membership too, so nothing is lost.
func (c *Cockpit) maybeReseed(cmd tea.Cmd) tea.Cmd {
	if c.reseedInFlight {
		return cmd
	}
	switch {
	case c.reseeding:
		c.reseeding = false
		c.membershipChanged = false
		c.reseedInFlight = true
		cmd = tea.Batch(cmd, c.seedCmd())
	case c.membershipChanged:
		c.membershipChanged = false
		c.reseedInFlight = true
		cmd = tea.Batch(cmd, c.reconcileCmd())
	}
	return cmd
}

// retrySeed schedules the next ListChildren attempt after the same capped
// backoff the stream layer reconnects with. The attempt count is read here,
// not carried through the message, so a resync signal arriving mid-backoff
// cannot reset the schedule to its fast end. membershipOnly is carried through
// so the retry re-attempts the same KIND of list: a failed reconcile retries as
// a reconcile, never as a status-refreshing full seed.
func (c *Cockpit) retrySeed(membershipOnly bool) tea.Cmd {
	attempt := c.seedAttempt
	return tea.Tick(streams.BackoffFor(attempt), func(time.Time) tea.Msg {
		return seedRetryMsg{membershipOnly: membershipOnly}
	})
}

// applyEvent routes one event from the FOCUS stream to the rail and, when it
// is the subscription owner's, to that session. The focus stream is the
// session's ONLY feed; rail-stream events go to applyRailEvent and stop there.
func (c *Cockpit) applyEvent(ev *rafikiv1.Event) {
	// The rail still folds focus-delivered events in: rail.Types deliberately
	// excludes assistant_message, so CostLive and the ordinal head only advance
	// for the streamed child when this side folds into the rail too. The
	// direction that is forbidden is rail → session; focus → rail is
	// load-bearing.
	c.applyRailEvent(ev)
	id := ev.GetChildId()

	// A delivery receipt is optimistic state on BOTH feeds: the rail carries it
	// for a child nothing is streaming, and the focus stream carries it for the
	// viewed one. Applied here as well as there because the two overlap on the
	// durable tier; the application is idempotent by inbox id.
	if d := ev.GetMessageDelivered(); d != nil {
		c.insertAccepted(id, c.optimistic.deliver(id, d.GetMessageId()))
	}
	// ONLY the session the subscription is on may be advanced. The rail
	// subscription covers every child in the subject but carries none of their
	// content, so applying an event to a retained session nothing is streaming
	// pushes that session's cursor far past what it has actually rendered --
	// and the next open resumes from exactly that cursor. The effect was
	// silent and total: browse away from a working agent, come back, and every
	// message it produced meanwhile is gone with no error and no gap marker.
	// The owner is the VIEWED child (focusChild follows the view), so the pane
	// and its feed can never describe different agents.
	if id != c.focusChild {
		return
	}
	s := c.sessions[id]
	if s == nil {
		return
	}
	before := len(s.Blocks)
	usersBefore := countUserBlocks(s.Blocks)
	applied := s.Apply(ev)
	// The ledger follows the SESSION, and only for the child the subscription
	// owns -- the same condition the rail feed uses. A focus-channel event for a
	// child this stream no longer owns is a stale frame from the previous hop,
	// and an event the session refused as an ordinal duplicate has already had
	// its say: moving the ledger on either would take the id away from a
	// transcript that still draws the provisional block, leaving it with no way
	// out.
	if applied {
		if um := ev.GetUserMessage(); um != nil {
			// The daemon linked this capture to the send it carried. The session
			// has put the canonical row in the place the provisional block held,
			// so the ledger row is done.
			c.optimistic.retire(id, um.GetMessageId())
		}
		if ev.GetTurnEnd() != nil || ev.GetChildExited() != nil {
			// A send the receipt accepted and no capture ever linked ends here:
			// the turn that answered it is over, or the child died before any
			// turn end could arrive (a claude child's only one comes from its
			// result frame). The session has dropped its provisional block
			// through the same event.
			c.optimistic.dropAccepted(id)
		}
	}
	if s.HasCursor {
		// Delivery to the displayed session IS reading.
		c.rail.MarkRead(id, s.Cursor)
	}
	if s.Status != "" {
		c.status = "agent: " + s.Status
	}
	// Our own message coming back is the acknowledgement. Send means DURABLY
	// QUEUED, not written to a pipe, so the RPC returning is not the agent
	// having taken it into a turn. The echo belongs to the COMMITTED agent's
	// conversation: while browsing, the streamed session is the viewed child's,
	// and its user messages must not clear a send that went elsewhere.
	if len(s.Blocks) > before && countUserBlocks(s.Blocks) > usersBefore {
		c.ackPending(id, newestUserText(s.Blocks))
	}
	// A durable ledger mutation for the focused child is the refresh trigger;
	// there is no polling.
	if ev.GetTasksChanged() != nil {
		c.taskRefresh = true
	}
}

// handleKey routes a keystroke: globals first, then the focused pane.
//
// The ordering is the design. Anything matched GLOBALLY is a key the textarea
// can never receive, because the input pane's fallthrough is where unmatched
// keys end up. bubbles/v2/textarea's DefaultKeyMap is emacs-heavy and already
// claims pgup, pgdown, shift+arrows, ctrl+n/p/f/u/k/a/e and more — which is
// exactly why the cockpit has a focus ring instead of modified scroll keys.
// TestNoGlobalBindingStealsATextareaKey fails the build if this list grows
// into one of them.
func (c *Cockpit) handleKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	k := c.keys
	// The tool checklists are modal over everything: the claude one opens from
	// the settings form and the context view, so it is consulted first.
	if c.claudeTools != nil {
		return c, c.handleClaudeToolsKey(msg)
	}
	if c.agentTools != nil {
		return c, c.handleAgentToolsKey(msg)
	}
	if c.tree != nil {
		return c, c.handleTreeKey(msg)
	}
	// The questions overlay draws its own screen and owns every key while it
	// is up, exactly like the memory browser.
	if c.questions != nil {
		return c, c.handleQuestionsKey(msg)
	}
	// The definitions pane draws its own screen and owns every key, the same
	// way the memory browser does.
	if c.secrets != nil {
		return c, c.handleSecretsKey(msg)
	}
	// The context breakdown pane draws its own screen and owns every key too.
	if c.context != nil {
		return c, c.handleContextKey(msg)
	}

	// A modal owns EVERY key, checked before the globals rather than after.
	// The globals list holds ⇥, esc, ^R and the arrow keys, all of which the
	// form needs for itself; letting them match first would make the form's
	// own tab order unreachable.
	if c.query != nil {
		return c.handleQueryKey(msg)
	}
	// Both pickers stack over the form and own every key while up. The
	// executor picker is checked first only because the two never coexist; the
	// order between them is arbitrary.
	if c.execPicker != nil {
		return c.handleExecutorPickerKey(msg, max(1, c.bodyHeight()-executorPickerChrome))
	}
	if c.picker != nil {
		return c.handlePickerKey(msg, max(1, c.bodyHeight()-pickerChrome))
	}
	// The presets pane draws its own screen and owns every key, the way the
	// secrets pane does. It is checked after the picker because its own form
	// opens one: while that browser is up it is the picker's keys, and esc
	// hands them back here.
	if c.presets != nil {
		return c, c.handlePresetsKey(msg)
	}
	// The compact question is raised BY the form — a fork whose history does
	// not fit the model it is forking to — so it is checked BEFORE it. The
	// form stays open behind the notice, and the next key must answer the
	// question rather than edit the field that was last focused.
	if c.compactAsk != nil {
		return c, c.answerCompactAsk(msg.String())
	}
	// The switch warning is raised by the same form and outranks it for the
	// same reason: a key the form saw first could never answer it. It comes
	// before the compact question because it is asked before anything is spent
	// on a compaction.
	if c.questionsAsk != nil {
		return c, c.answerQuestionsSwitchAsk(msg.String())
	}
	if c.form != nil {
		return c.handleFormKey(msg, c.form.suggestWindow(c.bodyHeight(), c.query))
	}
	if c.budgetForm != nil {
		return c.handleBudgetFormKey(msg)
	}
	if c.settingsForm != nil {
		return c.handleSettingsFormKey(msg)
	}
	if c.renameForm != nil {
		return c.handleRenameFormKey(msg)
	}
	if c.tagForm != nil {
		return c.handleTagFormKey(msg)
	}

	// A pending "include subagents?" question owns the next key outright.
	if c.endAsk != nil {
		return c, c.answerEndAsk(msg.String())
	}
	if c.resumeAsk != nil {
		return c, c.answerResumeAsk(msg.String())
	}
	if c.confirmAsk != nil {
		return c, c.answerConfirmAsk(msg)
	}

	// The help page is taller than a short terminal, so while it is up the
	// transcript scroll keys scroll it instead: the transcript is hidden
	// behind it anyway.
	if c.showHelp {
		switch {
		case key.Matches(msg, k.ScrollPageUp):
			c.helpTop -= max(1, c.bodyHeight()-2)
			return c, nil
		case key.Matches(msg, k.ScrollPageDown):
			c.helpTop += max(1, c.bodyHeight()-2)
			return c, nil
		case key.Matches(msg, k.ScrollTop):
			c.helpTop = 0
			return c, nil
		case key.Matches(msg, k.ScrollBottom):
			c.helpTop = math.MaxInt32
			return c, nil
		}
	}

	// ── globals: live from every pane ───────────────────────────────────
	// ── the search rail ─────────────────────────────────────────────────
	// While it is open and holds focus it owns the keys before the globals:
	// tab is the sort cycle here, and esc leaves search rather than aborting
	// a turn nobody is running. Everything it does not claim falls to the
	// globals (quit, help, redraw, the attention hops) and is then swallowed,
	// so a stray letter reaches neither the agent rail's verbs nor the
	// textarea behind the rail.
	if c.searchOpen && c.focus == focusRail {
		handle := c.handleSearchKey
		if c.searchReading {
			handle = c.handleSearchReadKey
		}
		if m, cmd, claimed := handle(msg); claimed {
			return m, cmd
		}
		if m, cmd, claimed := c.handleGlobalKey(msg); claimed {
			return m, cmd
		}
		return c, nil
	}

	if m, cmd, claimed := c.handleGlobalKey(msg); claimed {
		return m, cmd
	}

	// ── pane-local ───────────────────────────────────────────────────────
	switch c.focus {
	case focusRail:
		var cmd tea.Cmd
		switch {
		case key.Matches(msg, k.SelectUp):
			cmd = c.moveSelection(-1)
		case key.Matches(msg, k.SelectDown):
			cmd = c.moveSelection(+1)
		case key.Matches(msg, k.ScrollPageUp):
			cmd = c.moveSelection(-c.railPage())
		case key.Matches(msg, k.ScrollPageDown):
			cmd = c.moveSelection(+c.railPage())
		case key.Matches(msg, k.ScrollTop):
			cmd = c.selectRow(func(int, int) int { return 0 })
		case key.Matches(msg, k.ScrollBottom):
			cmd = c.selectRow(func(_, rows int) int { return rows - 1 })
		case key.Matches(msg, k.FoldLeft):
			cmd = c.collapseSelected()
		case key.Matches(msg, k.FoldRight):
			c.expandSelected()
		case key.Matches(msg, k.Commit):
			// Commit is what FOCUS moves: hop opens the target's focus
			// subscription and leaveRail hands the keys to the input. The arrows
			// only ever previewed the rows; this is where reading ends and
			// talking begins.
			commit := c.hop(c.selected)
			return c, tea.Batch(commit, c.leaveRail())
		case key.Matches(msg, k.NewAgent):
			return c, c.openSpawnForm()
		case key.Matches(msg, k.Fork):
			return c, c.forkSelected()
		case key.Matches(msg, k.Tag):
			return c, c.tagSelected()
		case key.Matches(msg, k.SwitchModel):
			return c, c.switchModelSelected()
		case key.Matches(msg, k.EndAgent):
			return c, c.endSelected()
		case key.Matches(msg, k.CloseAllExited):
			return c, c.confirmCloseAllExited()
		case key.Matches(msg, k.Protect):
			return c, c.toggleProtection()
		case key.Matches(msg, k.Resume):
			return c, c.resumeSelected()
		case key.Matches(msg, k.MarkRead):
			// Manual acknowledgement: clear the selected family's badges without
			// opening anything. No confirmation -- unlike x it destroys no work,
			// and a badge is cheap to re-earn from the next event.
			if c.selected != "" {
				c.rail.MarkReadSubtree(c.selected)
			}
			return c, nil
		case key.Matches(msg, k.MarkAllRead):
			c.rail.MarkAllRead()
			return c, nil
		case key.Matches(msg, k.SecretsPane):
			// A daemon-wide record list rather than a per-agent verb, but it
			// lives here because the rail is where the cockpit keeps its bare
			// letters: every free ctrl chord is a key somebody is typing.
			return c, c.openSecretsPane()
		case key.Matches(msg, k.PresetsPane):
			// The same shape as s, for the same reason.
			return c, c.openPresetsPane()
		case key.Matches(msg, k.EditBudget):
			id := c.selected
			if id == "" {
				return c, nil
			}
			node, ok := c.rail.Get(id)
			if !ok {
				return c, nil
			}
			name := node.Name
			if name == "" {
				name = id
			}
			c.budgetForm = newBudgetForm(id, name, node.MaxCost, node.MaxChildren, c.currency)
			return c, textinput.Blink
		case key.Matches(msg, k.EditSettings):
			id := c.selected
			if id == "" {
				return c, nil
			}
			node, ok := c.rail.Get(id)
			if !ok {
				return c, nil
			}
			if node.Native {
				c.setNotice("settings belong to the parent agent")
				return c, nil
			}
			return c, c.openSettingsCmd(id)
		case key.Matches(msg, k.ContextPane):
			// The breakdown belongs to the agent under the rail cursor, like
			// the settings modal beside it.
			return c, c.openContextPane(c.selected)
		case key.Matches(msg, k.Rename):
			node, ok := c.rail.Get(c.selected)
			if !ok {
				return c, nil
			}
			c.renameForm = newRenameForm(c.selected, node.Name)
			return c, textinput.Blink
		case key.Matches(msg, k.Escape):
			return c, c.leaveRail()
		}
		// The rail swallows everything else: a stray letter here must not
		// reach the textarea, or you would type into an input you cannot see
		// the cursor of.
		return c, cmd
	}

	// ── input ────────────────────────────────────────────────────────────
	// Newline is checked BEFORE send, and inserted by hand rather than passed
	// through: the textarea binds InsertNewline to enter/^M, both of which
	// Send has taken, so ⇧⏎ reaches its keymap and matches nothing at all.
	if key.Matches(msg, k.Newline) {
		c.ta.InsertString("\n")
		return c, nil
	}
	if key.Matches(msg, k.ClearInput) {
		c.killLine()
		return c, nil
	}
	if key.Matches(msg, k.ClearAll) {
		c.clearInput()
		return c, nil
	}
	if key.Matches(msg, k.ClipboardPaste) {
		return c, clipboardPasteCmd()
	}
	switch {
	case key.Matches(msg, k.ScrollTop):
		// home/end were transcript-pane-only and so appeared not to work at
		// all: with PgUp/PgDn reading from here, nobody tabbed away, and a key
		// that only works in a pane you never visit is a key that does not
		// work. ^A/^E keep line-start/line-end for editing.
		return c, c.jumpTranscriptScroll(c.focused(), true)
	case key.Matches(msg, k.ScrollBottom):
		return c, c.jumpTranscriptScroll(c.focused(), false)
	case key.Matches(msg, k.ScrollPageUp), key.Matches(msg, k.ScrollPageDown):
		// Outright: a three-line box has no pages, so paging it is meaningless
		// and the transcript is what was meant.
		return c, c.scrollFocused(msg)
	case key.Matches(msg, k.ScrollLineUp), key.Matches(msg, k.ScrollLineDown):
		// Shared. The textarea gets first refusal and keeps the key whenever
		// the cursor actually moves; only an ↑ with no line above it — the
		// common single-line prompt — reaches the transcript. Comparing the
		// row before and after is the only honest test of "the textarea could
		// not use this", and it costs a multi-line prompt nothing.
		row := c.ta.Line()
		var cmd tea.Cmd
		c.ta, cmd = c.ta.Update(msg)
		if c.ta.Line() != row {
			return c, cmd
		}
		return c, c.scrollFocused(msg)
	}
	if mode := c.modeForKey(msg); mode != rafikiv1.SendMode_SEND_MODE_UNSPECIFIED {
		text := strings.TrimSpace(c.expandPastes(c.ta.Value()))
		if arg, ok := modelLine(text); ok && mode != rafikiv1.SendMode_SEND_MODE_ABORT && c.focused() != "" {
			c.ta.Reset()
			c.pastes = nil
			return c, c.switchModelOf(c.focused(), arg)
		}
		mode = c.slashOverride(mode, text)
		if mode != rafikiv1.SendMode_SEND_MODE_ABORT {
			// An attachment alone is a message: a screenshot with nothing to
			// say still has something to say.
			if text == "" && len(c.attachments) == 0 {
				return c, nil
			}
			images := c.attachments
			c.ta.Reset()
			c.pastes = nil
			c.attachments = nil
			// You just spoke; you want the reply. Pin to the bottom even if you
			// had scrolled up to re-read something before sending.
			if f := c.focused(); f != "" {
				_ = c.jumpTranscriptScroll(f, false)
			}
			return c, c.sendWith(mode, text, images)
		}
		return c, c.send(mode, text)
	}
	var cmd tea.Cmd
	c.ta, cmd = c.ta.Update(msg)
	return c, cmd
}

// handleGlobalKey runs the cockpit's global bindings, live from every pane.
// It reports whether it claimed the key. The search rail asks it after its
// own keys, because ^C must quit from there too while the search rail owns
// tab and esc before the globals get a turn.
func (c *Cockpit) handleGlobalKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd, bool) {
	k := c.keys
	switch {
	case key.Matches(msg, k.Quit):
		return c, c.confirmQuit(), true
	case key.Matches(msg, k.NextPane):
		return c, c.cyclePane(+1), true
	case key.Matches(msg, k.PrevPane):
		return c, c.cyclePane(-1), true
	case key.Matches(msg, k.NextAttention):
		return c, c.hop(c.rail.NextAttention()), true
	case key.Matches(msg, k.PrevAttention):
		return c, c.hop(c.rail.PrevAttention()), true
	case key.Matches(msg, k.HopPrev):
		return c, c.hop(c.neighbour(-1)), true
	case key.Matches(msg, k.HopNext):
		return c, c.hop(c.neighbour(+1)), true
	case key.Matches(msg, k.ToggleRail):
		// Below two rows the rail is hidden by DEFAULT (railCols), not by a
		// decision, so a plain flip changes nothing on screen and ^R reads as a
		// dead key, and the spawn form lives on the rail (`n` is rail-local),
		// so with one agent it is unreachable too. An explicit press outranks
		// the default look exactly the way a ⇥ peek does: reveal the one-row
		// rail focused, and put it away again on the next press.
		if c.rail.Len() < 2 {
			switch {
			case c.railPeek:
				// Already peeked: this press hides it again.
				c.railHidden = true
				c.railPeek = false
			case c.rail.Len() == 0:
				// Nothing to peek at all: go straight to the thing an empty
				// rail exists to lead to, same call landRailFirst makes on
				// arrival.
				return c, c.openSpawnForm(), true
			default:
				c.railHidden = false
				c.railPeek = true
				return c, c.setFocus(focusRail), true
			}
			// Never leave focus on a pane that just became invisible.
			return c, c.cyclePane(0), true
		}
		c.railHidden = !c.railHidden
		// The peek flag goes with it either way: the rail a toggle reveals sits
		// unfocused (the watch mode), and every exit from the rail hides it
		// (leaveRail), so a pin is "the rail while I keep typing", not a sticky
		// decision -- it ends the next time the rail is entered and left.
		c.railPeek = false
		// Never leave focus on a pane that just became invisible.
		return c, c.cyclePane(0), true
	case key.Matches(msg, k.TreeToggle):
		c.tree = newTreeBrowser()
		return c, tea.Batch(c.treeReadCmd(c.tree.refresh()), c.openTreeWatch(0), c.refreshMemoryPending(false)), true
	case key.Matches(msg, k.QuestionsToggle):
		if c.questions != nil {
			return c, c.closeQuestions(), true
		}
		if c.questionView.nothingOpen() {
			c.setNotice("No open questions")
			return c, nil, true
		}
		return c, c.openQuestions(), true
	case key.Matches(msg, k.SearchToggle):
		// The rail column's second face. Pressed again (or esc, or ^R) while
		// search is up, it hands the rail back to the agent list exactly as
		// it was.
		if c.searchOpen {
			return c, c.closeSearchTo(c.searchFrom), true
		}
		return c, c.openSearch(), true
	case key.Matches(msg, k.Help):
		c.showHelp = !c.showHelp
		c.helpTop = 0
		return c, nil, true
	case key.Matches(msg, k.ExpandArgs):
		c.cycleDetail()
		// paneSig alone is NOT enough. It makes linesFor call Lines again, but
		// Lines reuses r.cached for every block below Finalized -- which is the
		// whole visible transcript -- so the toggle reached only the live tail.
		// An injected block renders a different number of rows per level for
		// the same reason.
		c.invalidatePanes()
		c.setNotice("detail: " + c.detail.String())
		return c, nil, true
	case key.Matches(msg, k.ToggleTime):
		// Dividers and footers add rows to blocks the renderer already cached,
		// so the panes are invalidated, not just re-signed (see ^O above).
		c.timeMode = timeMode((int(c.timeMode) + 1) % timeModes)
		c.invalidatePanes()
		c.setNotice("times: " + c.timeMode.String())
		return c, nil, true
	case key.Matches(msg, k.ToggleImages):
		if c.caps.mode() != imageModeKitty {
			c.setNotice("this terminal cannot draw images; start with --images=kitty to force it")
			return c, nil, true
		}
		c.imagesHidden = !c.imagesHidden
		c.invalidatePanes()
		if c.imagesHidden {
			c.setNotice("images: placeholders")
		} else {
			c.setNotice("images: thumbnails")
		}
		return c, nil, true
	case key.Matches(msg, k.Redraw):
		return c, c.redrawScreen(), true
	}
	return c, nil, false
}

func (c *Cockpit) redrawScreen() tea.Cmd {
	c.invalidatePanes()
	// Re-transmit what the screen just lost, including any discarded images.
	if rt := c.retransmitCmd(); rt != nil {
		return tea.Sequence(tea.ClearScreen, rt)
	}
	return tea.ClearScreen
}

// confirmQuit is the quit binding: a single stray ^C/^D must not throw away an
// attached session, so it raises a standing question rather than a timed arm.
func (c *Cockpit) confirmQuit() tea.Cmd {
	if c.treeDraft.edit != nil || c.treeDraft.busy {
		c.setNotice("memory edit pending; reopen with " + c.keys.TreeToggle.Help().Key + " to save or discard")
		return nil
	}
	c.confirmAsk = &confirmAsk{
		prompt:  "quit the cockpit? your agents keep running",
		confirm: c.keys.Quit,
		run: func() tea.Cmd {
			c.quitting = true
			c.shutdown()
			return tea.Quit
		},
	}
	c.notice = ""
	return nil
}

type treeReadMsg struct {
	browser *treeBrowser
	result  treeReadResult
}

func (c *Cockpit) treeReadCmd(q treeRead) tea.Cmd {
	browser, client := c.tree, c.client
	parent := browser.live.ctx
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(parent, treeReadTimeout)
		defer cancel()
		r := treeReadResult{request: q}
		switch q.kind {
		case treePaths:
			resp, err := client.MemoryPaths(ctx, connect.NewRequest(&rafikiv1.MemoryPathsRequest{
				Prefix: q.path, Children: true, Limit: memoryTreePageSize, PageToken: q.token,
			}))
			r.err = err
			if err == nil {
				r.paths, r.next = resp.Msg.GetPaths(), resp.Msg.GetNextPageToken()
			}
		case treeFiltered:
			wire := &rafikiv1.MemoryTreeRequest{
				Path: q.path, OmitBody: true, Limit: memoryTreePageSize, PageToken: q.token, MetaJson: q.meta,
			}
			switch q.mode {
			case treeExpired:
				wire.ExpiredOnly = true // The daemon fixes expiry time in the continuation token.
			case treeUnverified:
				wire.UnverifiedSince = timestamppb.New(q.cutoff)
			case treeUnread:
				wire.UnreadSince = timestamppb.New(q.cutoff)
			}
			resp, err := client.MemoryTree(ctx, connect.NewRequest(wire))
			r.err = err
			if err == nil {
				if !resp.Msg.GetFiltersApplied() {
					r.err = errors.New("daemon did not acknowledge the memory filters; pruning is disabled")
				} else {
					r.leaves, r.next = resp.Msg.GetMemories(), resp.Msg.GetNextPageToken()
				}
			}
		case treeTasks:
			readTreeTasks(ctx, client, &r)
		case treeTaskDetail:
			resp, err := client.MemoryTree(ctx, connect.NewRequest(&rafikiv1.MemoryTreeRequest{
				Path: q.path, OmitBody: true, Limit: memoryTreePageSize,
			}))
			r.err = err
			if err == nil {
				r.leaves, r.next = resp.Msg.GetMemories(), resp.Msg.GetNextPageToken()
			}
		case treeDetail:
			resp, err := client.GetMemory(ctx, connect.NewRequest(&rafikiv1.GetMemoryRequest{Path: q.path}))
			r.err = err
			if err == nil {
				r.memory = resp.Msg.GetMemory()
				if r.memory.GetId() == "" || r.memory.GetPath() != q.path || q.id != "" && r.memory.GetId() != q.id {
					r.err = fmt.Errorf("memory was replaced; press r to refresh")
				}
			}
		}
		return treeReadMsg{browser, r}
	}
}

func (c *Cockpit) applyTreeRead(msg treeReadMsg) tea.Cmd {
	if c.tree == nil || c.tree != msg.browser {
		return nil
	}
	if !c.tree.applyRead(&msg.result) {
		return nil
	}
	q := msg.result.request
	var follow tea.Cmd
	if msg.result.dirty {
		if q.kind == treeDetail || q.kind == treeTaskDetail {
			follow = c.refreshTreeDetail()
		} else {
			follow = c.refreshTreePage(q)
		}
	}
	if msg.result.err != nil {
		c.setNotice(trimRPCError(msg.result.err))
		return follow
	}
	if c.tree.ledgerSeq == 0 {
		for _, row := range msg.result.paths {
			if row.GetTasks() > 0 {
				return tea.Batch(follow, c.readTreeLedgers())
			}
		}
	}
	if q.expiry && !c.treeBusy && c.treeDraft.edit == nil && !c.treeDraft.busy && c.treePrompt == nil && c.treeAsk == nil {
		return tea.Batch(follow, c.promptTreeExpiry(msg.result.memory, ""))
	}
	if msg.result.request.edit && !c.treeBusy && !c.treeDraft.busy && c.treeDraft.edit == nil && c.treePrompt == nil && c.treeAsk == nil {
		row := msg.result.memory
		return tea.Batch(follow, c.startTreeEditor(treeEdit{base: row, body: row.GetBody()}))
	}
	if q.action != "" && !c.treeBusy && !c.treeDraft.busy && !c.treeDraft.discardAsk && c.treeDraft.fresh == nil && c.treePrompt == nil && c.treeAsk == nil && c.tree.panel == nil {
		return tea.Batch(follow, c.treeMemoryAction(q.action, c.tree.current()))
	}
	return follow
}

type treeMutationResult struct {
	browser   *treeBrowser
	ask       *treeAsk
	retire    []string
	taskScope string
	notice    string
	err       error
}

func (c *Cockpit) treeMutation(run func(context.Context) treeMutationResult) tea.Cmd {
	b := c.tree
	if b.current().task == nil {
		b.clearDetail()
	}
	c.treeBusy = true
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		r := run(ctx)
		r.browser = b
		return r
	}
}

func (c *Cockpit) applyTreeMutation(msg treeMutationResult) tea.Cmd {
	if c.tree == nil || c.tree != msg.browser {
		return nil
	}
	c.treeBusy = false
	switch {
	case msg.err != nil:
		c.setNotice(trimRPCError(msg.err))
	case msg.ask != nil:
		c.setNotice("subtree count changed; nothing deleted")
		c.treeAsk = msg.ask
	case msg.taskScope != "":
		c.setNotice(msg.notice)
		return c.markTreeStale(msg.taskScope, treeTaskChange, time.Now())
	default:
		for _, id := range msg.retire {
			delete(c.tree.marked, id)
		}
		c.setNotice(msg.notice)
		return c.treeReadCmd(c.tree.refresh())
	}
	return nil
}

func (c *Cockpit) answerTreeAsk(answer string) tea.Cmd {
	a := c.treeAsk
	c.treeAsk = nil
	if a.one != nil {
		if answer != "y" && answer != "d" {
			c.setNotice("cancelled")
			return nil
		}
		return c.mutateTreeSelection(*a.one, "delete")
	}
	if answer != "y" {
		return nil
	}
	client := c.client
	if a.ids != nil {
		if a.filter != nil {
			if a.filter != c.tree.filtered || !c.tree.pruneReady() {
				c.setNotice("filtered selection changed; nothing deleted")
				return nil
			}
			matches := c.tree.filteredMemoryIDs()
			for _, id := range a.ids {
				if !matches[id] {
					c.setNotice("filtered selection changed; nothing deleted")
					return nil
				}
			}
		}
		return c.treeMutation(func(ctx context.Context) treeMutationResult {
			resp, err := client.DeleteMemories(ctx, connect.NewRequest(&rafikiv1.DeleteMemoriesRequest{Ids: a.ids}))
			if err != nil {
				return treeMutationResult{err: err}
			}
			if conflicts := resp.Msg.GetConflicts(); len(conflicts) > 0 {
				return treeMutationResult{err: fmt.Errorf("nothing deleted:\n%s", memoryConflictLines(conflicts))}
			}
			return treeMutationResult{retire: a.ids, notice: fmt.Sprintf("deleted %d memories", resp.Msg.GetDeleted())}
		})
	}
	if a.count < 0 || a.count > math.MaxInt32 {
		c.setNotice("subtree count is outside the supported range")
		return nil
	}
	count := int32(a.count)
	var retire []string
	for id, marked := range c.tree.marked {
		if marked.path == a.path || strings.HasPrefix(marked.path, a.path+".") {
			retire = append(retire, id)
		}
	}
	return c.treeMutation(func(ctx context.Context) treeMutationResult {
		resp, err := client.DeleteMemoryTree(ctx, connect.NewRequest(&rafikiv1.DeleteMemoryTreeRequest{
			Path: a.path, ExpectCount: &count,
		}))
		if err != nil {
			return treeMutationResult{err: err}
		}
		if actual := resp.Msg.ActualCount; actual != nil {
			return treeMutationResult{ask: &treeAsk{path: a.path, count: *actual}}
		}
		if conflicts := resp.Msg.GetConflicts(); len(conflicts) > 0 {
			return treeMutationResult{err: fmt.Errorf("nothing deleted:\n%s", memoryConflictLines(conflicts))}
		}
		return treeMutationResult{retire: retire, notice: fmt.Sprintf("deleted %d memories", resp.Msg.GetDeleted())}
	})
}

func (c *Cockpit) closeTree() tea.Cmd {
	c.StopTreeWatch()
	c.tree, c.treePrompt, c.treeAsk, c.treeRelease = nil, nil, nil, nil
	c.treeBusy = false
	c.treeDraft.discardAsk = false
	if c.treeDraft.edit != nil || c.treeDraft.busy {
		c.setNotice("memory edit retained; reopen with " + c.keys.TreeToggle.Help().Key)
	}
	if id := c.viewing(); id != "" {
		return c.openFocus(id)
	}
	return nil
}

func (c *Cockpit) handleTreeKey(msg tea.KeyPressMsg) tea.Cmd {
	b := c.tree
	k := msg.String()
	if key.Matches(msg, c.keys.TreeToggle, c.keys.Quit) {
		return c.closeTree()
	}
	if id := b.writerTranscript; id != "" {
		switch k {
		case "esc":
			b.writerTranscript = ""
		case "up", "down", "pgup", "pgdown":
			return c.scrollTranscript(id, msg)
		case "home", "end":
			return c.jumpTranscriptScroll(id, k == "home")
		}
		return nil
	}
	if c.treeBusy || c.treeDraft.busy {
		if k == "esc" {
			return c.closeTree()
		}
		return nil
	}
	switch {
	case c.treeDraft.discardAsk:
		c.treeDraft.discardAsk = false
		if k == "y" {
			c.treeDraft.clear()
			c.setNotice("memory draft discarded")
		}
		return nil
	case c.treeAsk != nil:
		return c.answerTreeAsk(k)
	case c.treeRelease != nil:
		task := c.treeRelease
		c.treeRelease = nil
		if k != "y" {
			return nil
		}
		line := b.current()
		if line.path != task.GetScope() || line.taskRef != task.GetHandle() || line.task.GetAssignee() != task.GetAssignee() {
			c.setNotice("Task claim changed; confirm the current assignee again")
			return nil
		}
		return c.mutateTreeTask(line, "task release", "")
	case c.treeDraft.fresh != nil:
		return c.answerTreeConflict(k)
	case c.treePrompt != nil:
		return c.handleTreePrompt(msg)
	}
	if b.panel != nil {
		return c.handleMemoryPanel(msg)
	}
	now, line := time.Now(), b.current()
	if line.task != nil {
		if cmd, handled := c.handleTreeTaskKey(k, line); handled {
			return cmd
		}
	}
	var req *treeRead
	var extra tea.Cmd
	switch k {
	case "esc":
		return c.closeTree()
	case "up", "k":
		req = b.move(-1)
	case "down", "j":
		req = b.move(1)
	case "enter", "right", "l":
		switch {
		case line.task != nil:
			req = b.taskDetail()
		case k == "enter" && line.node != nil && b.filtering():
			req = b.openFilter(now, false)
		case k == "enter" && line.hasMemory():
			req = b.open(false)
		default:
			req = b.expand()
		}
		if n := line.node; n != nil {
			if n.expanded && b.ledgers[line.path] != nil && (!n.tasks.loaded || n.tasks.failed || n.tasks.stale) && n.tasks.pending == 0 {
				extra = c.treeReadCmd(b.replacePage(&n.tasks.treePage, treeRead{kind: treeTasks, path: line.path}))
			}
		}
	case "left", "h":
		b.fold()
	case "pgup":
		b.detailTop -= max(1, c.height-6)
	case "pgdown":
		b.detailTop += max(1, c.height-6)
	case "home":
		b.detailTop = 0
	case "end":
		b.detailTop = math.MaxInt32
	case "q":
		c.treeDraft.discardAsk = c.treeDraft.edit != nil
	case "e":
		if c.treeDraft.edit != nil {
			return c.reopenTreeEdit(*c.treeDraft.edit)
		}
		if line.hasMemory() && b.opened != nil {
			return c.startTreeEditor(treeEdit{base: b.opened, body: b.opened.GetBody()})
		}
		req = b.open(true)
	case "n":
		if c.treeDraft.edit != nil {
			c.setNotice("save or discard the retained memory draft first")
			return nil
		}
		prefix := line.path
		if line.hasMemory() && !line.node.expandable() {
			prefix = treeParent(prefix)
		}
		if prefix != "" {
			prefix += "."
		}
		return c.promptTree("new key", "New memory path: ", prefix)
	case "u":
		if c.treeDraft.edit != nil {
			c.setNotice("save or discard the retained memory draft first")
			return nil
		}
		if line.hasMemory() {
			if b.opened != nil {
				return c.promptTreeExpiry(b.opened, "")
			}
			req = b.open(false)
			req.expiry = true
		}
	case "w":
		return c.readTreeWriter()
	case "A", "T":
		if k == "T" || line.path == "" {
			return c.promptTree("task scope", "Project ledger path: ", "")
		}
		return c.promptTreeRootTask(line.path)
	case "v":
		if line.hasMemory() {
			return c.mutateTreeSelection(line, "verify")
		}
	case "m", "d", "space":
		return c.treeMemoryAction(k, line)
	case "D":
		if b.meta != "" {
			c.setNotice("use Space and X to prune metadata matches, or clear the predicate to delete a subtree")
			return nil
		}
		if line.node != nil && line.path != "" {
			c.treeAsk = &treeAsk{path: line.path, count: line.node.total}
		}
	case "X":
		if b.filtering() && !b.pruneReady() {
			// Keep any failed-page explanation visible.
			if b.filtered == nil || !b.filtered.level.failed {
				c.setNotice("filtered listing is not ready; finish the read or refresh before pruning")
			}
			return nil
		}
		if len(b.marked) != 0 {
			ids := make([]string, 0, len(b.marked))
			var matches map[string]bool
			if b.filtering() {
				matches = b.filteredMemoryIDs()
			}
			for id := range b.marked {
				if matches == nil || matches[id] {
					ids = append(ids, id)
				}
			}
			if len(ids) == 0 {
				return nil
			}
			slices.Sort(ids)
			visible := 0
			for _, id := range ids {
				mark := b.marked[id]
				if slices.ContainsFunc(b.rows, func(row treeLine) bool {
					return row.hasMemory() && row.path == mark.path && (row.id == "" || row.id == id)
				}) {
					visible++
				}
			}
			c.treeAsk = &treeAsk{ids: ids, hidden: len(ids) - visible, filter: b.filtered}
		}
	case "a":
		b.showAllTasks = !b.showAllTasks
		b.rebuild()
	case "f":
		req = b.cycleFilter(now)
	case "F":
		return c.promptTree("meta filter", "Metadata JSON object (blank clears): ", b.meta)
	case "/":
		return c.promptTree("filter", "Path contains: ", b.query)
	case "r":
		if line.filtered {
			b.selectLine(treeSelection{path: b.filtered.query.path})
		}
		if req = b.openFilter(now, true); req == nil {
			return tea.Batch(c.treeReadCmd(b.refresh()), c.refreshMemoryPending(false))
		}
		extra = c.refreshMemoryPending(false)
	case "P":
		b.panel = &memoryPanel{mode: "review"}
		return c.refreshMemoryPending(false)
	case "S":
		return c.openMemoryTrash(nil)
	case "B":
		return c.openMemoryPreview()
	case "I":
		return c.openMemoryIdentity(line.path)
	case "M":
		return c.openMemoryTreeMove(line)
	case "U":
		return c.openMemoryTreeInverse()
	case "ctrl+l":
		return c.redrawScreen()
	}
	if (k == "up" || k == "down" || k == "j" || k == "k" || k == "left" || k == "h") && b.current().treeSelection != line.treeSelection {
		if detail := b.taskDetail(); detail != nil {
			extra = c.treeReadCmd(*detail)
		}
	}
	if req != nil {
		return tea.Batch(c.treeReadCmd(*req), extra)
	}
	return extra
}

// Resolve UUIDs from an explicit detail read before offering ID-guarded actions.
func (c *Cockpit) treeMemoryAction(action string, line treeLine) tea.Cmd {
	b := c.tree
	if !line.hasMemory() {
		return nil
	}
	if action == "d" && line.filtered && !b.pruneReady() {
		c.setNotice("filtered listing is incomplete; finish the read or refresh before deleting")
		return nil
	}
	if line.id == "" && b.opened.GetPath() == line.path {
		line.id = b.opened.GetId()
	}
	if line.id == "" {
		q := b.open(false)
		q.action = action
		return c.treeReadCmd(*q)
	}
	switch action {
	case "d":
		c.treeAsk = &treeAsk{one: &line}
	case "m":
		cmd := c.promptTree("move", "Move to memory path: ", line.path)
		c.treePrompt.target = line
		return cmd
	case "space":
		if _, marked := b.marked[line.id]; marked {
			delete(b.marked, line.id)
		} else {
			b.marked[line.id] = line.treeSelection
		}
	}
	return nil
}

func (c *Cockpit) mutateTreeSelection(line treeLine, verb string) tea.Cmd {
	client := c.client
	return c.treeMutation(func(ctx context.Context) treeMutationResult {
		if verb == "verify" {
			_, err := client.VerifyMemory(ctx, connect.NewRequest(&rafikiv1.VerifyMemoryRequest{Path: line.path}))
			return treeMutationResult{err: err, notice: "memory verified"}
		}
		resp, err := client.DeleteMemories(ctx, connect.NewRequest(&rafikiv1.DeleteMemoriesRequest{Ids: []string{line.id}}))
		if err != nil {
			return treeMutationResult{err: err}
		}
		if conflicts := resp.Msg.GetConflicts(); len(conflicts) > 0 {
			return treeMutationResult{err: fmt.Errorf("nothing deleted:\n%s", memoryConflictLines(conflicts))}
		}
		if resp.Msg.GetDeleted() == 0 {
			return treeMutationResult{err: fmt.Errorf("memory changed; press r to refresh")}
		}
		return treeMutationResult{retire: []string{line.id}, notice: "deleted " + line.path}
	})
}

func (c *Cockpit) promptTree(kind, label, value string) tea.Cmd {
	input := textinput.New()
	input.Prompt = label
	input.SetValue(value)
	c.treePrompt = &treePrompt{kind: kind, input: input, target: c.tree.current()}
	return c.treePrompt.input.Focus()
}

func (c *Cockpit) handleTreePrompt(msg tea.KeyPressMsg) tea.Cmd {
	p := c.treePrompt
	if p.content != nil {
		switch msg.String() {
		case "esc":
			c.treePrompt = nil
			return nil
		case "ctrl+s":
			c.treePrompt = nil
			if p.submit != nil {
				return p.submit(p.content.Value())
			}
			return c.mutateTreeTask(p.target, p.kind, p.content.Value())
		default:
			return p.update(msg)
		}
	}
	switch msg.String() {
	case "esc":
		c.treePrompt = nil
	case "enter":
		c.treePrompt = nil
		if p.submit != nil {
			return p.submit(p.input.Value())
		}
		if p.kind == "filter" {
			c.tree.query = strings.ToLower(strings.TrimSpace(p.input.Value()))
			c.tree.rebuild()
			if f := c.tree.filtered; f != nil && !slices.ContainsFunc(c.tree.rows, func(line treeLine) bool {
				return line.node != nil && line.path == f.query.path
			}) {
				c.tree.clearFiltered()
			}
			return nil
		}
		switch p.kind {
		case "expiry":
			return c.submitTreeExpiry(p)
		case "meta filter":
			return c.submitTreeMeta(p)
		case "task scope":
			scope := strings.TrimSpace(p.input.Value())
			if err := recall.ValidLedgerScope(scope); err != nil {
				c.treePrompt = p
				c.setNotice(err.Error())
				return nil
			}
			return c.promptTreeRootTask(scope)
		}
		if strings.HasPrefix(p.kind, "task ") {
			return c.mutateTreeTask(p.target, p.kind, p.input.Value())
		}
		return c.submitTreeKey(p)
	default:
		return p.update(msg)
	}
	return nil
}

func validTreeMemoryPath(path string) error {
	if strings.Contains(path, "/") {
		return errors.New("memory paths use dots, not slashes (/)")
	}
	return recall.ValidWritePath(path)
}

func (c *Cockpit) submitTreeKey(p *treePrompt) tea.Cmd {
	line := p.target
	path := p.input.Value()
	if err := validTreeMemoryPath(path); err != nil {
		c.treePrompt = p
		c.setNotice(err.Error())
		return nil
	}
	if p.kind != "move" {
		return c.startTreeEditor(treeEdit{base: &rafikiv1.MemoryRow{Path: path}, create: true})
	}
	client := c.client
	return c.treeMutation(func(ctx context.Context) treeMutationResult {
		_, err := client.MoveMemory(ctx, connect.NewRequest(&rafikiv1.MoveMemoryRequest{
			FromPath: line.path, ToPath: path,
			ExpectSourceId: &line.id,
		}))
		if connect.CodeOf(err) == connect.CodeFailedPrecondition {
			return treeMutationResult{err: fmt.Errorf("memory move source changed; press r to refresh")}
		}
		return treeMutationResult{err: err, retire: []string{line.id}, notice: "moved " + line.path + " to " + path}
	})
}

// ── the search rail ─────────────────────────────────────────────────────

// handleSearchKey is the search rail's keymap, consulted only while search is
// open and the rail holds focus. It reports whether it claimed the key;
// whatever it did not claim falls to the globals. It moves the way the agent
// rail does: up/down step the cursor, PgUp/PgDn page it, home/end jump to the
// first and last loaded row, → opens a row's child conversations and ← folds
// it or climbs to its parent. ⏎ switches to the conversation (see
// searchEnter). In typing mode (the state search opens in) printable text and
// backspace edit the query, ⏎ still switches to the row, and esc ends it; outside it plain keys are row
// verbs (`f` forks) and `/` resumes typing. Tab cycles the sort, and esc (with
// nothing being typed) or ^R or ^S leave search mode (restoring the agent rail
// exactly as it was).
//
// The agent rail's own cursor motion (the attention hops) is SWALLOWED here
// rather than performed: it would rewrite the agent rail's selection and move
// the focus subscription while the pane draws a browsed conversation, and
// nothing on screen would say so.
func (c *Cockpit) handleSearchKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd, bool) {
	k := c.keys
	switch {
	case key.Matches(msg, k.SearchToggle), key.Matches(msg, k.ToggleRail):
		return c, c.closeSearchTo(c.searchFrom), true
	case key.Matches(msg, k.Escape):
		// While editing, esc stops editing so the row verbs work; with nothing
		// typed there is no query to keep, so it leaves search as it always did.
		if c.searchTyping && c.search.query != "" {
			c.searchTyping = false
			return c, nil, true
		}
		return c, c.closeSearchTo(c.searchFrom), true
	case key.Matches(msg, k.SelectUp):
		return c, c.searchMove(-1), true
	case key.Matches(msg, k.SelectDown):
		return c, c.searchMove(+1), true
	case key.Matches(msg, k.ScrollPageUp):
		return c, c.searchMove(-c.railPage()), true
	case key.Matches(msg, k.ScrollPageDown):
		return c, c.searchMove(+c.railPage()), true
	case key.Matches(msg, k.ScrollTop):
		return c, c.searchMove(-c.search.cursor), true
	case key.Matches(msg, k.ScrollBottom):
		return c, c.searchMove(len(c.search.rows) - 1 - c.search.cursor), true
	case key.Matches(msg, k.FoldLeft):
		return c, c.searchFold(), true
	case key.Matches(msg, k.FoldRight):
		return c, c.searchExpand(), true
	case key.Matches(msg, k.Commit):
		return c, c.searchEnter(), true
	case key.Matches(msg, k.NextAttention), key.Matches(msg, k.PrevAttention),
		key.Matches(msg, k.HopPrev), key.Matches(msg, k.HopNext):
		return c, nil, true
	case key.Matches(msg, k.NextPane):
		// Tab cycles the sort here instead of moving focus: the search rail's
		// one compositional key is the sort, and shift+tab still leaves for the
		// input through cyclePane.
		return c, c.searchChanged(c.search.cycleSort()), true
	case c.searchTyping && msg.String() == "backspace":
		return c, c.searchBackspace(), true
	}
	if c.searchTyping {
		if msg.Text != "" {
			return c, c.searchType(msg.Text), true
		}
		return c, nil, false
	}
	switch {
	case msg.String() == "/":
		c.searchTyping = true
		return c, nil, true
	case key.Matches(msg, k.Fork):
		return c, c.searchFork(), true
	}
	return c, nil, false
}

// searchFork opens the create form as a fork of the conversation under the
// cursor, through the agent that owns it. A closed or exited agent forks as
// well as a live one: the daemon reads the fork source from the stored child
// row, so no conversation needs to be reopened first. A conversation no agent
// links to has nothing the daemon can name as a source, and says so rather
// than opening a form that cannot submit.
func (c *Cockpit) searchFork() tea.Cmd {
	row := c.search.cursorRow()
	if row == nil {
		return nil
	}
	l := row.l
	if l.GetChildId() == "" {
		c.setNotice("no agent is linked to this conversation, so it cannot be forked")
		return nil
	}
	// Search closes first: the spawn that follows hops to the new agent, and
	// that hop reads viewing(), which answers "none" while search is up. The
	// results are kept, so reopening search shows them again.
	closed := c.closeSearchTo(c.searchFrom)
	c.form = c.newSpawnForm()
	c.form.setForkFrom(l.GetChildId())
	c.form.inputs[fieldModel].SetValue(l.GetModel())
	c.form.refreshSuggestions(c.models[c.form.kind()], c.modelView)
	return tea.Batch(closed, c.fetchModelsCmd(c.form.kind()), textinput.Blink)
}

// handleSearchReadKey is the keymap while the keys are in a browsed
// transcript (searchReading): the same keys that scroll the transcript from
// the input pane scroll this one, esc or ⏎ hand the keys back to the search
// list, and ^S, ^R or ^B leave search altogether. Everything else falls to the
// globals and is then swallowed, so a stray letter edits no query the reader
// cannot see the cursor of.
func (c *Cockpit) handleSearchReadKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd, bool) {
	k := c.keys
	switch {
	case key.Matches(msg, k.SearchToggle), key.Matches(msg, k.ToggleRail):
		return c, c.closeSearchTo(c.searchFrom), true
	case key.Matches(msg, k.Escape), key.Matches(msg, k.Commit):
		c.searchReading = false
		return c, nil, true
	case key.Matches(msg, k.ScrollPageUp), key.Matches(msg, k.ScrollPageDown),
		key.Matches(msg, k.ScrollLineUp), key.Matches(msg, k.ScrollLineDown):
		return c, c.scrollSearch(msg), true
	case key.Matches(msg, k.ScrollTop), key.Matches(msg, k.ScrollBottom):
		return c, c.jumpTranscriptScroll(c.searchConv, key.Matches(msg, k.ScrollTop)), true
	case key.Matches(msg, k.NextAttention), key.Matches(msg, k.PrevAttention),
		key.Matches(msg, k.HopPrev), key.Matches(msg, k.HopNext):
		return c, nil, true
	}
	return c, nil, false
}

// scrollSearch forwards a scroll key to the browsed conversation's viewport,
// the way scrollFocused forwards one to the input pane's child. A browsed
// transcript is read-only, so a reader who cannot page it sees one screenful.
func (c *Cockpit) scrollSearch(msg tea.KeyPressMsg) tea.Cmd {
	return c.scrollTranscript(c.searchConv, msg)
}

func (c *Cockpit) scrollTranscript(id string, msg tea.KeyPressMsg) tea.Cmd {
	if id == "" {
		return nil
	}
	p := c.pane(id).displayPane()
	switch {
	case p.vp.AtTop() && key.Matches(msg, c.keys.ScrollLineUp, c.keys.ScrollPageUp):
		return c.pageTranscript(id, true)
	case p.vp.AtBottom() && key.Matches(msg, c.keys.ScrollLineDown, c.keys.ScrollPageDown):
		return c.pageTranscript(id, false)
	}
	var cmd tea.Cmd
	p.vp, cmd = p.vp.Update(msg)
	p.atBottom = p.vp.AtBottom()
	return cmd
}

func (c *Cockpit) jumpTranscriptScroll(id string, top bool) tea.Cmd {
	if id == "" {
		return nil
	}
	root := c.pane(id)
	if top {
		p := root.displayPane()
		if p.vp.AtTop() {
			return c.pageTranscript(id, true)
		}
		p.vp.GotoTop()
		p.atBottom = p.vp.AtBottom()
	} else {
		if b := root.scrollback; b != nil {
			b.navigation++ // an in-flight read must not pull End back into history
			b.page, b.reader = 0, nil
			b.trim()
		}
		root.vp.GotoBottom()
		root.atBottom = true
	}
	return nil
}

func (c *Cockpit) openSearch() tea.Cmd {
	if c.search == nil {
		c.search = newSearchRail()
	}
	c.searchFrom = c.focus
	c.searchOpen = true
	c.searchReading = false
	c.searchTyping = false
	cmds := []tea.Cmd{c.setFocus(focusRail), c.syncSearchPreview(true)}
	if req := c.search.resumeTop(); req != nil {
		cmds = append(cmds, c.searchPageCmd(*req))
	}
	return tea.Batch(cmds...)
}

// closeSearchTo leaves search mode and puts focus on p: searchFrom when the
// toggle or esc closes it, the input when a pane cycle or a commit does.
// Nothing the agent rail owns was touched while search was open, so restoring
// it is a flag flip. A preview tick armed for the search cursor is stale from
// this moment on.
func (c *Cockpit) closeSearchTo(p focusPane) tea.Cmd {
	if !c.searchOpen {
		return nil
	}
	c.searchOpen = false
	c.searchReading = false
	c.searchTyping = false
	c.searchSeq++
	return c.setFocus(p)
}

// searchType appends typed text to the query and re-arms the debounce.
func (c *Cockpit) searchType(text string) tea.Cmd {
	return c.searchChanged(c.search.setQuery(c.search.query + text))
}

// searchBackspace drops the query's last rune. An empty query has nothing to
// drop and changes nothing.
func (c *Cockpit) searchBackspace() tea.Cmd {
	r := []rune(c.search.query)
	if len(r) == 0 {
		return nil
	}
	return c.searchChanged(c.search.setQuery(string(r[:len(r)-1])))
}

// searchChanged arms the debounce for a query, sort or state change. The tick
// carries the gen AND the request the change returned: at fire time a gen
// that no longer matches means a newer change superseded this one and its
// own tick owns the request, so the stale one is ignored whole.
//
// The browsed transcript goes with the old rows: it answered the old question,
// and leaving it beside an empty rail would show one result set's conversation
// under another's query for the whole debounce plus RPC. The seq bump orphans
// any preview tick already armed.
func (c *Cockpit) searchChanged(req *searchPage) tea.Cmd {
	if req == nil {
		return nil
	}
	c.searchConv = ""
	c.searchSeq++
	gen := c.search.gen
	page := *req
	return tea.Tick(searchDebounce, func(time.Time) tea.Msg {
		return searchTickMsg{gen: gen, req: page}
	})
}

// searchMove shifts the search cursor; a move that runs the level out of
// loaded rows also fetches that level's next page.
func (c *Cockpit) searchMove(delta int) tea.Cmd {
	req := c.search.move(delta)
	cmd := c.syncSearchPreview(true)
	if req != nil {
		cmd = tea.Batch(c.searchPageCmd(*req), cmd)
	}
	return cmd
}

// searchExpand opens the row under the cursor, the agent rail's →. Its
// children are fetched the first time; the cursor does not move, so the
// browsed transcript stays where it is.
func (c *Cockpit) searchExpand() tea.Cmd {
	if req := c.search.expandCursor(); req != nil {
		return c.searchPageCmd(*req)
	}
	return nil
}

// searchFold is the agent rail's ←: fold the open row under the cursor, or
// climb to its parent, in which case the browsed transcript follows.
func (c *Cockpit) searchFold() tea.Cmd {
	if c.search.foldCursor() {
		return c.syncSearchPreview(true)
	}
	return nil
}

// searchEnter switches to the conversation under the cursor, the way the agent
// rail's ⏎ switches to an agent: a live agent is focused through the same hop,
// an exited one is resumed and then focused, and either way search ends with
// the keys in the input, where PgUp/PgDn/home/end and the arrows move through
// its transcript. A conversation with no agent to switch to (closed, or none
// linked) has nothing to hop to, so ⏎ hands the keys to its read-only
// transcript instead, with the same scroll keys; esc gives them back to the
// list. Opening a row's child conversations is → alone, so ⏎ never has two
// meanings.
func (c *Cockpit) searchEnter() tea.Cmd {
	row := c.search.cursorRow()
	if row == nil {
		return nil
	}
	l := row.l
	if l.GetChildId() != "" {
		switch l.GetState() {
		case rafikiv1.ConversationState_CONVERSATION_STATE_OPEN:
			return c.searchCommit(l, false)
		case rafikiv1.ConversationState_CONVERSATION_STATE_EXITED:
			return c.searchCommit(l, true)
		}
	}
	c.searchReading = true
	return nil
}

// searchCommit focuses (or resumes and focuses) the conversation's linked
// agent and ends search, landing in the state the agent rail's ⏎ lands in
// whatever pane search was opened from: that agent's transcript, keys in the
// input, no rail drawn beside them. It is the rail's own commit, so it uses
// the rail's own exit -- closeSearchTo first, because leaveRail asks viewing()
// which agent the pane is about to show and search mode answers "none".
func (c *Cockpit) searchCommit(l *rafikiv1.ConversationListing, resume bool) tea.Cmd {
	child := l.GetChildId()
	name := child
	if l.GetChildName() != "" {
		name = l.GetChildName()
	}
	var cmds []tea.Cmd
	if resume {
		c.setNotice("resuming " + name + "…")
		cmds = append(cmds, c.resumeCmd(child, name))
	}
	cmds = append(cmds, c.closeSearchTo(focusInput), c.hop(child), c.leaveRail())
	return tea.Batch(cmds...)
}

// syncSearchPreview readies the transcript pane for the row the search cursor
// rests on. A rest bumps the seq and arms the debounce, so a held arrow key
// costs one GetHistory at the final rest, not one per row swept past; a page
// landing (rest false) only arms when it moved the pane onto a conversation it
// was not already showing.
//
// A rest always re-arms, even for a conversation whose transcript is already in
// hand: the cached text is the initial paint, not a reason to keep showing a
// transcript that may have moved on since, and it is also what retries a fetch
// that failed. The in-flight mark is what stops two reads of one conversation.
func (c *Cockpit) syncSearchPreview(rest bool) tea.Cmd {
	id := c.search.selectedID()
	if id == "" {
		c.searchConv = ""
		return nil
	}
	if !rest && id == c.searchConv {
		return nil
	}
	if s := c.sessions[id]; s != nil {
		c.touch(id)
	}
	c.searchConv = id
	c.searchSeq++
	seq := c.searchSeq
	return tea.Tick(previewDebounce, func(time.Time) tea.Msg {
		return searchPreviewTickMsg{seq: seq}
	})
}

// searchPreviewSettle is the search preview's debounce firing.
func (c *Cockpit) searchPreviewSettle(seq int) tea.Cmd {
	if seq != c.searchSeq || !c.searchOpen {
		return nil // the cursor moved on, or search closed; a newer tick owns it
	}
	id := c.searchConv
	if id == "" || c.searchHistInFlight[id] {
		return nil
	}
	c.searchHistInFlight[id] = true
	return c.searchHistoryCmd(id)
}

// searchHistoryCmd loads a conversation's transcript by its own id, the way
// the search rail reads: conversation-keyed, so a conversation whose linked
// agent is closed, and which therefore names no child the cockpit knows,
// can still be read. The events carry no child identity on this path, which
// is what lets them apply into a session keyed by the conversation.
func (c *Cockpit) searchHistoryCmd(convID string) tea.Cmd {
	return func() tea.Msg {
		events, err := c.getTranscriptPage(convID, true, time.Time{})
		return searchHistoryMsg{convID: convID, events: events, err: err}
	}
}

// searchPageCmd issues one ListConversations the model asked for. gen, parent
// and cursor are captured before the closure runs: a query typed while the
// RPC is in flight bumps the gen, and applyPage drops the response whole.
func (c *Cockpit) searchPageCmd(p searchPage) tea.Cmd {
	gen := c.search.gen
	req := &rafikiv1.ListConversationsRequest{
		ParentConversationId: p.parent,
		Cursor:               p.cursor,
		Sort:                 c.search.sort,
		Query:                c.search.query,
		States:               c.search.states,
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		resp, err := c.client.ListConversations(ctx, connect.NewRequest(req))
		if err != nil {
			return searchPageMsg{gen: gen, parent: p.parent, err: err}
		}
		return searchPageMsg{gen: gen, parent: p.parent, resp: resp.Msg}
	}
}

// searchRow is the listing under the search cursor, or nil.
func (c *Cockpit) searchRow() *rafikiv1.ConversationListing {
	if c.search == nil {
		return nil
	}
	if r := c.search.cursorRow(); r != nil {
		return r.l
	}
	return nil
}

// searchRailView draws the search pane: the query line, then the visible
// rows windowed like the agent rail's, with the same two marker lines so a
// list taller than the pane says what is cut off.
func (c *Cockpit) searchRailView(width int) string {
	rows := c.search.rows
	top, vis := railWindow(len(rows), c.search.cursor, c.searchTop, c.bodyHeight()-1)
	c.searchTop = top
	text := renderSearchRail(rows[top:top+vis], c.search.query,
		c.search.sort, c.search.selectedID(), width,
		c.focus == focusRail && !c.searchReading, time.Now())
	if vis < len(rows) {
		// The query line is the pane's first line, not a row; the markers
		// bracket the row list below it. No style spans a newline here, so the
		// split is safe.
		lines := strings.Split(text, "\n")
		marked := make([]string, 0, len(lines)+2)
		marked = append(marked, lines[0], railMarker("↑", top))
		marked = append(marked, lines[1:]...)
		marked = append(marked, railMarker("↓", len(rows)-top-vis))
		text = strings.Join(marked, "\n")
	}
	return text
}

// searchTranscript renders the conversation under the search cursor, read
// only: a search row's transcript has no stream, no input, and no optimistic
// overlay. The cursor moves, the fetch lands, the pane shows what the daemon
// returned; typing goes to the committed agent as ever.
func (c *Cockpit) searchTranscript(width, height int) string {
	return c.readonlyTranscript(c.searchConv, width, height)
}

func (c *Cockpit) readonlyTranscript(id string, width, height int) string {
	if id == "" {
		return styleMeta.Render("No conversation under the cursor.")
	}
	s := c.sessions[id]
	if s == nil {
		if c.searchHistInFlight[id] {
			return styleMeta.Render("loading…")
		}
		return styleMeta.Render("No messages yet.")
	}
	root := c.pane(id)
	p := root.displayPane()
	lines := p.linesFor(root.displaySession(s), width, height, renderOpts{
		expandArgs:     c.expandArgs,
		drawImages:     c.drawImages(),
		smallIDs:       c.caps.smallIDs(),
		expandInjected: c.expandInjected,
		timeMode:       c.timeMode,
	}, c.overlayFor(""))
	if lines != nil {
		c.syncViewport(p, lines)
	}
	conv := p.vp.View()
	if strings.TrimSpace(ansi.Strip(conv)) == "" {
		if root.displaySession(s) != s {
			return styleMeta.Render("No displayable messages on this history page.")
		}
		conv = styleMeta.Render("No messages yet; this conversation has no recorded turns.")
	}
	return conv
}

// applyClipboardPaste stages what ^V read. An image stages exactly like a
// pasted path (same stagedAttachment, same cap, same notice shape), and the
// token is what the model reads naming the bytes beside it. Tokens NUMBER
// across pastes ([Image #1], [Image #2]) so a model can be told "the second
// image": two identical [clipboard.png] tokens could not be told apart.
// Text re-enters handlePaste so CRLF normalization and folding apply
// unchanged. A failed read is a notice, never an error dialog: ^V must be
// safe to press on spec.
func (c *Cockpit) applyClipboardPaste(msg clipboardPasteMsg) tea.Cmd {
	if msg.err != nil {
		c.setNotice("clipboard: " + msg.err.Error())
		return nil
	}
	if len(msg.data) > 0 {
		if len(msg.data) > maxAttachmentBytes {
			c.setNotice("clipboard image is " + humanBytes(int64(len(msg.data))) +
				"; the limit is " + humanBytes(maxAttachmentBytes))
			return nil
		}
		att := stagedAttachment{
			token:     "[Image #" + itoa(int64(len(c.attachments)+1)) + "]",
			notice:    "attached image #" + itoa(int64(len(c.attachments)+1)) + " (" + humanBytes(int64(len(msg.data))) + ")",
			mediaType: msg.mediaType,
			data:      msg.data,
		}
		c.attachments = append(c.attachments, att)
		c.ta.InsertString(att.token)
		c.setNotice(att.notice)
		return nil
	}
	return c.handlePaste(msg.text)
}

// clearInput empties the box. The folded pastes and staged attachments go
// with it: their tokens are what referred to them, and leaving the text behind
// would attach it to the next prompt that happened to contain a matching token.
func (c *Cockpit) clearInput() {
	c.ta.Reset()
	c.pastes = nil
	c.attachments = nil
}

// killLine empties the cursor's line, whichever column the cursor is in. On a
// line that is already empty it removes the line above instead, so repeating
// it unrolls the input one line at a time. The box counts as cleared, tokens
// and all, once nothing is left in it.
func (c *Cockpit) killLine() {
	kill := tea.KeyPressMsg{Code: 'u', Mod: tea.ModCtrl}
	lineEmpty := func() bool {
		return c.ta.LineCount() == 0 || strings.Split(c.ta.Value(), "\n")[c.ta.Line()] == ""
	}
	c.ta.CursorEnd()
	if lineEmpty() {
		if c.ta.Line() == 0 {
			return
		}
		// At column 0 the textarea's own kill joins this empty line onto the
		// one above, which leaves the cursor at the end of that line.
		c.ta, _ = c.ta.Update(kill)
		c.ta.CursorEnd()
	}
	if !lineEmpty() {
		c.ta, _ = c.ta.Update(kill)
	}
	if c.ta.Value() == "" {
		c.pastes = nil
		c.attachments = nil
	}
}

// pasteToModal delivers a bracketed paste to the text field of whichever modal
// is up, following handleKey's precedence exactly.
//
// A paste is not a keystroke: bubbletea decodes bracketed paste into tea.PasteMsg,
// which never reaches handleKey, so every paste used to fall straight through to
// the prompt box BEHIND the modal — and when the pane focus was the rail,
// handlePaste's own focusInput guard dropped it instead. That is why typing into
// the create form's name row worked and ⌘V into it did nothing.
//
// owned=false means no modal is up, so the paste takes its ordinary path into the
// prompt box. A modal with no text field of its own (the sort band, the executor
// browser, a one-key ask) swallows the paste rather than letting it land in a box
// the user cannot see — the same rule handleKey applies to every key.
func (c *Cockpit) pasteToModal(content string) (tea.Cmd, bool) {
	if content == "" {
		return nil, false
	}
	switch {
	case c.claudeTools != nil:
		return c.claudeTools.paste(content), true
	case c.agentTools != nil:
		return c.agentTools.paste(content), true
	case c.questions != nil:
		if c.questions.step == questionsTyping {
			var cmd tea.Cmd
			c.questions.input, cmd = c.questions.input.Update(tea.PasteMsg{Content: content})
			return cmd, true
		}
		return nil, true
	case c.questionsAsk != nil:
		return nil, true
	case c.tree != nil:
		if c.treePrompt != nil {
			return c.treePrompt.update(tea.PasteMsg{Content: content}), true
		}
		return nil, true
	case c.secrets != nil:
		return c.secrets.paste(content), true
	case c.context != nil:
		// The context pane has no text field: swallow the paste rather than
		// let it land in the input behind the modal.
		return nil, true
	case c.query != nil, c.execPicker != nil:
		return nil, true
	case c.picker != nil:
		return c.picker.paste(content, c.modelView), true
	case c.presets != nil:
		cmd := c.presets.paste(content)
		if !c.presets.busy {
			if f := c.presets.form; f != nil && (f.focus == presetFieldExecutor || f.focus == presetFieldClaudeToolsDir) {
				// Pasting an executor or the tools directory changes a value the
				// planned-spawn answer depends on, exactly as typing it does.
				cmd = tea.Batch(cmd, c.presetClaudeToolsPlanAsk(f, false))
			}
		}
		return cmd, true
	case c.compactAsk != nil:
		return nil, true
	case c.form != nil:
		cmd := c.form.paste(content, c.models[c.form.kind()], c.modelView)
		if c.form.focus == fieldExecutor || c.form.focus == fieldCwd {
			// Pasting a cwd or executor changes a value the planned-spawn
			// answer depends on, exactly as typing it does.
			cmd = tea.Batch(cmd, c.claudeToolsPlanAsk(false))
		}
		return cmd, true
	case c.budgetForm != nil:
		return c.budgetForm.paste(content), true
	case c.settingsForm != nil:
		return c.settingsForm.paste(content), true
	case c.renameForm != nil:
		var cmd tea.Cmd
		c.renameForm.input, cmd = c.renameForm.input.Update(tea.PasteMsg{Content: content})
		return cmd, true
	case c.tagForm != nil:
		var cmd tea.Cmd
		c.tagForm.input, cmd = c.tagForm.input.Update(tea.PasteMsg{Content: content})
		return cmd, true
	case c.endAsk != nil, c.resumeAsk != nil:
		return nil, true
	}
	return nil, false
}

// handlePaste folds a large paste into a token rather than unrolling it.
//
// Pasting the SAME content again expands its token in full — the second paste
// is how you say you actually wanted to see it, and it costs no key of its own.
// With the token gone from the box the content is simply inserted.
func (c *Cockpit) handlePaste(content string) tea.Cmd {
	if c.focus != focusInput || content == "" {
		return nil
	}
	content = normalizeNewlines(content)
	// A dragged image is a PATH, not bytes: a terminal never sends image data
	// through a bracketed paste. Dropping a file from Finder pastes its path,
	// which is the only way an image reaches this box today.
	if att, handled := c.attachIfImagePath(content); handled {
		// handled covers the rejections too — too large, unreadable — which
		// have already set their own notice. Only a real read stages anything.
		if len(att.data) > 0 {
			c.attachments = append(c.attachments, att)
			c.ta.InsertString(att.token)
			c.setNotice(att.notice)
		}
		return nil
	}
	lines := strings.Count(content, "\n") + 1
	if lines <= pasteLineThreshold && len(content) <= pasteCharThreshold {
		c.ta.InsertString(content)
		return nil
	}
	for _, p := range c.pastes {
		if p.text != content {
			continue
		}
		// Expand the token in place; inserting beside it would send the
		// text twice, since the token expands again at send.
		if v := c.ta.Value(); strings.Contains(v, p.token) {
			c.ta.SetValue(strings.Replace(v, p.token, content, 1))
			c.setNotice("")
			return nil
		}
		c.ta.InsertString(content)
		return nil
	}
	// Describe it in the unit that made it too big: "1 lines" tells a reader
	// nothing about a 40KB paste that happens to contain no line breaks.
	size := itoa(int64(lines)) + " lines"
	if lines == 1 {
		size = itoa(int64(len(content))) + " chars"
	}
	token := "[pasted #" + itoa(int64(len(c.pastes)+1)) + ": " + size + "]"
	c.pastes = append(c.pastes, pastedText{token: token, text: content})
	c.ta.InsertString(token)
	c.setNotice("paste folded — paste again to insert it in full")
	return nil
}

// normalizeNewlines folds CRLF and bare CR to LF.
//
// A terminal sends CARRIAGE RETURNS for the line breaks inside a bracketed
// paste, and ultraviolet's paste buffer keeps them verbatim: a bare \r decodes
// as a KeyEnter press whose Text is empty, so the raw byte is appended. So the
// pasted content genuinely contains no \n at all, counting lines by \n
// returned 1 for a forty-line paste, and every real ⌘V of multi-line text
// sailed under the threshold and unrolled into the box. Verified over a pty:
// CRLF and LF folded, CR-only did not.
//
// Normalizing here also fixes what gets SENT — an agent should not receive a
// prompt whose line breaks are carriage returns.
func normalizeNewlines(s string) string {
	if !strings.ContainsRune(s, '\r') {
		return s
	}
	s = strings.ReplaceAll(s, "\r\n", "\n")
	return strings.ReplaceAll(s, "\r", "\n")
}

// expandPastes puts the folded text back before the prompt leaves. A token the
// user deleted takes its paste with it, which is the whole point of a token
// you can select and remove.
func (c *Cockpit) expandPastes(text string) string {
	for _, p := range c.pastes {
		text = strings.ReplaceAll(text, p.token, p.text)
	}
	return text
}

func (c *Cockpit) scrollFocused(msg tea.KeyPressMsg) tea.Cmd {
	return c.scrollTranscript(c.focused(), msg)
}

// modeForKey maps an input-pane keystroke to a send mode.
//
// The KEY picks the mode; nothing infers one from agent state. ⏎ is a STEER,
// which the daemon resolves into "inject into the running turn" or "run as the
// next turn" (fundi.HandleSteerWithAttachments), so it means send-or-steer
// without the client having to know which. ⌥⏎ is a PROMPT, which is queueing and
// nothing else.
//
// It used to be the other way round with a sendModeFor() in between: ⏎ sent a
// PROMPT and a status check upgraded it to a STEER when the rail reported the
// child mid-turn. That left a window — a rail a few events behind, or a status
// rail.Working does not count (a script's "running", batch_wait, blocked_ui) —
// where ⏎ silently queued instead of steering, which is precisely the case a
// user presses ⏎ to avoid. The daemon already knows whether a turn is running;
// asking it, by sending the steer, is one less thing to be wrong.
//
// It reads the BINDINGS rather than switching on key strings. It used to carry
// its own copy of them, which is the drift footerHints was already rewritten to
// avoid: a keymap change had to be made in two places and only one of them
// failed a test.
func (c *Cockpit) modeForKey(msg tea.KeyPressMsg) rafikiv1.SendMode {
	switch {
	case key.Matches(msg, c.keys.Send):
		return rafikiv1.SendMode_SEND_MODE_STEER
	case key.Matches(msg, c.keys.Queue):
		return rafikiv1.SendMode_SEND_MODE_PROMPT
	case key.Matches(msg, c.keys.Abort):
		return rafikiv1.SendMode_SEND_MODE_ABORT
	}
	return rafikiv1.SendMode_SEND_MODE_UNSPECIFIED
}

// slashOverride keeps a slash command out of the steer path.
//
// A command line is a command to the DAEMON, not a message to the agent, and
// the daemon only classifies one in PROMPT mode (handleSlashCommand,
// cmd/rafikid/slash_commands.go, which returns early for any other mode) — so
// "STEER is never a command" is a rule about text aimed at the model mid-turn,
// and it is what stops relayed or daemon-pushed text from running lifecycle
// verbs. Sending ⏎'s steer for "/exit" would therefore deliver the literal
// string to the model instead of killing the child.
//
// So the command goes as a prompt whichever key was pressed, and the two keys
// still differ for every line that is not a registered command. ABORT is left
// alone: esc with "/exit" in the box is still "stop the turn".
func (c *Cockpit) slashOverride(mode rafikiv1.SendMode, text string) rafikiv1.SendMode {
	if mode != rafikiv1.SendMode_SEND_MODE_STEER {
		return mode
	}
	if _, _, ok := slashcmd.Parse(text); ok {
		return rafikiv1.SendMode_SEND_MODE_PROMPT
	}
	return mode
}

// send submits to the focused child.
func (c *Cockpit) send(mode rafikiv1.SendMode, text string) tea.Cmd {
	return c.sendWith(mode, text, nil)
}

// sendWith submits to the focused child, carrying any staged attachments.
func (c *Cockpit) sendWith(mode rafikiv1.SendMode, text string, images []stagedAttachment) tea.Cmd {
	return c.sendTo(c.focused(), mode, text, images)
}

// sendTo submits to child, carrying any staged attachments.
//
// Images go FIRST in the block list, matching llm.UserContent: the common shape
// is a screenshot followed by a question about it, and a model attends better
// to an image that precedes the text asking about it.
func (c *Cockpit) sendTo(child string, mode rafikiv1.SendMode, text string, images []stagedAttachment) tea.Cmd {
	if child == "" {
		return nil
	}
	req := &rafikiv1.SendRequest{ChildId: child, Mode: mode}
	// attempt is the local optimistic send this RPC settles, 0 when the send
	// gets no overlay row at all (an abort, or a slash command the daemon
	// consumes without recording a message).
	var attempt uint64
	if mode != rafikiv1.SendMode_SEND_MODE_ABORT {
		// An attachment alone is a message. Requiring text would mean a
		// screenshot with nothing to say could not be sent at all.
		if strings.TrimSpace(text) == "" && len(images) == 0 {
			return nil
		}
		for _, img := range images {
			req.Blocks = append(req.Blocks, &rafikiv1.ContentBlock{
				Index: int32(len(req.Blocks)),
				Block: &rafikiv1.ContentBlock_Image{Image: &rafikiv1.ImageBlock{
					MediaType: img.mediaType, Data: img.data,
				}},
			})
		}
		if text != "" {
			req.Blocks = append(req.Blocks, &rafikiv1.ContentBlock{
				Index: int32(len(req.Blocks)),
				Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}},
			})
		}
		// A slash command is consumed by the daemon: /clear and /exit produce no
		// user_message to acknowledge the echo, so a pending line would never
		// clear. slashOverride sends one as a PROMPT whatever key was pressed,
		// so the mode clause only guards a caller that bypassed it.
		if _, _, slash := slashcmd.Parse(text); !slash || mode != rafikiv1.SendMode_SEND_MODE_PROMPT {
			// The acknowledgement mode is captured HERE, before the RPC: the
			// inbox id a claude row is acknowledged by only arrives with the
			// response, and until it does the row must already be committed to
			// the receipt path (see ackMode).
			attempt = c.optimistic.add(child, c.ackModeFor(child), text, images)
		}
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		resp, err := c.client.Send(ctx, connect.NewRequest(req))
		if err != nil {
			return sendFailedMsg{err: err, childID: child, mode: mode, text: text, images: images, attempt: attempt}
		}
		return sendAcceptedMsg{childID: child, attempt: attempt, inboxID: resp.Msg.GetMessageId()}
	}
}

// hop changes focus. It closes the old focus stream, WATERMARKS the child being
// left, keeps its transcript, and opens the new child's stream from wherever
// that session's cursor left off -- so only the delta replays.
func (c *Cockpit) hop(childID string) tea.Cmd {
	if childID == "" {
		return nil
	}
	c.reveal(childID)
	// The rail cursor follows the commit. Every caller of hop has just decided
	// this is the agent to look at -- ⏎ on a previewed row, an attention jump, a
	// freshly spawned child -- so leaving the cursor behind means the next visit
	// to the rail lands on a row nobody chose, and `x`/`b`/`r` act on it.
	// Setting it before the no-op return keeps a re-commit to the already
	// focused child moving the cursor too.
	c.selected = childID
	c.selectedSeq++
	if childID == c.focused() {
		return nil
	}
	if old := c.focused(); old != "" {
		if s := c.sessions[old]; s != nil && s.HasCursor {
			c.rail.MarkRead(old, s.Cursor)
		}
	}
	// The old stream is stopped by startFocus, which owns the subscription
	// slot; see its doc.

	c.rail.SetFocus(childID)
	// No renderer reset: each child owns its renderer (see pane.go), so there
	// is no shared cache to invalidate and the target's cached work survives.
	return tea.Batch(c.openFocus(childID), c.fetchTasks(childID))
}

// openFocus starts the focus subscription for childID, creating its session if
// needed. It has no identity guard, which is the whole reason it is separate
// from hop: the seed path focuses a child and then needs its stream opened,
// and previewSettle calls it for whatever row the cursor rests on.
//
// A session with nothing in it fetches the conversation from GetHistory FIRST
// and opens its stream in the reply. The event log begins whenever the event
// plane was deployed, so it is not, and was never meant to be, the transcript:
// conversations.conversation_message holds every message and GetHistory
// already serves it in this exact vocabulary. A cockpit that read only the log
// showed nothing at all for a conversation older than the log -- which is
// every conversation that existed when the cockpit was written.
func (c *Cockpit) openFocus(childID string) tea.Cmd {
	s := c.sessions[childID]
	if s == nil {
		s = session.New(childID)
		c.sessions[childID] = s
	}
	c.touch(childID)

	if c.focusChild == childID {
		// Already the subscription's owner and live-current: reopening would
		// stop and restart the stream for nothing. This is what makes ⏎ on the
		// previewed row free.
		if s.HasCursor {
			c.rail.MarkRead(childID, s.Cursor)
		}
		return nil
	}

	// The footer must describe the child now in focus, not whatever the
	// previously focused child last reported -- c.status is a single global
	// field and nothing else resets it on a focus change. The rail's Node is
	// the source: it is kept current by Seed and by every status-bearing
	// event, independent of whether this session's own stream has caught up.
	c.status = ""
	if n, ok := c.rail.Get(childID); ok && n.Status != "" {
		c.status = "agent: " + n.Status
	}

	if len(s.Blocks) == 0 && !s.HasCursor {
		return c.fetchHistoryOnce(childID)
	}
	// Already read once: resume the log from where this session left off. Its
	// history is in hand and re-fetching it would re-render the transcript on
	// every hop. Focusing it is reading it -- clear whatever badge it carried
	// from before this hop, rather than waiting on a live event that may never
	// come if the child stays quiet.
	c.rail.MarkRead(childID, s.Cursor)
	c.startFocus(childID, s.Cursor)
	return nil
}

// historyCmd loads the persisted conversation.
//
// The log head is captured BEFORE the fetch and carried through so the stream
// resumes from it. Taking it afterwards instead would drop any turn that
// landed while the fetch was in flight; taking it before can at worst show one
// turn twice, and a duplicate is visible while a gap is silent.
func (c *Cockpit) historyCmd(childID string) tea.Cmd {
	after := int32(-1)
	if n, ok := c.rail.Get(childID); ok {
		after = n.Latest
	}
	return func() tea.Msg {
		events, err := c.getTranscriptPage(childID, false, time.Time{})
		return historyMsg{childID: childID, after: after, events: events, err: err}
	}
}

// seedResultFromSummary appends a top-level agent's stored verdict as a
// KindResult block when the fetched transcript does not already carry one.
//
// A result recorded while this client was not watching reaches the pane only
// as a ScriptReport event on the child's durable event log — and the focus
// stream resumes at the watermark captured before the history fetch, so that
// event is never replayed to a client that attached afterwards. A non-script
// child's history fetch reads conversation rows, which never include the
// report. ChildSummary.result is the daemon's stored copy of the latest
// verdict (cleared when the child's next turn starts), and the rail row
// carries it from ListChildren. Only a top-level child publishes its result
// this way: a parented child's rides its parent's settle fragment, so the
// parentless check mirrors the daemon's publication rule and a parented child
// never grows a result block that no live event would ever have produced.
func (c *Cockpit) seedResultFromSummary(childID string, s *session.Session) {
	n, ok := c.rail.Get(childID)
	if !ok || n.ParentID != "" || n.Result == "" {
		return
	}
	s.AppendResult(n.Result)
}

// startFocus opens the subscription for childID resuming after ordinal.
//
// -1 rather than 0 for a fresh session: ordinal 0 is a real event and the
// log's Read is exclusive on afterOrdinal, so 0 would skip the first event.
//
// startFocus OWNS the one subscription slot: whatever stream is open is
// stopped first. That is what lets the subscription follow the view (browsing
// moves it, ⏎/esc move it back) without ever running two -- the per-keystroke
// churn the rail cursor exists to avoid stays avoided by the rest-gating in
// previewSettle, not by refusing to move.
func (c *Cockpit) startFocus(childID string, after int32) {
	if c.stopFocus != nil {
		c.stopFocus()
		c.stopFocus = nil
	}
	c.focusChild = childID
	c.stopFocus = streams.StartFocus(context.Background(), c.cfg, childID,
		&rafikiv1.EventCursor{Ordinals: map[string]int32{childID: after}}, c.focusCh)
}

// touch marks childID most-recently-used and evicts past maxSessions.
func (c *Cockpit) touch(childID string) {
	for i, id := range c.lru {
		if id == childID {
			c.lru = append(c.lru[:i], c.lru[i+1:]...)
			break
		}
	}
	c.lru = append(c.lru, childID)
	for len(c.lru) > maxSessions {
		victim := c.lru[0]
		c.lru = c.lru[1:]
		if victim == c.focused() || victim == c.viewing() || victim == c.focusChild ||
			(c.searchOpen && victim == c.searchConv) {
			// Never evict what the user is looking at -- the focused child, the
			// row under the cursor while the rail holds focus, the child the
			// subscription is on (the same one a tick after a cursor move), or the
			// conversation the search pane is showing: an eviction under a live
			// session would strand its stream, and under a browsed one it would
			// empty the pane until the cursor moved. A browsed conversation is
			// otherwise evictable like any session, which is what keeps a long
			// browsing session from holding every transcript it passed.
			c.lru = append([]string{victim}, c.lru...)
			break
		}
		delete(c.sessions, victim)
		c.evictPane(victim)
	}
}

// neighbour returns the child delta rows away in display order.
// setFocus moves the ring and carries the textarea's focus state with it.
//
// EVERY focus change goes through here, which is the point: the textarea must
// be focused to accept a key at all, and must be blurred whenever another pane
// owns the keys or it blinks a cursor in an input that is ignoring you. Two
// separate things have to agree on every transition, so there is exactly one
// place that can set them.
func (c *Cockpit) setFocus(p focusPane) tea.Cmd {
	c.focus = p
	if p == focusRail && c.selected == "" {
		c.selected = c.focused()
	}
	if p != focusInput {
		c.ta.Blur()
		return nil
	}
	return c.ta.Focus()
}

// railVisible reports whether the rail is drawn at all right now — railCols'
// visibility rule without the modal clause (a modal owns every key before
// handleKey ever reaches a focus change, so the clause is moot here) and
// without the width math. The focus ring must never hold a pane this returns
// false for: focus resting on something invisible is a cockpit that looks
// stuck, keys going somewhere nothing on screen explains.
func (c *Cockpit) railVisible() bool {
	// Search mode draws the rail column on its own say-so: it is a mode the
	// user asked for, not a look the agent rail's rules decide, and an empty
	// search rail still has a query line worth a column.
	if c.searchOpen {
		return true
	}
	// Len() >= 1 on both sides: a peek set while the rail had a row must not
	// keep drawing an empty column after that row closed out of the rail.
	return !c.railHidden && (c.rail.Len() >= 2 || (c.railPeek && c.rail.Len() >= 1))
}

// cyclePane advances focus by delta, skipping the rail when it is not drawn.
//
// A delta of 0 re-validates the current focus without moving, which is what
// hiding the rail needs: ctrl+b is global and can fire while the rail holds
// focus, and focus left on an invisible pane is how a modal UI traps someone.
func (c *Cockpit) cyclePane(delta int) tea.Cmd {
	// ⇥ REVEALS a hidden rail rather than doing nothing. Hiding it is about
	// screen space, not about giving up the ability to switch agents, and a
	// dead ⇥ reads as a broken key. "Hidden" is railVisible's question, not
	// just the flag: below two rows the rail is hidden by DEFAULT, and the
	// peek is what makes a one-row rail renderable at all. A reveal always
	// lands focus ON the rail, never on a pane still invisible. An EMPTY rail
	// has nothing to reveal, and a dead ⇥ there is a trap -- esc out of the
	// create form would otherwise leave no key but ^R that leads anywhere.
	if delta != 0 && c.rail.Len() == 0 && !c.searchOpen {
		// Search mode is exempt: its rail column is a mode the user asked for,
		// and ⇥ there means the input, not the thing an empty agent list leads
		// to.
		return c.openSpawnForm()
	}
	if delta != 0 && c.rail.Len() >= 1 && !c.railVisible() {
		c.railHidden = false
		c.railPeek = true
		return c.setFocus(focusRail)
	}
	order := []focusPane{focusInput, focusRail}
	if !c.railVisible() {
		order = []focusPane{focusInput}
	}
	idx := 0
	found := false
	for i, p := range order {
		if p == c.focus {
			idx, found = i, true
			break
		}
	}
	if !found {
		// Current focus is not in the ring at all (the rail, just hidden).
		// Fall to input rather than guessing a neighbour.
		if delta == 0 {
			return c.setFocus(focusInput)
		}
		idx = 0
	}
	idx = (idx + delta + len(order)) % len(order)
	if c.focus == focusRail && order[idx] == focusInput {
		if c.searchOpen {
			// Leaving the search rail for the input ends search mode, and it leaves
			// it the way every rail exit does: through leaveRail, which hides the
			// agent rail. Restoring it as the flag it was would draw the agent rail
			// beside a focused input, the ambiguous state the two-mode rule exists
			// to prevent. closeSearchTo runs FIRST because leaveRail asks viewing()
			// which agent the pane is about to show.
			return tea.Batch(c.closeSearchTo(focusInput), c.leaveRail())
		}
		// Leaving the rail hands the keys back through leaveRail, which also
		// returns the subscription to the committed agent -- the same round
		// trip esc makes, so ⇥ out of a peeked rail closes the peek like its
		// doc says rather than stranding the stream on the browsed row.
		return c.leaveRail()
	}
	return c.setFocus(order[idx])
}

// leaveRail returns focus to the input and HIDES the rail. Every exit from the
// rail goes through here -- esc, ⏎ (after hop has already made the committed
// agent the viewed one), ⇥ out of the ring -- because whichever way the user
// leaves, the pane they are about to look at is the committed agent's and its
// stream must be the one running. A no-op when the subscription never left.
//
// The hide is unconditional because the cockpit is meant to hold two modes and
// nothing between them: BROWSE (rail on screen AND focused) and TALK
// (full-width transcript, keys in the input). A rail left drawn beside an
// unfocused input is the state that made focus ambiguous -- a cursor parked on
// a row nobody is addressing -- so browsing is an overlay that any exit takes
// down. ⇥ or ^R brings it back; ^R is the only way to hold it up unfocused,
// and even that pin ends at the next visit to the rail.
func (c *Cockpit) leaveRail() tea.Cmd {
	c.railHidden = true
	c.railPeek = false
	cmd := c.setFocus(focusInput)
	if v := c.viewing(); v != "" && v != c.focusChild {
		cmd = tea.Batch(cmd, c.openFocus(v))
	}
	return cmd
}

// moveSelection moves the rail cursor by delta without hopping, and readies
// the pane for the row it landed on (see previewCmd).
//
// Clamped, where neighbour() wraps. Wrapping is what the attention jump does,
// and two bindings that both wrap are indistinguishable in use. An empty
// selection starts from the focused child, so tabbing into the rail begins
// where you are looking rather than at the top.
func (c *Cockpit) moveSelection(delta int) tea.Cmd {
	return c.selectRow(func(idx, _ int) int { return idx + delta })
}

// selectRow moves the cursor to the row pick chooses from (current index,
// row count), clamped to the list, with the same preview and seq bump as any
// other cursor move.
func (c *Cockpit) selectRow(pick func(idx, rows int) int) tea.Cmd {
	nodes := c.railNodes()
	if len(nodes) == 0 {
		return nil
	}
	if c.selected == "" {
		c.selected = c.focused()
	}
	idx := 0
	for i, n := range nodes {
		if n.ChildID == c.selected {
			idx = i
			break
		}
	}
	idx = min(max(pick(idx, len(nodes)), 0), len(nodes)-1)
	c.selected = nodes[idx].ChildID
	c.selectedSeq++
	return c.previewCmd(c.selected)
}

// previewCmd readies the conversation pane for childID and returns the work
// still owed, or nil.
//
// A transcript already in hand -- focused earlier, or previewed before -- is
// rendered straight from cache with no RPC, and DISPLAYING it is reading it:
// the badge clears up to what the pane will actually show. A child with
// nothing in hand gets a DEBOUNCED fetch (previewDebounce): GetHistory over a
// whole conversation is not a query to fire per row of a held-arrow sweep.
//
// Either way, if the subscription is not already on this child, the tick moves
// it there once the cursor rests: the preview is LIVE, fed through the same
// single subscription slot hop uses, so a working agent's pane tracks it at
// delta granularity. What keeps that from being one stream move per keystroke
// is the rest gate in previewSettle -- not a refusal to move.
func (c *Cockpit) previewCmd(childID string) tea.Cmd {
	if childID == "" {
		return nil
	}
	if s := c.sessions[childID]; s != nil && (len(s.Blocks) > 0 || s.HasCursor) {
		c.touch(childID)
		if s.HasCursor {
			c.rail.MarkRead(childID, s.Cursor)
		}
	}
	if c.viewing() == c.focusChild {
		return nil // the subscription is already on this child
	}
	return tea.Tick(previewDebounce, func(time.Time) tea.Msg {
		return previewTickMsg{seq: c.selectedSeq}
	})
}

// previewSettle is the debounce firing: the cursor has rested on a row, so
// make the pane's child the subscription's child.
//
// The seq check is the rest gate. Ticks queue one per keystroke; only the one
// armed under the CURRENT selection acts, so a held arrow key sweeps the
// cursor across the fleet without moving a single stream, and the row the
// cursor finally rests on gets exactly one move. This -- not a refusal to
// subscribe -- is what keeps browsing off the per-keystroke churn the rail
// cursor was introduced to avoid: a subscription costs O(1) to move and
// O(delta) to feed, where a re-read of the transcript would cost the whole
// conversation per event.
func (c *Cockpit) previewSettle(seq int) tea.Cmd {
	if seq != c.selectedSeq {
		return nil // the cursor moved again; a newer tick owns the rest
	}
	if c.focus != focusRail || c.selected == "" {
		return nil
	}
	if v := c.viewing(); v != "" && v != c.focusChild {
		// fetchTasks for parity with hop: the task box follows viewing(), and a
		// browsed agent with a ledger must show it, not an empty box until a
		// task_* event happens to complete.
		return tea.Batch(c.openFocus(v), c.fetchTasks(v))
	}
	return nil
}

// fetchHistoryOnce issues the transcript fetch for childID unless one is
// already in flight for it. History is not deduplicated -- ApplyHistory
// deliberately bypasses the ordinal cursor because the two ordinal spaces are
// unrelated -- so two responses for one child would append every block twice.
// openFocus is the only fetch issuer; historyMsg clears the flag on arrival.
//
// A SCRIPT child has no conversation to read: GetHistory resolves its rows
// through conversation_message, and a script has none, so there is nothing to
// fetch. Its pane backfills from the durable event log -- which the focus
// stream is already reading in the same ordinal space -- by opening the
// subscription from ordinal -1, replaying the log whole before it follows
// live. That is the same fallback the ordinary path's error branch takes,
// minus the pointless GetHistory round trip and its error status line. The
// in-flight flag is cleared rather than left set: no historyMsg will arrive
// to clear it, and a later visit to a still-empty script pane must be able to
// reopen the replay.
func (c *Cockpit) fetchHistoryOnce(childID string) tea.Cmd {
	if c.historyInFlight[childID] {
		return nil
	}
	c.historyInFlight[childID] = true
	if n, ok := c.rail.Get(childID); ok && n.Kind == "script" {
		delete(c.historyInFlight, childID)
		c.startFocus(childID, -1)
		return nil
	}
	return c.historyCmd(childID)
}

func (c *Cockpit) neighbour(delta int) string {
	nodes := c.railNodes()
	if len(nodes) == 0 {
		return ""
	}
	idx := 0
	for i, n := range nodes {
		if n.ChildID == c.focused() {
			idx = i
			break
		}
	}
	return nodes[(idx+delta+len(nodes))%len(nodes)].ChildID
}

// successor is the row the cursor lands on when id leaves the rail: the one
// that slides into its place, or the last row when id was at the bottom, so
// closing a row never moves the cursor anywhere but where the row was.
// neighbour is no substitute: it counts from the committed agent, not from id.
func (c *Cockpit) successor(id string) string {
	nodes := c.railNodes()
	for i, n := range nodes {
		if n.ChildID != id {
			continue
		}
		switch {
		case i+1 < len(nodes):
			return nodes[i+1].ChildID
		case i > 0:
			return nodes[i-1].ChildID
		}
	}
	return ""
}

// shutdown stops both streams. Safe to call more than once.
func (c *Cockpit) shutdown() {
	// ^R and ^V/^T change the query without ever opening the panel, so exit is
	// the other commit point.
	saveModelView(c.profileName, c.modelView)
	if c.stopFocus != nil {
		c.stopFocus()
		c.stopFocus = nil
	}
	if c.stopRail != nil {
		c.stopRail()
		c.stopRail = nil
	}
	c.questionView.cancel()
	// The optimistic overlay goes with the process: nothing will ever
	// acknowledge a send this cockpit issued, and keeping it would only make
	// an exit look like a partial one.
	c.optimistic = newOptimisticLedger(time.Now)
}

// ── View ────────────────────────────────────────────────────────────────────

// bodyHeight and convWidth are the conversation pane's dimensions. Extracted
// so the viewport and the layout cannot disagree about the space available —
// they were inline in View and the viewport needs the same numbers.
// bodyHeight is what is left after the chrome, and the input box is part of
// the chrome that MOVES: it grows with the prompt, so a fixed subtraction
// would overlap the transcript by exactly the rows the box gained.
//
// The three fixed rows are the divider, the status line and the footer.
// taskBoxLines is the viewed agent's box (the previewed one while browsing),
// or nil. Computed in one place so bodyHeight and View cannot disagree about
// how tall it is -- a fixed subtraction overlaps the transcript by exactly the
// rows the box gains, and stays invisible until someone hits the case.
func (c *Cockpit) taskBoxLines() []string {
	// The box follows the VIEWED agent, and the search transcript is not an
	// agent: under it the committed agent's ledger would read as the browsed
	// conversation's. Nothing beats a wrong ledger under the wrong pane.
	if c.searchOpen {
		return nil
	}
	f := c.viewing()
	if f == "" {
		return nil
	}
	return renderTaskBox(c.tasks[f], c.convWidth())
}

// taskBoxRows is how many SCREEN ROWS the box costs, which is not len(box):
// View draws a divider above it. bodyHeight subtracting only the box's own
// lines made the view one row too tall whenever the box was visible, pushing
// the footer off the bottom of the alt screen.
func taskBoxRows(box []string) int {
	if len(box) == 0 {
		return 0
	}
	return len(box) + 1
}

func (c *Cockpit) bodyHeight() int {
	h := c.height - c.ta.Height() - 3 - len(c.askBannerLines())
	if h < 1 {
		return 1
	}
	return h
}

// transcriptHeight is the transcript's share of bodyHeight: the task box lives
// inside the conversation column, so the rail keeps the full body height and
// only the transcript gives rows up to the box.
func (c *Cockpit) transcriptHeight() int {
	h := c.bodyHeight() - taskBoxRows(c.taskBoxLines())
	if h < 1 {
		return 1
	}
	return h
}

// railCols is the rail's current width, or 0 when it is not drawn. It is the
// single visibility authority: renderRail renders whatever it is given, and
// cyclePane's ring holds the rail only while this rule says it is drawn.
//
// A modal takes the WHOLE panel: the create form and either browser (models,
// executors) are full-attention tasks, and a rail behind them is a list you
// cannot act on costing width from a table that needs it.
//
// Below two rows the rail is hidden by DEFAULT rather than by a decision: the
// rail grows out of a normal session, so a single-agent cockpit shows a
// full-width conversation with no empty pane to look at. railPeek is the one
// thing that outranks the default — an explicit ^R or ⇥ asked for the rail, so
// the one-row rail renders until the peek ends. railHidden is a decision and
// wins over both, and no peek can outlive the last row: a zero-row rail is an
// empty column costing the transcript width for nothing.
func (c *Cockpit) railCols() int {
	if c.tree != nil || c.secrets != nil || c.presets != nil || c.context != nil || c.claudeTools != nil || c.agentTools != nil || c.form != nil || c.picker != nil || c.execPicker != nil || c.budgetForm != nil || c.settingsForm != nil || c.renameForm != nil ||
		c.tagForm != nil {
		return 0
	}
	if c.searchOpen {
		return searchRailWidth(c.search.rows, c.search.query, c.search.sort, c.width, time.Now())
	}
	if c.railHidden ||
		c.rail.Len() == 0 || (c.rail.Len() < 2 && !c.railPeek) {
		return 0
	}
	return railWidthFor(c.railNodes(), c.width, c.currency)
}

// agentIdentity renders the viewed agent's name and working directory for
// the status line, styled to stand out from the plain status text beside it.
// While browsing the rail that is the row under the cursor, marked "· preview"
// -- live content, but the input still talks to the committed agent. Empty
// whenever a modal owns the screen (its own view, not a conversation, is what's
// on screen) or nothing is focused.
//
// This is the client's only on-screen confirmation of which agent and
// directory it's talking to when there's just one child: the rail stays
// hidden below two rows by default (railCols), so with a single agent the
// status line carries the name until an explicit ^R peeks the rail.
func (c *Cockpit) agentIdentity() string {
	if c.picker != nil || c.execPicker != nil || c.form != nil || c.showHelp {
		return ""
	}
	if c.searchOpen {
		// Search mode names the browsed conversation, not an agent: the pane
		// shows the row the cursor rests on, and the input still talks to the
		// committed agent.
		l := c.searchRow()
		if l == nil {
			return ""
		}
		id := styleAgentName.Render(searchName(l)) + styleMeta.Render(" · search")
		if when := searchCreatedLine(l, time.Now()); when != "" {
			id += styleMeta.Render(" · " + when)
		}
		return id
	}
	v := c.viewing()
	if v == "" {
		return ""
	}
	n, ok := c.rail.Get(v)
	if !ok {
		return ""
	}
	name := n.Name
	if name == "" {
		name = n.ChildID
	}
	id := styleAgentName.Render(name)
	if v != c.focused() {
		// Browsing is not focus -- say so, or the reader types a prompt that
		// would land on a different agent than the pane they are reading. The
		// pane IS live now (the subscription follows the view); what it is not
		// is the agent the input talks to.
		id += styleMeta.Render(" · preview")
	}
	if n.Cwd != "" {
		id += styleAgentPath.Render(" · " + n.Cwd)
	}
	return id
}

// displayStatus is the status line's text. While browsing the rail it
// describes the agent under the cursor, read from the rail node the rail
// stream keeps current -- the transcript beside it is that agent's, and a
// status naming a different child would read as its own. c.status stays
// untouched underneath and takes over again on esc or commit.
func (c *Cockpit) displayStatus() string {
	// Search mode: the rail rows carry their own state, and the cursor is a
	// conversation rather than an agent, so the connection status is what
	// the line honestly has to say.
	if c.searchOpen {
		return c.status
	}
	if c.focus == focusRail && c.selected != "" {
		if n, ok := c.rail.Get(c.selected); ok && n.Status != "" {
			return "agent: " + n.Status
		}
	}
	// No readable row under the cursor (pre-seed, or the row just closed):
	// the focused child's own status is the honest fallback.
	return c.status
}

// questionStatus is the status line's question count, "" when none is the
// operator's to answer. It counts what the WatchQuestions feed holds, so it is
// right with the overlay shut and costs no round trip.
func (c *Cockpit) questionStatus() string {
	switch n := c.questionView.operatorCount(); n {
	case 0:
		return ""
	case 1:
		return "1 question · " + c.keys.QuestionsToggle.Help().Key
	default:
		return strconv.Itoa(n) + " questions · " + c.keys.QuestionsToggle.Help().Key
	}
}

// workingLabel is the transcript tail spinner's text for a busy status.
func workingLabel(status string) string {
	switch status {
	case "streaming":
		return "streaming…"
	case "running":
		return "running…"
	case "tool_running":
		return "running tool…"
	case "compacting":
		return "compacting…"
	case "maintenance":
		return "maintaining context…"
	}
	return "working…"
}

func (c *Cockpit) convWidth() int {
	w := c.width
	if rw := c.railCols(); rw > 0 {
		w = c.width - rw - 1
	}
	if w < 10 {
		return 10
	}
	return w
}

// syncViewport feeds rendered lines to a pane's viewport, preserving the
// reader's position.
//
// Follow mode: a pane at the bottom stays pinned as output arrives, which is
// the common case of watching a live agent. A pane scrolled up keeps its
// offset — being yanked to the bottom mid-read is worse than missing the
// newest line, and the footer's "↓ more below" marker says there is more.
//
// SetContentLines rather than SetContent: the renderer already works in lines,
// it avoids a join/split every frame, and when log-backed paging lands the
// YOffset shift after a prepend is exactly len(prepended).
func (c *Cockpit) syncViewport(p *paneState, lines []string) {
	wasAtBottom := p.vp.AtBottom() && !p.topOnFill
	p.topOnFill = false
	prev := p.vp.YOffset()

	h := c.transcriptHeight()
	p.vp.SetWidth(c.convWidth())
	p.vp.SetHeight(h)
	// Bottom-anchored: a transcript shorter than the pane is padded at the TOP
	// so the newest line sits on the same row it will occupy once the
	// conversation is long. A viewport renders from the top by default, which
	// made a new or short conversation start at the ceiling and crawl down —
	// the reader's eye has to move, and then move back, for the first screenful
	// only. joinColumns used to do this padding; the viewport took over the
	// pane and it was lost with it.
	p.contentLines = len(lines)
	if pad := h - len(lines); pad > 0 {
		lines = append(make([]string, pad), lines...)
	}
	p.vp.SetContentLines(lines)

	if wasAtBottom {
		p.vp.GotoBottom()
	} else {
		p.vp.SetYOffset(prev)
	}
	p.atBottom = p.vp.AtBottom()
}

// costReadout is the footer's spend for the focused agent: self, then what
// this agent's subagents spent on its behalf. Two numbers only when there is a
// second one to show, and nothing at all while every total is zero -- a wall
// of $0.00 beside idle agents is noise, not information. Self carries a
// "/cap" suffix once spend is showing at all and the agent was spawned with a
// MaxCost, so an operator watching the footer can see how close it is to
// being killed by budget_sweep without opening the spawn form again.
func (c *Cockpit) costReadout() string {
	// Search mode: the browsed conversation's own spend, from the listing.
	// A conversation with no agent has none, and an agent's rail-side total
	// would describe a pane that is not on screen.
	if c.searchOpen {
		if l := c.searchRow(); l != nil {
			return fmtCost(l.GetCostUsd(), c.currency)
		}
		return ""
	}
	f := c.viewing()
	if f == "" {
		return ""
	}
	n, ok := c.rail.Get(f)
	if !ok {
		return ""
	}
	self := fmtCost(n.TotalCost(), c.currency)
	if self != "" && n.MaxCost > 0 {
		self += "/" + fmtCost(n.MaxCost, c.currency)
	}
	sub := fmtCost(c.rail.SubtreeCost(f)-n.TotalCost(), c.currency)
	switch {
	case self != "" && sub != "":
		return self + " +" + sub
	case self != "":
		return self
	}
	return ""
}

// modelReadout is the footer's model id ("provider/model") for the viewed
// agent, empty until the rail has seeded it.
func (c *Cockpit) modelReadout() string {
	// Search mode: the browsed conversation's model, kind-disambiguated like
	// any agent row's.
	if c.searchOpen {
		if l := c.searchRow(); l != nil {
			return modelReadoutFor(l.GetKind(), l.GetModel())
		}
		return ""
	}
	f := c.viewing()
	if f == "" {
		return ""
	}
	n, ok := c.rail.Get(f)
	if !ok {
		return ""
	}
	return modelReadoutFor(n.Kind, n.Model)
}

// modelReadoutFor renders one child's model, disambiguated by KIND.
//
// A model id alone does not name the runtime: "anthropic/claude-opus-5-5" is
// an OpenRouter-or-direct fundi child, while a claude-kind child runs the same
// ids through the Claude Code binary and the Anthropic subscription — the two
// bill differently and fail differently, so the footer must not conflate them.
// A claude child therefore always carries a "claude/" prefix, even though the
// rest of its id already looks provider-qualified. A fundi child needs no
// prefix when its id starts with a provider ("openrouter/…", "anthropic/…"),
// which is the normal shape; an unqualified id (a bare alias, a default-provider
// model) gets "fundi/" so it cannot be mistaken for a claude child either.
// An empty kind — a row seeded before kinds were reported — stays bare rather
// than guessing which runtime it is.
func modelReadoutFor(kind, model string) string {
	if model == "" {
		return ""
	}
	switch kind {
	case protocol.KindClaude:
		return protocol.KindClaude + "/" + model
	case protocol.KindFundi:
		if !strings.Contains(model, "/") {
			return protocol.KindFundi + "/" + model
		}
	}
	return model
}

// contextReadout is the footer's context-window usage for the focused agent:
// the prompt size implied by its last completed turn (Node.CtxTokens), against
// the model's context window when the daemon reported one. A measured overhead
// (Node.HasCtxOverhead) is named inside the bracket and a warning adds " !"
// after it; without overhead the text is unchanged. Empty until a turn has
// completed -- there is nothing to size before that -- and the percent is
// omitted rather than guessed when the window is unknown (every locally-served
// model has none), the same show-nothing-rather-than-guess rule quotaReadout
// follows.
func (c *Cockpit) contextReadout() string {
	// Search mode: a listing carries no token counts, and the viewed agent's
	// context would describe a pane that is not on screen. Nothing beats a
	// wrong number.
	if c.searchOpen {
		return ""
	}
	f := c.viewing()
	if f == "" {
		return ""
	}
	n, ok := c.rail.Get(f)
	if !ok || n.CtxTokens == 0 {
		return ""
	}
	cur := fmtTok(n.CtxTokens)
	warn := ""
	if n.OverheadWarning != "" {
		warn = " !"
	}
	overhead := ""
	if n.HasCtxOverhead {
		overhead = "~" + fmtTok(n.CtxOverhead) + " overhead"
	}
	if n.ContextWindow <= 0 {
		if overhead == "" {
			return "ctx:" + cur + warn
		}
		return "ctx:" + cur + " (" + overhead + ")" + warn
	}
	pct := int(math.Round(100 * float64(n.CtxTokens) / float64(n.ContextWindow)))
	inner := itoa(int64(pct)) + "%"
	if overhead != "" {
		inner += ", " + overhead
	}
	return "ctx:" + cur + "/" + fmtTok(int64(n.ContextWindow)) + " (" + inner + ")" + warn
}

// fmtTok formats a token count the way modelpicker's tokCell does: >=1000
// rounds down to the nearest thousand with a k suffix, else the raw count.
func fmtTok(n int64) string {
	if n >= 1000 {
		return itoa(n/1000) + "k"
	}
	return itoa(n)
}

// scrollPosition is the bottom-right readout: how far down the transcript the
// last visible line is, and how long the transcript is.
//
// It reports the CONTENT's length, never the viewport's, because a short
// transcript is padded to bottom-anchor it and the viewport counts that padding
// as real. Lines rather than blocks: the reader is looking at lines, and a
// percentage of blocks jumps unevenly when one block is a 500-line tool result.
//
// Hidden entirely at the bottom -- that is the steady state, and a readout
// that always reads "100%" there is noise; contextReadout owns that slot
// instead. It reappears the instant you scroll back, which is also the only
// time the number can tell you anything you don't already know.
func (c *Cockpit) scrollPosition() string {
	// The readout describes the pane on SCREEN, which in search mode is the
	// browsed conversation's, not the viewed agent's.
	f := c.searchConv
	if !c.searchOpen {
		f = c.viewing()
	}
	if f == "" {
		return ""
	}
	root := c.panes[f]
	if root == nil {
		return ""
	}
	if b := root.scrollback; b != nil {
		if b.inFlight {
			return "loading history…"
		}
		if b.page > 0 {
			return "history page " + itoa(int64(b.page+1)) + " · End: newest"
		}
		if !b.before.IsZero() || len(b.pages) > 0 {
			if root.vp.AtTop() {
				return "↑ older history"
			}
		}
	}
	p := root.displayPane()
	if p.contentLines == 0 || p.atBottom {
		return ""
	}
	total := p.contentLines
	last := total
	// Only meaningful while scrolled: at the bottom the last visible line IS
	// the last line, and deriving it from the offset would disagree by the
	// padding on a short transcript.
	if seen := p.vp.YOffset() + p.vp.Height(); seen < total {
		last = seen
	}
	pct := 100
	if total > 0 {
		pct = last * 100 / total
	}
	return "↓ " + itoa(int64(last)) + "/" + itoa(int64(total)) +
		" " + itoa(int64(pct)) + "%"
}

// footerHints renders the bindings that apply in the focused pane.
//
// Derived from the keymap rather than hand-written, because the cockpit used to
// carry the key list in two separate literals with nothing keeping them in
// agreement. A footer that lies about the keys is worse than no footer,
// especially now that a key's meaning depends on which pane holds focus.
func (c *Cockpit) footerHints() string {
	k := c.keys
	var bs []key.Binding
	switch {
	case c.searchOpen && c.focus == focusRail && c.searchReading:
		bs = []key.Binding{k.ScrollLineUp, k.ScrollPageUp, k.ScrollTop, k.ScrollBottom, k.Escape}
	case c.searchOpen && c.focus == focusRail && c.searchTyping:
		bs = []key.Binding{
			key.NewBinding(key.WithHelp("esc", "stop typing")),
			k.SelectUp, k.SelectDown, k.Commit, k.NextPane,
		}
	case c.searchOpen && c.focus == focusRail:
		bs = []key.Binding{
			key.NewBinding(key.WithHelp("/", "type")), k.Fork,
			k.SelectUp, k.SelectDown, k.ScrollPageUp, k.FoldLeft, k.FoldRight, k.Commit, k.NextPane, k.Escape,
		}
	case c.focus == focusRail:
		bs = []key.Binding{k.SelectUp, k.SelectDown, k.FoldLeft, k.FoldRight, k.Commit, k.NewAgent, k.EndAgent, k.Resume, k.Rename, k.Escape}
	default:
		bs = []key.Binding{k.Send, k.Queue, k.Newline, k.ClearInput, k.ClearAll, k.Abort}
	}
	parts := make([]string, 0, len(bs)+3)
	for _, b := range bs {
		h := b.Help()
		parts = append(parts, h.Key+" "+h.Desc)
	}
	parts = append(parts,
		c.keys.NextPane.Help().Key+" pane",
		c.keys.ToggleRail.Help().Key+" rail",
		c.keys.SearchToggle.Help().Key+" search",
		c.keys.TreeToggle.Help().Key+" memory",
		c.keys.QuestionsToggle.Help().Key+" "+c.keys.QuestionsToggle.Help().Desc,
		c.keys.Help.Help().Key+" help",
		// The two expansion keys sit together: a collapsed injected message
		// says "[+N lines]" and a folded tool call says "[omitted N lines]",
		// and neither marker can name the key that opens it.
		c.keys.ExpandArgs.Help().Key+" "+c.keys.ExpandArgs.Help().Desc,
		c.keys.ToggleTime.Help().Key+" "+c.keys.ToggleTime.Help().Desc,
		c.keys.Redraw.Help().Key+" "+c.keys.Redraw.Help().Desc)
	return strings.Join(parts, "  ")
}

// helpLines is the ^G overlay, laid out in two columns.
//
// Grouped by pane, because a key's meaning DEPENDS on which pane holds focus
// and a flat list would be wrong for two thirds of the cockpit. Derived from
// the keymap for the same reason footerHints is: the footer and the help must
// not be able to disagree with the bindings, or with each other.
//
// Two columns rather than one because the body pane clips from the TOP
// (lastN), so a single-column sheet silently loses the global bindings -- the
// half a lost user most needs -- on any terminal shorter than about 30 rows.
//
// ^G was a write-only toggle before this: it flipped showHelp and nothing ever
// read it, so the key advertised in the footer and in `attach --help` did
// nothing at all.
func (c *Cockpit) helpLines(width int) []string {
	const keyCol = 11
	colWidth := width / 2
	descWidth := max(colWidth-keyCol-4, 16)
	// The footer and the key bindings keep their one-word descriptions; this
	// page is where each key gets the sentence that says what it does and what
	// it leaves alone.
	type entry struct {
		b    key.Binding
		long string
	}
	group := func(title string, es ...entry) []string {
		out := []string{styleRailFocused.Render(title)}
		for _, e := range es {
			rows := strings.Split(ansi.Wordwrap(e.long, descWidth, ""), "\n")
			out = append(out, "  "+padTo(e.b.Help().Key, keyCol)+rows[0])
			for _, row := range rows[1:] {
				out = append(out, "  "+strings.Repeat(" ", keyCol)+row)
			}
		}
		return append(out, "")
	}
	k := c.keys
	left := group("anywhere",
		entry{k.NextPane, "Move focus between the input and the rail, the agent list."},
		entry{k.PrevPane, "Same, the other way round."},
		entry{k.NextAttention, "Jump to the next agent waiting on you: a question, or a failure."},
		entry{k.PrevAttention, "Jump to the previous one."},
		entry{k.HopPrev, "Switch to the agent above in the rail, without leaving the input."},
		entry{k.HopNext, "Switch to the agent below."},
		entry{k.ToggleRail, "Show or hide the rail (^B does the same). Hiding it leaves your agents running."},
		// Keep detail and memory above the longer search entry on short screens.
		entry{k.ExpandArgs, "Cycle the level of detail: collapsed, then tool-call arguments and results in full, then the notices the daemon and the agent's harness inject in full as well."},
		entry{k.TreeToggle, "Open the memory tree browser. Browse paths, open memories, and edit or manage them; esc or ^Z goes back."},
		entry{k.QuestionsToggle, "Open the questions an agent has asked you: reply, answer, withdraw, or accept a group's recommendations. esc or ^Q goes back."},
		entry{k.SearchToggle, "Switch the rail between the agent list and the conversation search. Type to search; esc stops typing, then plain keys are row verbs (f forks the row's conversation) and / types again. Move as in the agent rail, ⏎ to switch to the conversation (a closed one opens read-only), tab to cycle the sort; esc or ^S again goes back."},
		entry{k.Help, "Show or hide this page."},
		entry{k.ToggleTime, "Cycle the timing shown in the transcript: a divider at least five minutes after the last divider plus each turn's duration, then a time on every message in place of the dividers, then none."},
		entry{k.ToggleImages, "Show or hide image thumbnails. Needs a terminal with Kitty graphics."},
		entry{k.Redraw, "Repaint the screen. Try it when the display or the cursor looks wrong."},
		entry{k.Quit, "Quit; asks first, and the question stays until you answer. Your agents keep running."},
	)
	right := group("input",
		entry{k.Send, "Send your message. Mid-turn, it joins the running turn instead of waiting for it to end — the daemon decides which, so there is nothing for the rail to get wrong."},
		entry{k.Newline, "Insert a line break (^J works in any terminal; ⇧⏎ needs one with Kitty keyboard support)."},
		entry{k.ClipboardPaste, "Paste from the system clipboard, including images. Pasting a file path attaches the image."},
		entry{k.ClearInput, "Clear the line the cursor is on. On an empty line, remove the line above, so repeating it unrolls the input."},
		entry{k.ClearAll, "Clear the whole input, pasted blocks and attachments included."},
		entry{k.Queue, "Queue: run this as the next turn, once the current one ends, instead of joining it. Against an idle agent it is the same as ⏎. ⌥⏎ needs Option as Meta or Kitty, else ⏎ and sends; ⌃⏎ needs Kitty."},
		entry{k.Abort, "Stop the turn in progress. The agent stays alive (^X also works)."},
	)
	right = append(right, group("agents  (the rail: ⇥ to enter)",
		entry{k.SelectUp, "Move the cursor; the transcript follows once it rests on a row."},
		entry{k.SelectDown, "Move the cursor down."},
		entry{k.FoldLeft, "Fold the row's subagents; on a row with none, go to its parent."},
		entry{k.FoldRight, "Unfold the row's subagents."},
		entry{k.Commit, "Open the agent and return to the input."},
		entry{k.NewAgent, "Create an agent."},
		entry{k.EndAgent, "Stop the agent; on an exited one, close it (the transcript is kept). With subagents it asks first, offering to take them along, take only the subagents, or close only the exited ones; the question stays until you answer. A second x always ends the agent alone."},
		entry{k.CloseAllExited, "Close every exited agent in the daemon, whichever subtree it hangs under. It asks first; transcripts are kept, and so are protected agents."},
		entry{k.Protect, "Protect the agent from being closed, or clear that. It can still be stopped and resumed."},
		entry{k.Resume, "Resume an exited agent."},
		entry{k.MarkRead, "Mark the agent and every subagent under it as read, clearing their badges without opening them."},
		entry{k.MarkAllRead, "Mark every agent as read."},
		entry{k.EditBudget, "Set the agent's cost budget and live-agent cap."},
		entry{k.EditSettings, "Edit the agent's executors, secrets, notify policy and routing."},
		entry{k.ContextPane, "Show what fills the agent's context."},
		entry{k.Rename, "Rename the agent."},
		entry{k.Fork, "Fork the agent: a new conversation borrowing its history; both keep running. Works on a search row too, closed or exited agents included."},
		entry{k.Tag, "Tag the agent's last completed turn, making the point forkable by name."},
		entry{k.SecretsPane, "Open the secret definitions: add a definition, edit one, write a field's value (masked, and never shown again) or delete one. Values are never displayed; a definition's value can only be written."},
		entry{k.PresetsPane, "List the presets: make, edit, duplicate or delete one."},
		entry{k.SwitchModel, "Switch the agent's model (or type /model [id]): spawns a fork on the model you pick, closes the old conversation, keeps the name. Change the name first to branch instead — the old conversation keeps running."},
		entry{k.Escape, "Leave the rail without opening anything."},
	)...)
	right = append(right, group("reading",
		entry{k.ScrollPageUp, "Scroll the transcript from the input, a page at a time (PgDn for the other way)."},
		entry{k.ScrollTop, "Jump to the start of the transcript."},
		entry{k.ScrollBottom, "Jump back to the latest message."},
		entry{key.NewBinding(key.WithKeys("up", "down"), key.WithHelp("↑/↓", "")),
			"Move the cursor in a multi-line input; at the top or bottom of it, scroll the transcript."},
	)...)
	right = append(right, styleMeta.Render("  A large paste folds into a [pasted #N] token; paste the same text again to expand it."), "")

	if colWidth < 24 {
		// Too narrow to sit side by side; stack and accept the clipping.
		return append(append([]string{}, left...), right...)
	}
	out := make([]string, 0, max(len(left), len(right))+1)
	for i := 0; i < len(left) || i < len(right); i++ {
		l, r := "", ""
		if i < len(left) {
			l = left[i]
		}
		if i < len(right) {
			r = right[i]
		}
		out = append(out, padTo(l, colWidth)+r)
	}
	return out
}

// helpView is the visible window of helpLines: the page scrolled to helpTop,
// with a last row that says how to leave and, when the page does not fit,
// how to scroll it. helpTop is clamped here, where the page height is known.
func (c *Cockpit) helpView(width, height int) string {
	lines := c.helpLines(width)
	visible := max(1, height-1)
	c.helpTop = max(0, min(c.helpTop, len(lines)-visible))
	end := min(len(lines), c.helpTop+visible)
	out := append([]string{}, lines[c.helpTop:end]...)
	hint := c.keys.Help.Help().Key + " closes this."
	if len(lines) > visible {
		hint = c.keys.ScrollPageUp.Help().Key + "/" + c.keys.ScrollPageDown.Help().Key +
			" scroll (" + itoa(int64(len(lines)-end)) + " more below) · " + hint
	}
	for len(out) < visible {
		out = append(out, "")
	}
	return strings.Join(append(out, styleMeta.Render(hint)), "\n")
}

func (c *Cockpit) View() tea.View {
	if !c.ready {
		v := tea.NewView("Initializing…\n")
		v.AltScreen = true
		return v
	}
	if c.quitting {
		v := tea.NewView("Goodbye.\n")
		v.AltScreen = true
		return v
	}

	if c.claudeTools != nil {
		v := tea.NewView(c.claudeTools.view(max(1, c.width), max(1, c.height)))
		v.AltScreen = true
		return v
	}
	if c.agentTools != nil {
		v := tea.NewView(c.agentTools.view(max(1, c.width), max(1, c.height)))
		v.AltScreen = true
		return v
	}
	if c.tree != nil {
		v := tea.NewView(c.treeView())
		v.AltScreen = true
		return v
	}
	if c.secrets != nil {
		v := tea.NewView(c.secrets.view(max(1, c.width), max(1, c.height), c.secretDefsErr))
		v.AltScreen = true
		return v
	}
	if c.presets != nil {
		// The model picker is opened from the preset form's model row and
		// owns every key while it is up, so it must be what the screen draws
		// over the form; rendering only the pane would leave every key going
		// to an invisible picker.
		w, h := max(1, c.width), max(1, c.height)
		text := c.presets.view(w, h)
		if c.picker != nil {
			text = c.picker.view(w, h, c.modelView, c.query)
		}
		v := tea.NewView(text)
		v.AltScreen = true
		return v
	}
	if c.context != nil {
		v := tea.NewView(c.context.view(max(1, c.width), max(1, c.height)))
		v.AltScreen = true
		return v
	}
	if c.questions != nil {
		v := tea.NewView(c.questionsViewText())
		v.AltScreen = true
		return v
	}

	railCols := c.railCols()
	railText := ""
	if railCols > 0 {
		if c.searchOpen {
			railText = c.searchRailView(railCols)
		} else {
			rows := c.railNodes()
			cursor := c.focused()
			if c.focus == focusRail && c.selected != "" {
				cursor = c.selected
			}
			idx := -1
			for i, n := range rows {
				if n.ChildID == cursor {
					idx = i
					break
				}
			}
			top, vis := railWindow(len(rows), idx, c.railTop, c.bodyHeight())
			c.railTop = top
			railText = renderRail(rows[top:top+vis], c.focused(), c.selected, railCols,
				c.focus == focusRail, c.currency, c.frame)
			if vis < len(rows) {
				railText = railMarker("↑", top) + railText + railMarker("↓", len(rows)-top-vis)
			}
		}
	}

	bodyHeight := c.bodyHeight()
	convWidth := c.convWidth()

	var conv string
	// The conversation pane belongs to VIEWING, not focus: arrows over the rail
	// page through the highlighted agents' transcripts (see viewing), and only
	// commit is what makes one of them the live, typed-to conversation.
	switch f := c.viewing(); {
	case c.execPicker != nil:
		conv = c.execPicker.view(convWidth, bodyHeight)
	case c.picker != nil:
		conv = c.picker.view(convWidth, bodyHeight, c.modelView, c.query)
	case c.form != nil:
		conv = c.form.view(convWidth, bodyHeight, c.modelView, c.query, c.currency)
	case c.budgetForm != nil:
		conv = c.budgetForm.view(convWidth, bodyHeight, c.currency)
	case c.settingsForm != nil:
		conv = c.settingsForm.view(convWidth, bodyHeight)
	case c.renameForm != nil:
		conv = c.renameForm.view(convWidth)
	case c.tagForm != nil:
		conv = c.tagForm.view(convWidth)
	case c.showHelp:
		conv = c.helpView(convWidth, bodyHeight)
	case c.searchOpen:
		// The search rail's transcript pane: the browsed conversation, read
		// only, ahead of the agent cases because viewing() still names the
		// committed agent here.
		conv = c.searchTranscript(convWidth, bodyHeight)
	case f == "" && c.rail.Len() == 0:
		conv = styleMeta.Render("No agents running. Start one with `rafiki create`.")
	case f == "":
		conv = styleMeta.Render("Pick an agent — ↑/↓ to browse, ⏎ to open.")
	case c.sessions[f] != nil:
		s := c.sessions[f]
		root := c.pane(f)
		p := root.displayPane()
		ov := overlay{}
		if p == root {
			ov = c.overlayFor(f)
		}
		lines := p.linesFor(root.displaySession(s), convWidth, c.transcriptHeight(), renderOpts{
			expandArgs:     c.expandArgs,
			drawImages:     c.drawImages(),
			smallIDs:       c.caps.smallIDs(),
			expandInjected: c.expandInjected,
			timeMode:       c.timeMode,
		}, ov)
		// An empty transcript is a real, STEADY state -- a child whose event
		// log holds nothing but its lifecycle events, which is every freshly
		// created agent until it is asked something. The renderer used to
		// answer it with "Connecting…", so the pane claimed to be connecting
		// forever two rows above a status line reading "connected".
		//
		// Emptiness is read from the VIEWPORT, not from `lines`: a cache hit
		// returns nil, meaning the pane already shows whatever it was last
		// given, so only the drawn result answers "is there anything on
		// screen".
		if lines != nil {
			c.syncViewport(p, lines)
		}
		conv = p.vp.View()
		if strings.TrimSpace(ansi.Strip(conv)) == "" {
			// Injected messages are drawn now, so an empty pane means an empty
			// transcript. The only honest non-empty case left is a fetch that
			// has not landed.
			switch {
			case p != root:
				conv = styleMeta.Render("No displayable messages on this history page.")
			case !c.historyInFlight[f]:
				// Blank while a fetch is in flight: the blocks are on their
				// way, and the pane should not describe a conversation it has
				// not read yet.
				conv = styleMeta.Render("No messages yet — type below and press " +
					c.keys.Send.Help().Key + " to start.")
			}
		}
	default:
		conv = styleMeta.Render("loading…")
	}
	switch f := c.viewing(); {
	case c.picker == nil && c.execPicker == nil && c.form == nil && c.budgetForm == nil && c.settingsForm == nil && c.renameForm == nil && c.tagForm == nil && !c.showHelp && !c.searchOpen && c.sessions[f] != nil:
		if n, ok := c.rail.Get(f); ok && rail.Working(n.Status) {
			conv += "\n" + styleWorking.Render(rail.SpinnerFrame(c.frame)+" "+workingLabel(n.Status))
		}
		// The task box belongs to the viewed agent's column, so it is drawn
		// here and never spans the rail. transcriptHeight already gave it its
		// rows; the two must move together, which is why both go through
		// taskBoxLines.
		if box := c.taskBoxLines(); len(box) > 0 {
			conv += "\n" + styleMeta.Render(strings.Repeat("─", max(convWidth, 0))) + "\n" + strings.Join(box, "\n")
		}
	}

	statusStyle := c.statusStyle()
	base := c.displayStatus()
	if c.notice != "" {
		base = c.notice
	}
	// The question badge sits at the LEFT EDGE of the status line whatever
	// else the line says: an open question is a decision the operator owes
	// somebody, and a notice that hid it for six seconds would be a notice
	// that lost the work. A fixed position matters as much as the styling --
	// a badge that trails the status text moves every time the status or a
	// notice changes, and then it is a word to hunt for in a line instead of
	// an anchor. It is rendered as its own segment so the line's own style
	// (including an alert notice's red bold) never repaints the chip.
	badge := c.questionBadge()
	badgeW := ansi.StringWidth(badge)
	if badgeW > c.width {
		badge = clip(badge, c.width)
		badgeW = ansi.StringWidth(badge)
	}
	var statusLine string
	if badge != "" {
		statusLine = badge
		// The badge never gives up room to the status text, so the count
		// cannot wrap or push the identity off the line.
		if room := c.width - badgeW - 1; room > 0 && base != "" {
			statusLine += " " + statusStyle.Render(clip(base, room))
		}
	} else if base != "" {
		statusLine = statusStyle.Render(base)
	}
	id := c.agentIdentity()
	if q := c.quotaReadout(); q != "" {
		if id != "" {
			id = styleMeta.Render(q) + "  " + id
		} else {
			id = styleMeta.Render(q)
		}
	}
	if id != "" {
		if avail := c.width - ansi.StringWidth(statusLine) - 1; avail > 0 {
			id = clip(id, avail)
			gap := c.width - ansi.StringWidth(statusLine) - ansi.StringWidth(id) - 1
			if gap < 1 {
				gap = 1
			}
			statusLine += strings.Repeat(" ", gap) + id
		}
	}

	// The focused pane is NAMED and MARKED, always. Naming it in the footer was
	// not enough on its own: a word in a grey status line is not where the eye
	// is, so finding the focused pane meant cycling ⇥ and watching for a
	// response. The badge is reversed out so it reads as a state rather than as
	// more footer text, and each pane carries an accent edge (below) so the
	// answer is also where you are looking.
	footer := styleFocusBadge.Render(" " + c.focus.String() + " ")
	if c.showProfileBadge {
		footer += "  " + styleFocusBadge.Render(" "+c.profileName+" ")
	}
	// Position goes bottom-RIGHT, on its own end of the line: a scroll readout
	// that shares the left edge with the key hints moves every time the hints
	// change, and a number that moves is a number you have to hunt for. The
	// old marker said only "↓ more below", which answers whether you are at the
	// bottom and not where you are. The model is the rightmost cell with cost
	// immediately to its left.
	var parts []string
	for _, r := range []string{c.scrollPosition(), c.contextReadout(), c.costReadout(), c.modelReadout()} {
		if r != "" {
			parts = append(parts, r)
		}
	}
	readout := strings.Join(parts, "  ")
	// The key hints are the sacrificial cell: they clip to make room for the
	// readout, never the other way round, since the hints are reachable via ^G
	// and the readout is not.
	hints := c.footerHints()
	if readout != "" {
		room := c.width - ansi.StringWidth(ansi.Strip(footer)) - 2 - ansi.StringWidth(readout) - 2
		hints = clip(hints, room)
	}
	if hints != "" {
		footer += "  " + hints
	}
	if readout != "" {
		gap := c.width - ansi.StringWidth(ansi.Strip(footer)) - ansi.StringWidth(readout) - 1
		if gap < 1 {
			gap = 1
		}
		footer += strings.Repeat(" ", gap) + styleMeta.Render(readout)
	}

	out := joinColumns(railText, conv, railCols, convWidth, bodyHeight,
		c.focus == focusRail)
	out += "\n" + styleDivider
	if banner := c.askBannerLines(); len(banner) > 0 {
		out += "\n" + strings.Join(banner, "\n")
	}
	out += "\n" + c.ta.View() + "\n" +
		statusLine + "\n" + styleMeta.Render(footer)

	v := tea.NewView(out)
	v.AltScreen = true
	return v
}

// joinColumns places the rail beside the conversation, both clipped to height.
func joinColumns(left, right string, leftWidth, rightWidth, height int, leftFocused bool) string {
	// The divider is the rail's accent edge: heavy and coloured while the rail
	// holds focus. The badge in the footer says which pane has it; this says it
	// where the eye already is.
	bar := styleMeta.Render("│")
	if leftFocused {
		bar = styleFocusEdge.Render("┃")
	}
	rightLines := lastN(strings.Split(right, "\n"), height)
	if left == "" {
		return strings.Join(rightLines, "\n")
	}
	leftLines := strings.Split(strings.TrimRight(left, "\n"), "\n")

	var sb strings.Builder
	for i := 0; i < height; i++ {
		l, r := "", ""
		if i < len(leftLines) {
			l = leftLines[i]
		}
		if i < len(rightLines) {
			r = rightLines[i]
		}
		sb.WriteString(padTo(l, leftWidth))
		sb.WriteString(bar)
		sb.WriteString(clip(r, rightWidth))
		if i < height-1 {
			sb.WriteString("\n")
		}
	}
	return sb.String()
}

// lastN returns the final n lines, padded at the top so the transcript sits at
// the bottom of its pane.
func lastN(lines []string, n int) []string {
	if len(lines) > n {
		return lines[len(lines)-n:]
	}
	out := make([]string, 0, n)
	for i := len(lines); i < n; i++ {
		out = append(out, "")
	}
	return append(out, lines...)
}

// ── Plumbing ────────────────────────────────────────────────────────────────

// waitForEvent blocks for the first event on the FOCUS channel, then drains
// whatever else is ALREADY queued on ch before returning -- a non-blocking
// loop, not a second blocking wait, so it never delays a genuinely single,
// isolated live event.
//
// This is what stops a large conversation's history-fallback replay (see
// historyMsg's err/zero-events branches) from visibly scrolling past frame by
// frame: the server still streams the whole event log as one burst, and
// without this, every event in that burst cost its own Update/View cycle --
// a fast text terminal renders that as a scrollback replay from the start
// even once a real bottleneck is gone. Draining collapses a burst into
// ceil(N/cap(ch)) renders instead of N, with no change to WHAT gets applied
// or the order it applies in.
func waitForEvent(ch <-chan *rafikiv1.Event) tea.Cmd {
	return waitForEvents(ch, false)
}

// waitForRailEvent is waitForEvent for the RAIL channel. The message type is
// HOW Update tells the two feeds apart: if this returned eventMsg,
// case railEventMsg would be dead code, case eventMsg would fold rail events
// into the focused session, and it would re-arm only the focus waiter -- so
// the first rail event consumed the rail waiter and every child_spawned after
// it sat unread in railCh while the rail froze for every child you were not
// looking at. That is exactly what shipped, because both channels shared one
// waitForEvent returning eventMsg. The drain discipline is identical to the
// focus side and described there.
func waitForRailEvent(ch <-chan *rafikiv1.Event) tea.Cmd {
	return waitForEvents(ch, true)
}

// waitForEvents is the shared drain. isRail picks the message type, which is
// the only thing distinguishing the two channels at the Update switch.
func waitForEvents(ch <-chan *rafikiv1.Event, isRail bool) tea.Cmd {
	return func() tea.Msg {
		ev, ok := <-ch
		if !ok {
			return eventFeedClosedMsg{rail: isRail}
		}
		evs := []*rafikiv1.Event{ev}
	drain:
		for {
			select {
			case ev, ok := <-ch:
				if !ok {
					break drain
				}
				evs = append(evs, ev)
			default:
				break drain
			}
		}
		if isRail {
			return railEventMsg{evs}
		}
		return eventMsg{evs}
	}
}

func tick() tea.Cmd {
	return tea.Tick(250*time.Millisecond, func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

// reseedTickMsg drives the periodic ListChildren reconciliation, separate from
// tickMsg's 250ms animation cadence for the same reason quotaTickMsg is: this
// is a network round trip, not a frame counter increment.
type reseedTickMsg time.Time

// reseedPollInterval bounds how stale the rail can be about MEMBERSHIP when the
// push path does not deliver.
//
// The primary signal is the child_closed event: a close is published, durable,
// with the lineage a subscriber still drawing the row needs to admit it, and
// the cockpit answers it with this same reconcile immediately. The poll is the
// backstop for the ways that signal can be lost:
//
//   - a daemon that predates child_closed (this client talking to an older
//     rafikid) publishes nothing at all, so the row would otherwise sit dimmed
//     and exited for the rest of the session;
//   - a close whose reconcile RPC failed, or arrived while one was already in
//     flight, must not wait for the next unrelated event;
//   - a close that happened while this client was disconnected is invisible to
//     the live bus even now: the client's cursor does not name the child and
//     delivery.replay refuses closed children, so only a re-list can see it.
//
// Slow on purpose: a full re-list is cheap but not free, and a human noticing a
// row disappear a few seconds late costs far less than a busy loop against a
// daemon that is already loaded.
const reseedPollInterval = 15 * time.Second

func reseedTick() tea.Cmd {
	return tea.Tick(reseedPollInterval, func(t time.Time) tea.Msg {
		return reseedTickMsg(t)
	})
}

// quotaPollInterval is deliberately slow: the underlying data is a 5h/7d
// rolling window that does not move quickly, and this is a network round
// trip, not a local counter increment.
const quotaPollInterval = 60 * time.Second

// quotaStaleAfter gates display: a snapshot older than this reads as "the
// poll stopped working" rather than "current status", so it hides instead of
// showing a possibly-wrong number.
const quotaStaleAfter = 15 * time.Minute

func quotaTick() tea.Cmd {
	return tea.Tick(quotaPollInterval, func(t time.Time) tea.Msg {
		return quotaTickMsg(t)
	})
}

// fetchQuotaCmd polls the caller's own rate-limit snapshot. Every failure
// (unreachable daemon, a daemon predating this RPC, NotFound because this
// user has never made a passthrough call) collapses to resp=nil, which
// quotaReadout renders as "show nothing" -- this is ambient status, not
// something worth surfacing an error for.
func (c *Cockpit) fetchQuotaCmd() tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := c.client.GetRateLimitStatus(ctx, connect.NewRequest(&rafikiv1.GetRateLimitStatusRequest{}))
		if err != nil {
			return quotaMsg{}
		}
		return quotaMsg{resp: resp.Msg}
	}
}

// quotaReadout is the status line's Anthropic subscription rate-limit
// segment. Empty hides it entirely: no poll has landed yet, the daemon
// reported nothing (never used passthrough, or predates the RPC), or the
// last good snapshot is stale enough that showing it would mislead rather
// than inform.
func (c *Cockpit) quotaReadout() string {
	if c.quota == nil || c.quota.GetUpdatedAt() == nil {
		return ""
	}
	now := time.Now()
	if now.Sub(c.quota.GetUpdatedAt().AsTime()) > quotaStaleAfter {
		return ""
	}
	return quotaWindowReadout("5h", c.quota.GetFiveH(), now) + " " +
		quotaWindowReadout("7d", c.quota.GetSevenD(), now)
}

// quotaWindowReadout is one window: utilization plus, when the snapshot
// reported a reset still in the future, how long that is. A percentage alone
// answers "am I near the limit" but not "do I wait it out or route elsewhere",
// and the two windows reset on very different clocks. now is the frame's
// clock, passed down so both windows of one render agree.
func quotaWindowReadout(label string, w *rafikiv1.RateLimitWindow, now time.Time) string {
	if w == nil {
		return label + " —"
	}
	out := label + " " + quotafmt.Utilization(w.Utilization)
	if w.ResetAt != nil {
		if in := quotafmt.Until(w.GetResetAt().AsTime(), now); in != "" {
			out += " (resets in " + in + ")"
		}
	}
	return out
}

func countUserBlocks(blocks []session.Block) int {
	n := 0
	for _, b := range blocks {
		if b.Kind == session.KindUser {
			n++
		}
	}
	return n
}

// newestUserText is the text of the last user block.
func newestUserText(blocks []session.Block) string {
	for i := len(blocks) - 1; i >= 0; i-- {
		if blocks[i].Kind == session.KindUser {
			return blocks[i].Text
		}
	}
	return ""
}

// trailingUserIndex is the index of the user block that ends the transcript,
// looking past TurnStart's empty open assistant placeholder, which a user
// message lands ahead of; -1 when the transcript ends on anything else.
func trailingUserIndex(blocks []session.Block) int {
	i := len(blocks) - 1
	if i >= 0 && blocks[i].Kind == session.KindAssistant && !blocks[i].Final &&
		blocks[i].Text == "" && blocks[i].ThinkText == "" && len(blocks[i].ToolCalls) == 0 && len(blocks[i].Content) == 0 {
		i--
	}
	if i >= 0 && blocks[i].Kind == session.KindUser {
		return i
	}
	return -1
}
