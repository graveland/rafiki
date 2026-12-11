// SPDX-License-Identifier: Apache-2.0

// Package clientstate persists small preferences for the rafiki client and its
// TUI: things a person chose that should survive a restart, but that no other
// machine and no daemon has any business knowing.
//
// One FILE with named sections, not a file per feature. A preference store that
// grows a new path per setting ends up with a directory nobody can enumerate,
// and the sections are tiny — the whole document is a few hundred bytes.
//
// It is deliberately NOT a cache. paths.CacheDir holds things that are
// disposable and regenerable; a query somebody composed by hand is neither, so
// this lives under paths.StateDir. It is also not config: ConfigDir is for
// files a person edits, and this one is written by the UI.
package clientstate

import (
	"encoding/json"
	"os"
	"path/filepath"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// State is one document. Which document depends on the Scope it was loaded
// with: Currency lives in the global one, ModelView and the remembered spawn
// values in a profile's own. Every section is a POINTER so "never set" stays
// distinguishable from "set to its zero value".
type State struct {
	// ModelView is the cockpit's remembered model filter and ordering.
	ModelView *ModelView `json:"modelView,omitempty"`
	// LastKind is the child kind most recently spawned from this profile.
	//
	// A remembered choice must never outrank a declared one: resolveKind
	// (cmd/rafiki/cmd_create.go) checks --kind, then the named preset's kind,
	// then the profile's own `kind` field, and only then this. `script` is
	// never stored — a script child needs a pymodule spec the memory cannot
	// carry, so replaying the kind would build a spawn the CLI must refuse.
	LastKind string `json:"lastKind,omitempty"`
	// LastModel is the model most recently spawned, keyed by child KIND.
	//
	// A remembered choice must never outrank a declared one: resolveModel
	// (cmd/rafiki/cmd_create.go) checks --model, then the named preset's
	// model, then the resolved profile's own `model` field, and only then
	// this. RAFIKI_DEFAULT_MODEL is retired client-side (profile.CheckRetiredEnv
	// rejects it); a profile's `model` field is what outranks this now.
	LastModel map[string]string `json:"lastModel,omitempty"`
	// LastExecutor is the executor most recently spawned onto, keyed by child
	// KIND — the same reasoning as LastModel: a fundi child's workspace
	// executor and a claude child's launch executor are different questions,
	// and replaying one onto the other's kind is a wrong answer as often as
	// it is a right one.
	LastExecutor map[string]string `json:"lastExecutor,omitempty"`
	// LastMaxCost is the per-child budget most recently spawned, in USD, keyed
	// by child KIND — the same reasoning as LastModel: what you cap a claude
	// child at says little about a fundi one. Presence is the signal, not the
	// value: a remembered 0 is "unlimited", which is a real answer (the
	// operator cleared the field) and must stay distinguishable from "never
	// remembered" — see LastMaxCostFor's bool.
	LastMaxCost map[string]float64 `json:"lastMaxCost,omitempty"`
	// LastSecrets is the secret set most recently spawned from this profile,
	// as patterns ("all", a definition name, or a glob over names). Keyed by
	// PROFILE alone: the set names definitions that live on one daemon, so
	// replaying another profile's set would name secrets that need not exist
	// there.
	//
	// TRI-STATE, the same rule SpawnRequest.secrets follows: nil = never
	// recorded (the field is left absent, so the daemon's default applies),
	// non-nil empty = "none" was recorded, non-empty = that set. An explicit
	// none is a real answer (a spawn narrowed to no secrets) and must stay
	// distinguishable from "never recorded"; see LastSecretsFor's bool.
	LastSecrets *[]string `json:"lastSecrets,omitempty"`
	// Currency is the client's preferred display currency for cost figures
	// (TUI, `rafiki list`). Costs are still tracked and billed in USD
	// everywhere else -- this only converts the last-mile string a person
	// reads. Nil means "show USD", matching today's behavior.
	Currency *Currency `json:"currency,omitempty"`
}

// Currency is a manual, personally-maintained conversion rate. There is no
// live FX lookup: this is a display convenience, not a pricing source, and a
// stale rate is an acceptable trade for not adding a network dependency to a
// cosmetic feature.
type Currency struct {
	// Code is shown as a suffix on converted amounts (e.g. "CAD"). Not
	// validated against ISO 4217 -- it is just a label.
	Code string `json:"code,omitempty"`
	// Rate is local units per USD (e.g. 1.38 for a USD->CAD rate of 1.38).
	// Zero or negative means "not set" -- costfmt.Format falls back to USD.
	Rate float64 `json:"rate,omitempty"`
}

// Scope names which document a read or write applies to.
//
// Per-profile is the DEFAULT and global is the exception: a setting is global
// only when it is a property of the person that no daemon can influence —
// display and presentation. Everything describing how you work WITH a daemon
// belongs to a profile, because two daemons need not share a model catalog,
// and a remembered answer from one is a wrong answer for the other.
//
// The zero Scope is the global document, which is deliberate: a caller that
// forgets to say which profile it means gets the shared file, which holds only
// display preferences and can therefore never leak one daemon's state into
// another's.
type Scope struct {
	Profile string // "" = the global document
}

// path returns the file this scope reads and writes.
func (s Scope) path() string {
	if s.Profile == "" {
		return paths.ClientStateFile()
	}
	return profile.StateFile(s.Profile)
}

// LoadScoped reads a document, returning a zero State on any failure.
//
// Every failure is silent and total: a preferences file must never be able to
// stop the client starting, so a missing, unreadable or corrupt one is simply
// no preferences.
func LoadScoped(sc Scope) State {
	b, err := os.ReadFile(sc.path())
	if err != nil {
		return State{}
	}
	var s State
	if err := json.Unmarshal(b, &s); err != nil {
		return State{}
	}
	return s
}

// SaveScoped writes a document. Best-effort and silent, for the same reason
// LoadScoped is: losing a remembered preference costs one re-selection.
func SaveScoped(sc Scope, s State) {
	b, err := json.Marshal(s)
	if err != nil {
		return
	}
	path := sc.path()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return
	}
	// Write-then-rename through a UNIQUE temp file: two clients can exit at
	// once, and a shared temp name makes one truncate the other's half-written
	// file. A reader would then see a corrupt document rather than either
	// version of a good one.
	tmp, err := os.CreateTemp(filepath.Dir(path), "state-*.json")
	if err != nil {
		return
	}
	name := tmp.Name()
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		os.Remove(name)
		return
	}
	if err := tmp.Close(); err != nil {
		os.Remove(name)
		return
	}
	if err := os.Rename(name, path); err != nil {
		os.Remove(name)
	}
}

// UpdateScoped applies a change to one document and writes the result.
//
// READ-MODIFY-WRITE, and that is the whole point of the helper: a caller that
// marshalled only its own section would silently drop every other one.
func UpdateScoped(sc Scope, mutate func(*State)) {
	s := LoadScoped(sc)
	mutate(&s)
	SaveScoped(sc, s)
}

// LastModelFor returns the model most recently spawned for a profile and kind.
//
// Keyed by PROFILE because a daemon's model universe depends on its
// providers.toml — replaying the personal daemon's model onto the work daemon
// prefills a spawn that attaches and never answers. Keyed by KIND for the same
// reason one level down: a "claude" child resolves only Anthropic ids.
func LastModelFor(profileName, kind string) string {
	if profileName == "" || kind == "" {
		return ""
	}
	return LoadScoped(Scope{Profile: profileName}).LastModel[kind]
}

// RememberModel records the model a spawn actually used.
//
// An empty model is not recorded: "the daemon's default" is not a choice worth
// replaying, and storing it would pin whatever that default happened to be on
// the day.
func RememberModel(profileName, kind, model string) {
	if profileName == "" || kind == "" || model == "" {
		return
	}
	UpdateScoped(Scope{Profile: profileName}, func(s *State) {
		if s.LastModel == nil {
			s.LastModel = map[string]string{}
		}
		s.LastModel[kind] = model
	})
}

// LastExecutorFor returns the executor ref (machine label, or id when
// unlabeled) most recently used for a profile and kind.
//
// Keyed by PROFILE for the same reason LastModelFor is: two daemons need not
// share an executor fleet. Keyed by KIND because a claude launch executor and
// a fundi workspace executor answer different questions.
func LastExecutorFor(profileName, kind string) string {
	if profileName == "" || kind == "" {
		return ""
	}
	return LoadScoped(Scope{Profile: profileName}).LastExecutor[kind]
}

// RememberExecutor records the executor ref a spawn actually resolved to,
// whether by explicit choice or by unambiguous auto-resolution — matching
// RememberModel's own behavior of recording every resolved spawn regardless
// of source.
//
// An empty ref is not recorded: it usually means "the daemon's local session
// executor", which is not a choice worth replaying onto a different kind or
// profile.
func RememberExecutor(profileName, kind, ref string) {
	if profileName == "" || kind == "" || ref == "" {
		return
	}
	UpdateScoped(Scope{Profile: profileName}, func(s *State) {
		if s.LastExecutor == nil {
			s.LastExecutor = map[string]string{}
		}
		s.LastExecutor[kind] = ref
	})
}

// LastKindFor returns the child kind most recently spawned from a profile.
//
// Keyed by PROFILE alone: a daemon's model universe and executor fleet decide
// what a kind can DO, and both differ per daemon, so "claude" chosen against
// the work daemon says nothing about the personal one. It is not keyed by
// kind for the obvious reason — it IS the kind.
func LastKindFor(profileName string) string {
	if profileName == "" {
		return ""
	}
	return LoadScoped(Scope{Profile: profileName}).LastKind
}

// RememberKind records the child kind a spawn actually used.
//
// An empty kind is not recorded, and neither is protocol.KindScript: a script
// child is spawnable only with a pymodule spec, which this memory does not
// carry, so replaying "script" as a default kind would make every later bare
// create fail on a request the CLI cannot complete. Every other kind is a
// self-contained answer.
func RememberKind(profileName, kind string) {
	if profileName == "" || kind == "" || kind == protocol.KindScript {
		return
	}
	UpdateScoped(Scope{Profile: profileName}, func(s *State) {
		s.LastKind = kind
	})
}

// LastMaxCostFor returns the budget most recently spawned for a profile and
// kind, in USD, and whether one was ever recorded.
//
// The bool is load-bearing: 0 is a legitimate remembered value (the field was
// left blank, i.e. unlimited) and collapsing it into "not remembered" would
// make a cleared cap come back on the next open — the one direction a guardrail
// must not fail in.
func LastMaxCostFor(profileName, kind string) (float64, bool) {
	if profileName == "" || kind == "" {
		return 0, false
	}
	v, ok := LoadScoped(Scope{Profile: profileName}).LastMaxCost[kind]
	return v, ok
}

// RememberMaxCost records the budget a spawn actually carried, in USD.
//
// Unlike the model and the executor, an EMPTY field IS recorded, as 0: the
// max-cost field starts prefilled from this value, so blank means the operator
// deliberately cleared a remembered cap, and forgetting that would resurrect a
// limit they had just removed.
func RememberMaxCost(profileName, kind string, usd float64) {
	if profileName == "" || kind == "" || usd < 0 {
		return
	}
	UpdateScoped(Scope{Profile: profileName}, func(s *State) {
		if s.LastMaxCost == nil {
			s.LastMaxCost = map[string]float64{}
		}
		s.LastMaxCost[kind] = usd
	})
}

// LastSecretsFor returns the secret set most recently spawned from a profile,
// and whether one was ever recorded.
//
// The bool is load-bearing, the same way LastMaxCostFor's is: an empty set is a
// legitimate remembered value ("none", a spawn narrowed to no secrets at all)
// and collapsing it into "not remembered" would make an explicit `--secrets
// none` come back as the daemon default on the next bare create.
func LastSecretsFor(profileName string) ([]string, bool) {
	if profileName == "" {
		return nil, false
	}
	v := LoadScoped(Scope{Profile: profileName}).LastSecrets
	if v == nil {
		return nil, false
	}
	// A NON-NIL copy even when the stored set is empty: appending zero items to
	// a nil slice yields nil, which would report a remembered "none" as
	// "never recorded" and hand the next create back to the daemon's default.
	out := make([]string, 0, len(*v))
	out = append(out, (*v)...)
	return out, true
}

// RememberSecrets records the secret set a spawn actually sent.
//
// An empty set IS recorded, as a NON-NIL empty slice: `--secrets none` is a
// decision (this child gets nothing), and a nil here would mean "never
// recorded" and hand the next bare create back to the daemon's default. The
// slice is copied because the caller's request slice keeps being read after
// this returns.
func RememberSecrets(profileName string, patterns []string) {
	if profileName == "" {
		return
	}
	stored := make([]string, 0, len(patterns))
	stored = append(stored, patterns...)
	UpdateScoped(Scope{Profile: profileName}, func(s *State) {
		s.LastSecrets = &stored
	})
}
