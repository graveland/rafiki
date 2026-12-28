// SPDX-License-Identifier: Apache-2.0

// Package push writes, seals and sends the push notifications of a daemon.
//
// A phone cannot hold a connection in the background, so the daemon pushes
// through a relay that holds Apple's push key (github.com/graveland/rafiki-relay).
// The relay sees which server pushes to which phone and when, and never the text:
// a Message is signed with the server's key and encrypted for one phone.
//
// The package has no database code. Which phones exist and what is due is in
// pkg/pushdb.
package push

import (
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"
	"time"
)

// Kind is something a phone can be told about. A phone chooses its kinds.
type Kind string

const (
	// KindQuestion is a question that waits for the operator.
	KindQuestion Kind = "question"
	// KindNotice is something an agent tells the operator without a question.
	KindNotice Kind = "notice"
	// KindMemory is a change of a standing instruction that an agent proposes and
	// the operator approves or rejects.
	KindMemory Kind = "memory"
	// KindTrouble says that a top-level agent failed or that its budget stopped it.
	KindTrouble Kind = "trouble"
	// KindResult is what a top-level agent recorded with agent_result.
	KindResult Kind = "result"
	// KindTest is the text of the test button. It is not a choice of a phone.
	KindTest Kind = "test"
	// KindClosed carries only IDs that no longer wait, for the app to take their
	// notifications away. It shows nothing and is not a choice of a phone.
	KindClosed Kind = "closed"
)

// Kinds are the kinds a phone can choose, in the order an app shows them.
var Kinds = []Kind{KindQuestion, KindNotice, KindMemory, KindTrouble, KindResult}

// NoticeKinds are the kinds that a Notice can have.
var NoticeKinds = []Kind{KindNotice, KindTrouble, KindResult}

// ValidKind reports whether a phone can choose k.
func ValidKind(k Kind) bool { return slices.Contains(Kinds, k) }

// DefaultRelay is the relay that holds the push key of the published app.
const DefaultRelay = "https://rafiki-relay.graveland.dev"

// EnvRelays is the environment variable of the push.relays setting.
const EnvRelays = "RAFIKI_PUSH_RELAYS"

// ParseRelays reads a comma-separated list of relay addresses. An empty list
// means that this daemon does not push.
//
// An address is https without a path. Plain http is accepted for a loopback
// address only, which is how a relay is tested.
func ParseRelays(s string) ([]string, error) {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimRight(strings.TrimSpace(part), "/")
		if part == "" {
			continue
		}
		u, err := url.Parse(part)
		if err != nil || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("push relay %q is not an address like %s", part, DefaultRelay)
		}
		if u.Scheme != "https" && (u.Scheme != "http" || !loopback(u.Hostname())) {
			return nil, fmt.Errorf("push relay %q must use https", part)
		}
		if !slices.Contains(out, part) {
			out = append(out, part)
		}
	}
	return out, nil
}

func loopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

// DeviceState says whether a phone gets notifications.
type DeviceState string

const (
	DeviceActive DeviceState = "active"
	// DeviceGone means that the relay no longer knows the phone or its permit.
	// It gets nothing until the app is opened on it.
	DeviceGone DeviceState = "gone"
	// DeviceSignedOut means that the login the phone was added with has expired.
	DeviceSignedOut DeviceState = "signed_out"
)

// Device is one phone of one user.
type Device struct {
	ID    string
	Owner string
	// InstallID is chosen by the app and stays the same when its permit changes,
	// so a phone that registers again replaces its own row.
	InstallID string
	Name      string
	Relay     string
	Permit    string
	// MessageKey is the X25519 public key that messages are encrypted for.
	MessageKey []byte
	Kinds      []Kind
	// Badge says whether the app shows a number on its icon.
	Badge         bool
	State         DeviceState
	CreatedAt     time.Time
	UpdatedAt     time.Time
	LastSuccessAt *time.Time
	LastError     string
	LastErrorAt   *time.Time
}

// Notice is something the operator should know and need not answer: what an agent
// says with notify_operator, its trouble, or its result.
type Notice struct {
	ID      string
	Kind    Kind
	Owner   string
	AgentID string
	// Agent is the name the agent had.
	Agent     string
	Title     string
	Body      string
	CreatedAt time.Time
}

// Setup is what an app needs to know before it adds its phone.
type Setup struct {
	// Off is empty when this daemon pushes, and otherwise says why it does not.
	Off       string
	ServerKey []byte
	Relays    []string
	Kinds     []Kind
}
