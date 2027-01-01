// SPDX-License-Identifier: Apache-2.0

package protocol

import "strconv"

// Epoch is the rafiki wire-protocol version for the CLIENT link: the Connect
// control plane on both mounts. It is the last resort. An ordinary change to
// the client API is expressed as an API level (see below) and does not raise
// this constant; raising Epoch means the API-level scheme could not express
// the change and every client has to be replaced.
//
// A peer that sends no EpochHeader is epoch 1.
const Epoch = 8

// LinkEpoch is the rafiki wire-protocol version for the executor and daraja
// upgrade links (pkg/upgradeconn). Executors and daraja are upgraded with the
// daemon, so this is raised on every breaking change to those links. It is
// independent of Epoch and of the client API level.
const LinkEpoch = 8

// EpochHeader is the HTTP header carrying Epoch: every Connect request and
// response on the control plane, and the executor/daraja upgrade handshake.
// A request without it is an epoch-1 peer.
const EpochHeader = "Rafiki-Protocol"

// APILevelHeader is the HTTP header carrying the client API level on every
// Connect request and response. A peer that sends no APILevelHeader is
// BaseAPILevel.
const APILevelHeader = "Rafiki-Api-Level"

// APILevel is the client API level this build speaks. It is raised in the
// change that adds something a client has to ask about first; a client that
// only reads a new field needs no raise, because unset already says it is
// missing. See docs/reference/control-protocol.md "The protocol epoch and the
// client API level".
const APILevel = 10

// MinClientLevel is the oldest client API level the daemon serves. A client
// whose level is below it, or whose level header is malformed, is refused with
// FailedPrecondition and reason ErrProtocolMismatch.
const MinClientLevel = 8

// MinDaemonLevel is the oldest daemon API level clients work with. A response
// whose daemon level is below it, or whose level header is malformed, is
// refused. A higher daemon level is never a reason to refuse.
const MinDaemonLevel = 8

// BaseAPILevel is the level a peer that sends no APILevelHeader speaks.
const BaseAPILevel = 8

// ErrProtocolMismatch is the google.rpc.ErrorInfo reason a daemon attaches to
// the FailedPrecondition it answers a peer whose EpochHeader is missing or
// wrong or whose API level is below MinClientLevel (see pkg/rpcreason). It is
// deliberately NOT part of the general error vocabulary in types.go: it names
// a transport-level refusal, not a domain outcome.
const ErrProtocolMismatch = "protocol_mismatch"

// maxAPILevel is the largest level ParseAPILevel accepts: a positive decimal
// integer no greater than the maximum signed 32-bit value. A larger value is
// malformed, the same as a negative or non-decimal one, so every SDK agrees on
// what "huge" means without depending on its own integer width.
const maxAPILevel = 1<<31 - 1

// ParseAPILevel turns a Rafiki-Api-Level header's values into a level.
//
// values is the header's values as http.Header.Values returns them. No values
// means the header was absent, which is BaseAPILevel. Exactly one value must
// be a positive decimal integer no greater than 2^31-1 and parses to itself.
// Anything else (an empty value, zero, a negative number, a non-decimal
// spelling, more than one value, or a value out of range) is 0, which is below
// every minimum.
func ParseAPILevel(values []string) int {
	if len(values) == 0 {
		return BaseAPILevel
	}
	if len(values) != 1 {
		return 0
	}
	raw := values[0]
	if raw == "" {
		return 0
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0
		}
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 || n > maxAPILevel {
		return 0
	}
	return int(n)
}
