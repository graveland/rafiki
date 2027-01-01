// SPDX-License-Identifier: Apache-2.0
//! A protobuf Connect client for rafiki's control plane.
//!
//! `rafikid` serves the RPCs in `proto/rafiki/v1/control.proto` over Connect
//! (`docs/reference/control-protocol.md` §2–2.3) on a unix socket and on an
//! optional TLS listener. This crate is the client for that plane: the same
//! shapes the Python SDK (`sdk/python/rafiki/connect.py`) and the Go CLI reach
//! it with, but with the **protobuf** codec rather than JSON.
//!
//! - [`Client::new`] takes an endpoint — `https://host:port[/prefix]` (TLS
//!   over rustls + ring), `http://host:port[/prefix]` (plain TCP), or a unix
//!   socket (`unix:///abs/path` or a bare `/abs/path`) — and an optional
//!   bearer token. The token is attached in the transport, once, for both
//!   unary and streaming calls.
//! - [`Client::unary`] and [`Client::server_stream`] are the two transports
//!   every typed verb rides; the verbs themselves (`get_history`,
//!   `stream_events`, `send`, `spawn`, …) take and return the generated
//!   messages in [`pb`].
//! - Errors are [`Error`] with a Connect [`Code`]. No unary call is retried.
//!   [`Client::follow_events`] is the one thing that re-opens: the event feed,
//!   resumed from the cursor it keeps, across idle windows, dropped
//!   connections and daemon restarts.
//!
//! The generated message types under `src/gen/` are produced by `make proto`
//! (via the `rafiki-gen` binary in this workspace) and committed. They are
//! never hand-edited.

// The generated docs mirror `control.proto`'s comments verbatim, and its ASCII
// tables contain tabs. Rewriting them in a generated file is not an option.
#![allow(clippy::tabs_in_doc_comments)]

// Generated: every message in the three protos is emitted, and only the ones
// the verbs reach are used here. Nothing in this wrapper is hand-written.
//
// `large_enum_variant`: a prost oneof's variant sizes follow the proto
// verbatim, so `question_change::Change::Upsert(Question)` carries the whole
// record beside a `String` and a `bool`. Boxing it would mean hand-editing
// generated code, which is never done; the generated enum is what the wire
// says it is.
#[allow(dead_code)]
#[allow(clippy::large_enum_variant)]
mod proto {
    pub mod rafiki {
        pub mod v1 {
            include!("gen/rafiki.v1.rs");
        }
        pub mod daraja {
            pub mod v1 {
                include!("gen/rafiki.daraja.v1.rs");
            }
        }
    }
}
/// Generated `rafiki.daraja.v1` messages, which Control's `Daraja*` RPCs carry.
pub use proto::rafiki::daraja::v1 as daraja_pb;
/// Generated `rafiki.v1` messages (control + event).
pub use proto::rafiki::v1 as pb;

mod client;
mod envelope;
mod error;
mod follow;
mod verbs;

pub use client::{Client, Streaming};
pub use error::{Code, Error};
pub use follow::{FollowPolicy, Followed, Following};

/// The wire-protocol epoch this client speaks, mirroring `pkg/protocol.Epoch`
/// (Go). Every request carries it in [`EPOCH_HEADER`]; every response must too,
/// or the daemon is stale and the call fails with a terminal
/// [`Error::is_protocol_mismatch`] rather than a retryable `unavailable`.
pub const EPOCH: &str = "8";

/// The HTTP header carrying [`EPOCH`] (`protocol.EpochHeader` in Go).
pub const EPOCH_HEADER: &str = "Rafiki-Protocol";

/// The client API level this crate speaks, mirroring `pkg/protocol.APILevel`.
/// Every request carries it in [`API_LEVEL_HEADER`]; a daemon whose level is
/// below [`MIN_DAEMON_LEVEL`] is refused with a terminal
/// [`Error::is_protocol_mismatch`].
pub const API_LEVEL: &str = "10";

/// The HTTP header carrying [`API_LEVEL`] (`protocol.APILevelHeader` in Go).
pub const API_LEVEL_HEADER: &str = "Rafiki-Api-Level";

/// The oldest daemon API level this client works with, mirroring
/// `pkg/protocol.MinDaemonLevel`.
pub const MIN_DAEMON_LEVEL: u32 = 8;

/// The level a daemon that sends no [`API_LEVEL_HEADER`] speaks, mirroring
/// `pkg/protocol.BaseAPILevel`.
pub const BASE_API_LEVEL: u32 = 8;

#[cfg(test)]
mod tests {
    /// `pkg/protocol` and the constants here are the same facts written twice,
    /// so a change in one place and not the other fails here instead of on the
    /// wire.
    #[test]
    fn epoch_matches_go() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../pkg/protocol/epoch.go"
        );
        let source =
            std::fs::read_to_string(path).unwrap_or_else(|err| panic!("read {path}: {err}"));
        for (name, wanted) in [
            ("EPOCH", format!("const Epoch = {}", super::EPOCH)),
            (
                "EPOCH_HEADER",
                format!("const EpochHeader = \"{}\"", super::EPOCH_HEADER),
            ),
            (
                "API_LEVEL",
                format!("const APILevel = {}", super::API_LEVEL),
            ),
            (
                "API_LEVEL_HEADER",
                format!("const APILevelHeader = \"{}\"", super::API_LEVEL_HEADER),
            ),
            (
                "MIN_DAEMON_LEVEL",
                format!("const MinDaemonLevel = {}", super::MIN_DAEMON_LEVEL),
            ),
            (
                "BASE_API_LEVEL",
                format!("const BaseAPILevel = {}", super::BASE_API_LEVEL),
            ),
        ] {
            assert!(
                source.lines().any(|line| line.trim() == wanted),
                "{path} has no `{wanted}` line: the Rust {name} and pkg/protocol have drifted"
            );
        }
    }
}
