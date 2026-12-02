// SPDX-License-Identifier: Apache-2.0
//! Exercise the typed verbs through the binary Connect transport on loopback.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use base64::{engine::general_purpose::STANDARD_NO_PAD, Engine as _};
use http::{Request, Response};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use prost::Message;
use rafiki::{pb, Client, Code};

mod common;
use common::*;

const GEN: i64 = (1 << 53) + 1;
const AUTO_LOAD_PROBE: &[u8] = b"\x1a\x09auto-load";
const REVIEW_PROBE: &[u8] = &[8, 1];

fn error_response(status: u16, code: Code, message: &str) -> Response<TestBody> {
    let body = serde_json::json!({"code": code.as_str(), "message": message}).to_string();
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(full(body))
        .unwrap()
}

#[derive(Default, Clone)]
struct Wire {
    replies: Arc<Mutex<VecDeque<Response<TestBody>>>>,
    requests: Arc<Mutex<Vec<(String, Vec<u8>)>>>,
}

impl Wire {
    async fn client(&self) -> Client {
        self.client_with_fallback("fixture-user", |_, _| {
            error_response(500, Code::Internal, "unexpected request")
        })
        .await
    }

    async fn client_with_fallback(
        &self,
        token: &'static str,
        fallback: fn(&str, &[u8]) -> Response<TestBody>,
    ) -> Client {
        let wire = self.clone();
        let url = serve(Arc::new(move |req: Request<Incoming>| {
            let wire = wire.clone();
            Box::pin(async move {
                let method = req.uri().path().to_owned();
                assert_eq!(
                    header_of(&req, "content-type").as_deref(),
                    Some("application/proto")
                );
                assert_eq!(
                    header_of(&req, "rafiki-protocol").as_deref(),
                    Some(rafiki::EPOCH)
                );
                assert_eq!(
                    header_of(&req, "authorization").as_deref(),
                    Some(format!("Bearer {token}").as_str())
                );
                let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
                let reply = wire
                    .replies
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| fallback(&method, &body));
                wire.requests.lock().unwrap().push((method, body));
                Ok(with_epoch(reply))
            })
        }))
        .await;
        Client::new(&url, Some(token.into())).unwrap()
    }

    fn ok(&self, msg: impl Message) {
        self.replies
            .lock()
            .unwrap()
            .push_back(Response::new(full(msg.encode_to_vec())));
    }

    fn error(&self, status: u16, code: Code, message: &str) {
        self.replies
            .lock()
            .unwrap()
            .push_back(error_response(status, code, message));
    }

    fn assert_requests(&self, expected: &[(&str, Vec<u8>)]) {
        let got = self.requests.lock().unwrap();
        assert_eq!(got.len(), expected.len());
        for ((path, body), (method, want)) in got.iter().zip(expected) {
            assert_eq!(path, &format!("/rafiki.v1.Control/{method}"));
            assert_eq!(body, want, "{method}");
        }
    }
}

#[tokio::test]
async fn review_and_identity_round_trip() {
    let wire = Wire::default();
    let c = wire.client().await;
    let pending_at = prost_types::Timestamp {
        seconds: 123456789,
        nanos: 123456789,
    };
    let row = pb::PendingMemory {
        id: "m".into(),
        review_generation: GEN,
        pending_delete: true,
        pending_sha256: "a".repeat(64),
        live_sha256: "b".repeat(64),
        pending_at: Some(pending_at),
        pending_by_kind: pb::MemoryActorKind::ChildAgent as i32,
        ..Default::default()
    };
    let listing = pb::ListPendingMemoriesResponse {
        pending: vec![row.clone()],
        next_page_token: "next".into(),
    };
    wire.ok(listing.clone());
    let approve_reply = pb::ApproveMemoryResponse {
        memory: None,
        batch_id: "b".into(),
    };
    wire.ok(approve_reply.clone());
    wire.ok(pb::RejectMemoryResponse::default());
    let identity_reply = pb::PutProjectIdentityResponse {
        memory: Some(pb::MemoryRow {
            name: "identity".into(),
            ..Default::default()
        }),
    };
    wire.ok(identity_reply.clone());

    let page = pb::ListPendingMemoriesRequest {
        limit: 1,
        page_token: "prior".into(),
    };
    let got = c.list_pending_memories(&page).await.unwrap();
    assert_eq!(got, listing);
    let reviewed = &got.pending[0];
    let approve = pb::ApproveMemoryRequest {
        id: reviewed.id.clone(),
        expect_review_generation: reviewed.review_generation,
        expect_pending_sha256: reviewed.pending_sha256.clone(),
        expect_live_sha256: reviewed.live_sha256.clone(),
    };
    assert_eq!(c.approve_memory(&approve).await.unwrap(), approve_reply);
    let reject = pb::RejectMemoryRequest {
        id: approve.id.clone(),
        expect_review_generation: approve.expect_review_generation,
        expect_pending_sha256: approve.expect_pending_sha256.clone(),
        expect_live_sha256: approve.expect_live_sha256.clone(),
    };
    assert!(c.reject_memory(&reject).await.unwrap().memory.is_none());
    let identity = pb::PutProjectIdentityRequest {
        slug: "demo".into(),
        dirs: vec!["box:/work".into()],
        remotes: vec!["team/demo".into()],
    };
    assert_eq!(
        c.put_project_identity(&identity).await.unwrap(),
        identity_reply
    );
    wire.assert_requests(&[
        ("ListPendingMemories", page.encode_to_vec()),
        ("ApproveMemory", approve.encode_to_vec()),
        ("RejectMemory", reject.encode_to_vec()),
        ("PutProjectIdentity", identity.encode_to_vec()),
    ]);
}

#[tokio::test]
async fn trash_restore_move_and_delete_round_trip() {
    use pb::restore_memory_request::Target;

    let wire = Wire::default();
    let c = wire.client().await;
    let trash = pb::ListMemoryTrashRequest {
        limit: 2,
        page_token: "prior".into(),
        batch_id: Some("b".into()),
    };
    let trash_reply = pb::ListMemoryTrashResponse {
        next_page_token: "next".into(),
        entries: vec![pb::MemoryTrashEntry {
            id: "m".into(),
            batch_id: "b".into(),
            move_tombstone: true,
            deleted_at: Some(prost_types::Timestamp {
                seconds: 123,
                nanos: 456,
            }),
            ..Default::default()
        }],
    };
    wire.ok(trash_reply.clone());
    assert_eq!(c.list_memory_trash(&trash).await.unwrap(), trash_reply);
    let restore_id = pb::RestoreMemoryRequest {
        target: Some(Target::Id("m".into())),
        ..Default::default()
    };
    let conflict = pb::RestoreMemoryResponse {
        conflicts: vec![pb::MemoryConflict {
            kind: pb::MemoryConflictKind::Occupied as i32,
            path: "user.work".into(),
            name: "note".into(),
            id: "other".into(),
        }],
        ..Default::default()
    };
    wire.ok(conflict.clone());
    assert_eq!(c.restore_memory(&restore_id).await.unwrap(), conflict);
    let restore_batch = pb::RestoreMemoryRequest {
        target: Some(Target::BatchId("b".into())),
        selected_ids: vec!["m".into()],
        restore_as_path: Some("user.work".into()),
        restore_as_name: Some("new".into()),
    };
    let restored = pb::RestoreMemoryResponse {
        restored: 1,
        batch_id: "b".into(),
        ..Default::default()
    };
    wire.ok(restored.clone());
    assert_eq!(c.restore_memory(&restore_batch).await.unwrap(), restored);
    let forward = pb::MoveMemoryTreeRequest {
        source: "user.work".into(),
        destination: "user.other".into(),
        expect_count: Some(0),
        lift_caps: Some(false),
        ..Default::default()
    };
    wire.ok(pb::MoveMemoryTreeResponse {
        actual_count: Some(0),
        ..Default::default()
    });
    assert_eq!(
        c.move_memory_tree(&forward).await.unwrap().actual_count,
        Some(0)
    );
    let inverse = pb::MoveMemoryTreeRequest {
        inverse_batch_id: "old".into(),
        lift_caps: Some(true),
        ..Default::default()
    };
    let moved = pb::MoveMemoryTreeResponse {
        moved_memories: GEN,
        moved_tasks: 3,
        batch_id: "rn".into(),
        warnings: vec!["old slug".into()],
        ..Default::default()
    };
    wire.ok(moved.clone());
    assert_eq!(c.move_memory_tree(&inverse).await.unwrap(), moved);
    let tree = pb::DeleteMemoryTreeRequest {
        path: "user.work".into(),
        expect_count: Some(0),
        lift_caps: Some(false),
    };
    wire.ok(pb::DeleteMemoryTreeResponse {
        actual_count: Some(0),
        ..Default::default()
    });
    assert_eq!(
        c.delete_memory_tree(&tree).await.unwrap().actual_count,
        Some(0)
    );
    wire.ok(pb::ListPendingMemoriesResponse::default());
    let ids = pb::DeleteMemoriesRequest {
        ids: vec!["m".into()],
        lift_caps: Some(true),
    };
    let deleted = pb::DeleteMemoriesResponse {
        deleted: 1,
        batch_id: "b".into(),
        ..Default::default()
    };
    wire.ok(deleted.clone());
    assert_eq!(c.delete_memories(&ids).await.unwrap(), deleted);
    let unlifted = pb::DeleteMemoriesRequest {
        ids: vec!["m".into()],
        lift_caps: None,
    };
    wire.ok(deleted.clone());
    assert_eq!(c.delete_memories(&unlifted).await.unwrap(), deleted);
    wire.assert_requests(&[
        ("ListMemoryTrash", trash.encode_to_vec()),
        ("RestoreMemory", restore_id.encode_to_vec()),
        ("RestoreMemory", restore_batch.encode_to_vec()),
        ("MoveMemoryTree", forward.encode_to_vec()),
        ("MoveMemoryTree", inverse.encode_to_vec()),
        ("DeleteMemoryTree", tree.encode_to_vec()),
        ("ListPendingMemories", REVIEW_PROBE.to_vec()),
        ("DeleteMemories", ids.encode_to_vec()),
        ("DeleteMemories", b"\x0a\x01m".to_vec()), // IDs only; no lift and no probe
    ]);
}

#[tokio::test]
async fn default_and_opt_in_preview_round_trip() {
    let wire = Wire::default();
    let c = wire.client().await;
    wire.ok(pb::RenderMemoryResponse {
        text: "index".into(),
        ..Default::default()
    });
    assert_eq!(
        c.render_memory(&pb::RenderMemoryRequest::default())
            .await
            .unwrap()
            .text,
        "index"
    );
    let req = pb::RenderMemoryRequest {
        facts: Some(pb::MemoryProjectFacts {
            cwd: "/work".into(),
            machine_name: "box".into(),
            ..Default::default()
        }),
        section: "auto-load".into(),
        include_pending: true,
        preview_profile: Some(pb::MemoryPreviewProfile {
            kind: pb::MemoryPreviewKind::Child as i32,
            tool_subset: Some(pb::MemoryPreviewToolSubset::default()),
        }),
        ..Default::default()
    };
    let advanced = pb::RenderMemoryResponse {
        text: "hypothetical instructions".into(),
        project: "demo".into(),
        stats: Some(pb::MemoryRenderStats {
            auto_load_bytes: 25,
            auto_load_budget_bytes: 1024,
            omitted_count: 1,
            ..Default::default()
        }),
        pending: vec![pb::PendingMemory {
            id: "m".into(),
            pending_body: "hypothetical instructions".into(),
            review_generation: GEN,
            ..Default::default()
        }],
        entries: vec![pb::MemoryRenderEntry {
            id: "m".into(),
            section: "auto-load".into(),
            bytes: 25,
            ..Default::default()
        }],
        candidates: vec![pb::MemoryProjectCandidate {
            rule: "identity-dir".into(),
            slug: "demo".into(),
            detail: "box:/work".into(),
        }],
        ..Default::default()
    };
    wire.ok(pb::RenderMemoryResponse::default());
    wire.ok(advanced.clone());
    assert_eq!(c.render_memory(&req).await.unwrap(), advanced);
    wire.assert_requests(&[
        ("RenderMemory", vec![]),
        ("RenderMemory", AUTO_LOAD_PROBE.to_vec()),
        ("RenderMemory", req.encode_to_vec()),
    ]);
}

#[tokio::test]
async fn mutation_errors_are_not_replayed_or_replaced_with_legacy_calls() {
    let wire = Wire::default();
    let c = wire.client().await;
    let req = pb::ApproveMemoryRequest {
        id: "m".into(),
        expect_review_generation: GEN,
        expect_pending_sha256: "a".repeat(64),
        expect_live_sha256: "b".repeat(64),
    };
    let errors = [
        (
            400,
            Code::FailedPrecondition,
            "memory review is stale; refresh before deciding again",
        ),
        (404, Code::Unimplemented, "unknown procedure"),
        (503, Code::Unavailable, "response unavailable"),
    ];
    for (status, code, message) in errors {
        wire.error(status, code, message);
        let err = c.approve_memory(&req).await.unwrap_err();
        assert_eq!(
            (err.code, err.http_status, err.message.as_str(), err.reason),
            (code, Some(status), message, None)
        );
    }
    wire.assert_requests(&vec![("ApproveMemory", req.encode_to_vec()); errors.len()]);
}

#[tokio::test]
async fn capability_failure_stops_before_legacy_routes() {
    let wire = Wire::default();
    let c = wire.client().await;
    let mut expected = Vec::new();
    for (status, code) in [(403, Code::PermissionDenied), (503, Code::Unavailable)] {
        for req in [
            pb::RenderMemoryRequest {
                include_pending: true,
                ..Default::default()
            },
            pb::RenderMemoryRequest {
                section: "auto-load".into(),
                ..Default::default()
            },
            pb::RenderMemoryRequest {
                preview_profile: Some(pb::MemoryPreviewProfile::default()),
                ..Default::default()
            },
            pb::RenderMemoryRequest {
                facts: Some(pb::MemoryProjectFacts {
                    machine_name: "box".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ] {
            wire.error(status, code, "probe refused");
            let e = c.render_memory(&req).await.unwrap_err();
            assert_eq!(
                (e.code, e.http_status, e.message.as_str()),
                (code, Some(status), "probe refused")
            );
            expected.push(("RenderMemory", AUTO_LOAD_PROBE.to_vec()));
        }
        wire.error(status, code, "probe refused");
        let tree = pb::DeleteMemoryTreeRequest {
            path: "user.work".into(),
            expect_count: Some(1),
            lift_caps: Some(true),
        };
        let e = c.delete_memory_tree(&tree).await.unwrap_err();
        assert_eq!((e.code, e.http_status), (code, Some(status)));
        wire.error(status, code, "probe refused");
        let bulk = pb::DeleteMemoriesRequest {
            ids: vec!["m".into()],
            lift_caps: Some(true),
        };
        let e = c.delete_memories(&bulk).await.unwrap_err();
        assert_eq!((e.code, e.http_status), (code, Some(status)));
        expected.extend([
            ("ListPendingMemories", REVIEW_PROBE.to_vec()),
            ("ListPendingMemories", REVIEW_PROBE.to_vec()),
        ]);
    }
    wire.assert_requests(&expected);
}

#[tokio::test]
async fn success_is_not_cached_and_render_error_is_not_retried() {
    let wire = Wire::default();
    let c = wire.client().await;
    let req = pb::RenderMemoryRequest {
        include_pending: true,
        ..Default::default()
    };
    wire.ok(pb::RenderMemoryResponse::default());
    wire.error(503, Code::Unavailable, "render reply unavailable");
    assert_eq!(
        c.render_memory(&req).await.unwrap_err().code,
        Code::Unavailable
    );
    wire.ok(pb::RenderMemoryResponse::default());
    wire.error(
        403,
        Code::PermissionDenied,
        "named human required for pending",
    );
    assert_eq!(
        c.render_memory(&req).await.unwrap_err().code,
        Code::PermissionDenied
    );
    wire.error(400, Code::InvalidArgument, "section must be all or index");
    assert_eq!(
        c.render_memory(&req).await.unwrap_err().code,
        Code::InvalidArgument
    );
    wire.assert_requests(&[
        ("RenderMemory", AUTO_LOAD_PROBE.to_vec()),
        ("RenderMemory", req.encode_to_vec()),
        ("RenderMemory", AUTO_LOAD_PROBE.to_vec()),
        ("RenderMemory", req.encode_to_vec()),
        ("RenderMemory", AUTO_LOAD_PROBE.to_vec()),
    ]);
}

fn old_daemon(path: &str, body: &[u8]) -> Response<TestBody> {
    match path.rsplit('/').next().unwrap() {
        "RenderMemory" => {
            let req = pb::RenderMemoryRequest::decode(body).unwrap();
            // Legacy validates section, but ignores pending/profile/machine.
            if !matches!(req.section.as_str(), "" | "all" | "index") {
                return error_response(400, Code::InvalidArgument, "section must be all or index");
            }
            Response::new(full(
                pb::RenderMemoryResponse {
                    text: "legacy interactive preview".into(),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
        }
        // Old delete would mutate and return success even if it ignored lift_caps.
        "DeleteMemoryTree" | "DeleteMemories" => Response::new(full(vec![8, 1])),
        _ => error_response(404, Code::Unimplemented, "unknown procedure"),
    }
}

#[tokio::test]
async fn old_daemon_never_receives_opted_in_legacy_requests() {
    let wire = Wire::default();
    let c = wire.client_with_fallback("fixture-user", old_daemon).await;
    assert_eq!(
        c.render_memory(&pb::RenderMemoryRequest::default())
            .await
            .unwrap()
            .text,
        "legacy interactive preview"
    );
    for opts in [
        pb::RenderMemoryRequest {
            include_pending: true,
            ..Default::default()
        },
        pb::RenderMemoryRequest {
            preview_profile: Some(pb::MemoryPreviewProfile::default()),
            ..Default::default()
        },
    ] {
        let e = c.render_memory(&opts).await.unwrap_err();
        assert_eq!(
            (e.code, e.http_status, e.message.as_str()),
            (
                Code::InvalidArgument,
                Some(400),
                "section must be all or index"
            )
        );
    }
    for e in [
        c.delete_memory_tree(&pb::DeleteMemoryTreeRequest {
            path: "user.work".into(),
            expect_count: Some(1),
            lift_caps: Some(true),
        })
        .await
        .unwrap_err(),
        c.delete_memories(&pb::DeleteMemoriesRequest {
            ids: vec!["m".into()],
            lift_caps: Some(true),
        })
        .await
        .unwrap_err(),
    ] {
        assert_eq!(
            (e.code, e.http_status, e.message.as_str()),
            (Code::Unimplemented, Some(404), "unknown procedure")
        );
    }
    wire.assert_requests(&[
        ("RenderMemory", vec![]),
        ("RenderMemory", AUTO_LOAD_PROBE.to_vec()),
        ("RenderMemory", AUTO_LOAD_PROBE.to_vec()),
        ("ListPendingMemories", REVIEW_PROBE.to_vec()),
        ("ListPendingMemories", REVIEW_PROBE.to_vec()),
    ]);
}

#[tokio::test]
async fn lifted_delete_is_not_retried_after_successful_probe() {
    let wire = Wire::default();
    let c = wire.client().await;
    let req = pb::DeleteMemoryTreeRequest {
        path: "user.work".into(),
        expect_count: Some(1),
        lift_caps: Some(true),
    };
    wire.ok(pb::ListPendingMemoriesResponse::default());
    wire.error(503, Code::Unavailable, "delete reply unavailable");
    let e = c.delete_memory_tree(&req).await.unwrap_err();
    assert_eq!(
        (e.code, e.message.as_str()),
        (Code::Unavailable, "delete reply unavailable")
    );
    wire.assert_requests(&[
        ("ListPendingMemories", REVIEW_PROBE.to_vec()),
        ("DeleteMemoryTree", req.encode_to_vec()),
    ]);
}

fn interactive_preview_daemon(path: &str, body: &[u8]) -> Response<TestBody> {
    if !path.ends_with("/RenderMemory")
        || pb::RenderMemoryRequest::decode(body)
            .unwrap()
            .include_pending
    {
        return error_response(403, Code::PermissionDenied, "named human required");
    }
    Response::new(full(
        pb::RenderMemoryResponse {
            text: "owner-only preview".into(),
            ..Default::default()
        }
        .encode_to_vec(),
    ))
}

#[tokio::test]
async fn interactive_caller_simulates_child_but_cannot_read_pending() {
    let wire = Wire::default();
    let c = wire
        .client_with_fallback("fixture-interactive", interactive_preview_daemon)
        .await;
    let owner_preview = pb::RenderMemoryRequest {
        preview_profile: Some(pb::MemoryPreviewProfile {
            kind: pb::MemoryPreviewKind::Child as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        c.render_memory(&owner_preview).await.unwrap().text,
        "owner-only preview"
    );
    let pending = pb::RenderMemoryRequest {
        include_pending: true,
        ..owner_preview.clone()
    };
    let e = c.render_memory(&pending).await.unwrap_err();
    assert_eq!(
        (e.code, e.http_status, e.message.as_str()),
        (Code::PermissionDenied, Some(403), "named human required")
    );
    wire.assert_requests(&[
        ("RenderMemory", AUTO_LOAD_PROBE.to_vec()),
        ("RenderMemory", owner_preview.encode_to_vec()),
        ("RenderMemory", AUTO_LOAD_PROBE.to_vec()),
        ("RenderMemory", pending.encode_to_vec()),
    ]);
}

#[tokio::test]
async fn child_credential_does_not_gain_authority_from_child_profile() {
    let wire = Wire::default();
    let c = wire
        .client_with_fallback("fixture-child", |path, _| {
            assert_eq!(path, "/rafiki.v1.Control/RenderMemory");
            error_response(403, Code::PermissionDenied, "user credential required")
        })
        .await;
    let req = pb::RenderMemoryRequest {
        preview_profile: Some(pb::MemoryPreviewProfile {
            kind: pb::MemoryPreviewKind::Child as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    let e = c.render_memory(&req).await.unwrap_err();
    assert_eq!(
        (e.code, e.http_status, e.message.as_str()),
        (
            Code::PermissionDenied,
            Some(403),
            "user credential required"
        )
    );
    wire.assert_requests(&[("RenderMemory", AUTO_LOAD_PROBE.to_vec())]);
}

#[tokio::test]
async fn lifecycle_errors_carry_typed_error_info_not_message() {
    #[derive(Clone, PartialEq, prost::Message)]
    struct ErrorInfo {
        #[prost(string, tag = "1")]
        reason: String,
        #[prost(string, tag = "2")]
        domain: String,
    }

    let wire = Wire::default();
    let c = wire.client().await;
    let approve = pb::ApproveMemoryRequest {
        id: "m".into(),
        expect_review_generation: GEN,
        expect_pending_sha256: "a".repeat(64),
        expect_live_sha256: "b".repeat(64),
    };
    let restore = pb::RestoreMemoryRequest {
        target: Some(pb::restore_memory_request::Target::Id("m".into())),
        ..Default::default()
    };
    let movement = pb::MoveMemoryTreeRequest {
        source: "user.work".into(),
        destination: "user.other".into(),
        ..Default::default()
    };
    let cases = [
        (
            "ApproveMemory",
            "memory_stale_review",
            approve.encode_to_vec(),
        ),
        (
            "MoveMemoryTree",
            "memory_pending_locked",
            movement.encode_to_vec(),
        ),
        (
            "RestoreMemory",
            "memory_lifecycle_conflict",
            restore.encode_to_vec(),
        ),
    ];
    let mut expected = Vec::new();
    for (method, reason, bytes) in cases {
        let value = STANDARD_NO_PAD.encode(
            ErrorInfo {
                reason: reason.into(),
                domain: "rafiki".into(),
            }
            .encode_to_vec(),
        );
        let body = serde_json::json!({
            "code": "failed_precondition", "message": "refused",
            "details": [{"type": "google.rpc.ErrorInfo", "value": value}],
        });
        wire.replies.lock().unwrap().push_back(
            Response::builder()
                .status(400)
                .header("content-type", "application/json")
                .body(full(body.to_string()))
                .unwrap(),
        );
        let e = match method {
            "ApproveMemory" => c.approve_memory(&approve).await.unwrap_err(),
            "MoveMemoryTree" => c.move_memory_tree(&movement).await.unwrap_err(),
            "RestoreMemory" => c.restore_memory(&restore).await.unwrap_err(),
            _ => unreachable!(),
        };
        assert_eq!(
            (
                e.code,
                e.http_status,
                e.message.as_str(),
                e.reason.as_deref()
            ),
            (Code::FailedPrecondition, Some(400), "refused", Some(reason))
        );
        expected.push((method, bytes));
    }
    wire.assert_requests(&expected);
}
