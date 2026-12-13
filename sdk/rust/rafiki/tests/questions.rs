// SPDX-License-Identifier: Apache-2.0
//! The operator-question verbs against an in-process daemon stub: every verb
//! encodes the request a test expects, and the watch decodes the snapshot,
//! its end marker and the live changes a daemon sends.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt as _;
use http::{Request, Response};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use prost::Message as ProstMessage;
use rafiki::{pb, Client, Code};

mod common;
use common::*;

type Seen = Arc<Mutex<Vec<(String, Bytes)>>>;

/// A stub that records every (path, body) and answers an empty 200, which is
/// the empty message for every response type.
async fn recording_stub() -> (String, Seen) {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let stub: Stub = Arc::new(move |req: Request<Incoming>| {
        let recorded = recorded.clone();
        Box::pin(async move {
            let path = req.uri().path().to_string();
            let body = req
                .into_body()
                .collect()
                .await
                .expect("the request body")
                .to_bytes();
            recorded.lock().expect("lock").push((path, body));
            Ok(with_epoch(Response::new(full(Bytes::new()))))
        })
    });
    (serve(stub).await, seen)
}

/// The one request the stub saw, checked to be `path` and decoded as `Req`.
fn only_request<Req: ProstMessage + Default>(seen: &Seen, path: &str) -> Req {
    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1, "exactly one call");
    let (got, body) = &seen[0];
    assert_eq!(got, &format!("/rafiki.v1.Control/{path}"));
    Req::decode(body.as_ref()).expect("the request message")
}

#[tokio::test]
async fn list_questions_carries_every_filter() {
    let (url, seen) = recording_stub().await;
    let client = Client::new(&url, None).expect("a client");
    let request = pb::ListQuestionsRequest {
        state: "open".to_string(),
        turn: "operator".to_string(),
        ledger: "ops".to_string(),
        group_id: "g_1".to_string(),
        asked_by: "c_1".to_string(),
        page_token: "tok".to_string(),
        limit: 25,
        ..Default::default()
    };
    let response = client
        .list_questions(&request)
        .await
        .expect("list_questions");
    assert!(response.questions.is_empty());
    assert_eq!(
        only_request::<pb::ListQuestionsRequest>(&seen, "ListQuestions"),
        request
    );
}

#[tokio::test]
async fn get_question_answers_the_record_and_its_thread() {
    let record = pb::Question {
        id: "q_1".to_string(),
        rev: 3,
        seq: 7,
        state: "answered".to_string(),
        answer_key: "yes".to_string(),
        answered_rev: Some(3),
        turn: "operator".to_string(),
        asker_closed: true,
        events: vec![pb::QuestionEvent {
            seq: 7,
            author_kind: "operator".to_string(),
            kind: "answer".to_string(),
            rev: 3,
            ..Default::default()
        }],
        ..Default::default()
    };
    let answer = record.clone();
    let stub: Stub = Arc::new(move |_req: Request<Incoming>| {
        let reply = pb::GetQuestionResponse {
            question: Some(answer.clone()),
        };
        Box::pin(async move { Ok(with_epoch(Response::new(full(reply.encode_to_vec())))) })
    });
    let url = serve(stub).await;

    let client = Client::new(&url, None).expect("a client");
    let request = pb::GetQuestionRequest {
        id: "q_1".to_string(),
    };
    let response = client.get_question(&request).await.expect("get_question");
    assert_eq!(response.question, Some(record));
}

#[tokio::test]
async fn create_question_carries_the_options_and_the_group() {
    let (url, seen) = recording_stub().await;
    let client = Client::new(&url, None).expect("a client");
    let request = pb::CreateQuestionRequest {
        ledger: "ops".to_string(),
        title: "ship it?".to_string(),
        body: "the template is gone".to_string(),
        options: vec![
            pb::QuestionOption {
                key: "yes".to_string(),
                label: "ship".to_string(),
                detail: "today".to_string(),
            },
            pb::QuestionOption {
                key: "no".to_string(),
                label: "hold".to_string(),
                detail: String::new(),
            },
        ],
        recommended: "yes".to_string(),
        reason: "it is ready".to_string(),
        group_id: "g_1".to_string(),
        new_group: false,
    };
    client
        .create_question(&request)
        .await
        .expect("create_question");
    assert_eq!(
        only_request::<pb::CreateQuestionRequest>(&seen, "CreateQuestion"),
        request
    );
}

#[tokio::test]
async fn update_question_carries_the_expected_revision() {
    let (url, seen) = recording_stub().await;
    let client = Client::new(&url, None).expect("a client");
    let request = pb::UpdateQuestionRequest {
        id: "q_1".to_string(),
        expect_rev: 3,
        title: "ship it today?".to_string(),
        body: "revised".to_string(),
        options: vec![pb::QuestionOption {
            key: "yes".to_string(),
            label: "ship".to_string(),
            detail: String::new(),
        }],
        recommended: "yes".to_string(),
        reason: "because".to_string(),
    };
    client
        .update_question(&request)
        .await
        .expect("update_question");
    assert_eq!(
        only_request::<pb::UpdateQuestionRequest>(&seen, "UpdateQuestion"),
        request
    );
}

#[tokio::test]
async fn withdraw_question_carries_the_expected_revision() {
    let (url, seen) = recording_stub().await;
    let client = Client::new(&url, None).expect("a client");
    let request = pb::WithdrawQuestionRequest {
        id: "q_1".to_string(),
        expect_rev: 4,
    };
    client
        .withdraw_question(&request)
        .await
        .expect("withdraw_question");
    assert_eq!(
        only_request::<pb::WithdrawQuestionRequest>(&seen, "WithdrawQuestion"),
        request
    );
}

#[tokio::test]
async fn reply_question_carries_the_revision_and_text() {
    let (url, seen) = recording_stub().await;
    let client = Client::new(&url, None).expect("a client");
    let request = pb::ReplyQuestionRequest {
        id: "q_1".to_string(),
        rev: 2,
        text: "which env?".to_string(),
    };
    client
        .reply_question(&request)
        .await
        .expect("reply_question");
    assert_eq!(
        only_request::<pb::ReplyQuestionRequest>(&seen, "ReplyQuestion"),
        request
    );
}

#[tokio::test]
async fn answer_question_carries_the_key_and_the_text() {
    let (url, seen) = recording_stub().await;
    let client = Client::new(&url, None).expect("a client");
    let request = pb::AnswerQuestionRequest {
        id: "q_1".to_string(),
        rev: 3,
        key: "yes".to_string(),
        text: "on friday".to_string(),
    };
    client
        .answer_question(&request)
        .await
        .expect("answer_question");
    assert_eq!(
        only_request::<pb::AnswerQuestionRequest>(&seen, "AnswerQuestion"),
        request
    );
}

#[tokio::test]
async fn answer_group_carries_exactly_the_listed_revisions() {
    let (url, seen) = recording_stub().await;
    let client = Client::new(&url, None).expect("a client");
    let request = pb::AnswerGroupRequest {
        group_id: "g_1".to_string(),
        items: vec![
            pb::QuestionRev {
                id: "q_2".to_string(),
                rev: 5,
            },
            pb::QuestionRev {
                id: "q_1".to_string(),
                rev: 2,
            },
        ],
    };
    client.answer_group(&request).await.expect("answer_group");
    assert_eq!(
        only_request::<pb::AnswerGroupRequest>(&seen, "AnswerGroup"),
        request
    );
}

/// One WatchQuestions request: ONE envelope, flags 0, a length covering the
/// rest of the body.
async fn read_watch_request(req: Request<Incoming>) -> pb::WatchQuestionsRequest {
    assert_eq!(
        header_of(&req, "content-type").as_deref(),
        Some("application/connect+proto")
    );
    let body = req
        .into_body()
        .collect()
        .await
        .expect("the request body")
        .to_bytes();
    assert_eq!(body[0], 0);
    let length = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
    assert_eq!(body.len(), 5 + length);
    pb::WatchQuestionsRequest::decode(&body[5..]).expect("a WatchQuestionsRequest")
}

#[tokio::test]
async fn watch_questions_streams_the_snapshot_its_marker_and_live_changes() {
    let seen: Arc<Mutex<Vec<pb::WatchQuestionsRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let changes = vec![
        pb::QuestionChange {
            seq: 2,
            change: Some(pb::question_change::Change::Upsert(pb::Question {
                id: "q_1".to_string(),
                seq: 2,
                state: "open".to_string(),
                ..Default::default()
            })),
        },
        pb::QuestionChange {
            seq: 5,
            change: Some(pb::question_change::Change::Upsert(pb::Question {
                id: "q_2".to_string(),
                seq: 5,
                state: "open".to_string(),
                ..Default::default()
            })),
        },
        // The marker carries no seq and no arm but the flag.
        pb::QuestionChange {
            seq: 0,
            change: Some(pb::question_change::Change::SnapshotEnd(true)),
        },
        pb::QuestionChange {
            seq: 7,
            change: Some(pb::question_change::Change::RemovedId("q_1".to_string())),
        },
    ];
    let scripted = changes.clone();
    let stub: Stub = Arc::new(move |req: Request<Incoming>| {
        let recorded = recorded.clone();
        let scripted = scripted.clone();
        Box::pin(async move {
            let request = read_watch_request(req).await;
            recorded.lock().expect("lock").push(request);
            let mut parts: Vec<Bytes> = scripted
                .iter()
                .map(|change| envelop(0, &change.encode_to_vec()))
                .collect();
            parts.push(end_of_stream(""));
            Ok(with_epoch(Response::new(frames(parts))))
        })
    });
    let url = serve(stub).await;

    let client = Client::new(&url, None).expect("a client");
    let request = pb::WatchQuestionsRequest {
        ledger: "ops".to_string(),
    };
    let mut stream = client
        .watch_questions(&request, Duration::from_secs(5))
        .await
        .expect("watch_questions");
    let mut got = Vec::new();
    while let Some(change) = stream.next().await {
        got.push(change.expect("a change"));
    }

    assert_eq!(got, changes);
    // seq is what a client compares: only a HIGHER seq for a question applies.
    assert!(got[3].seq > got[0].seq);
    assert_eq!(
        seen.lock().expect("lock").as_slice(),
        [request],
        "the ledger is on the wire"
    );
}

#[tokio::test]
async fn watch_questions_marks_an_empty_snapshot() {
    let stub: Stub = Arc::new(move |_req: Request<Incoming>| {
        let marker = pb::QuestionChange {
            seq: 0,
            change: Some(pb::question_change::Change::SnapshotEnd(true)),
        };
        let parts = vec![envelop(0, &marker.encode_to_vec()), end_of_stream("")];
        Box::pin(async move { Ok(with_epoch(Response::new(frames(parts)))) })
    });
    let url = serve(stub).await;

    let client = Client::new(&url, None).expect("a client");
    let mut stream = client
        .watch_questions(
            &pb::WatchQuestionsRequest::default(),
            Duration::from_secs(5),
        )
        .await
        .expect("watch_questions");
    let change = stream
        .next()
        .await
        .expect("a change")
        .expect("a snapshot marker");
    assert_eq!(
        change.change,
        Some(pb::question_change::Change::SnapshotEnd(true))
    );
    assert_eq!(change.seq, 0);
    assert!(stream.next().await.is_none(), "the stream ends cleanly");
}

#[tokio::test]
async fn watch_questions_surfaces_the_fell_behind_refusal() {
    let stub: Stub = Arc::new(move |_req: Request<Incoming>| {
        let trailer = end_of_stream(
            r#"{"error": {"code": "resource_exhausted", "message": "watch fell behind; reconnect"}}"#,
        );
        Box::pin(async move { Ok(with_epoch(Response::new(frames(vec![trailer])))) })
    });
    let url = serve(stub).await;

    let client = Client::new(&url, None).expect("a client");
    let mut stream = client
        .watch_questions(
            &pb::WatchQuestionsRequest::default(),
            Duration::from_secs(5),
        )
        .await
        .expect("watch_questions");
    let err = stream
        .next()
        .await
        .expect("the refusal")
        .expect_err("a refusal, not a change");
    assert_eq!(err.code, Code::ResourceExhausted);
    assert!(err.message.contains("reconnect"));
}

#[tokio::test]
async fn watch_questions_is_ended_by_its_idle_window() {
    let stub: Stub = Arc::new(move |_req: Request<Incoming>| {
        Box::pin(async move { Ok(with_epoch(Response::new(silent()))) })
    });
    let url = serve(stub).await;

    let client = Client::new(&url, None).expect("a client");
    let mut stream = client
        .watch_questions(
            &pb::WatchQuestionsRequest::default(),
            Duration::from_millis(50),
        )
        .await
        .expect("watch_questions");
    let err = stream
        .next()
        .await
        .expect("the idle end")
        .expect_err("a quiet watch is not a change");
    assert!(err.is_idle(), "{err}");
    assert_eq!(err.code, Code::DeadlineExceeded);
}

#[tokio::test]
async fn a_stale_revision_arrives_as_failed_precondition() {
    // The code a caller tests for "the question changed" is the wire's own:
    // nothing in this crate remaps a question refusal.
    let stub: Stub = Arc::new(move |_req: Request<Incoming>| {
        let body = br#"{"code":"failed_precondition","message":"question changed; reload it"}"#;
        Box::pin(async move {
            let mut response = Response::new(full(Bytes::from_static(body)));
            *response.status_mut() = http::StatusCode::BAD_REQUEST;
            Ok(with_epoch(response))
        })
    });
    let url = serve(stub).await;

    let client = Client::new(&url, None).expect("a client");
    let err = client
        .answer_question(&pb::AnswerQuestionRequest {
            id: "q_1".to_string(),
            rev: 2,
            key: "yes".to_string(),
            text: String::new(),
        })
        .await
        .expect_err("a stale revision is a refusal");
    assert_eq!(err.code, Code::FailedPrecondition);
}
