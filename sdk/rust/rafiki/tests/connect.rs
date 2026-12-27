// SPDX-License-Identifier: Apache-2.0
//! The wire, end to end against an in-process daemon stub on 127.0.0.1:0.
//!
//! Each test spawns its own hyper server, so nothing here needs a rafikid (the
//! live-daemon test is `tests/daemon.rs`). Everything is offline.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt as _;
use http::{HeaderValue, Request, Response};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use prost::Message as _;
use rafiki::{pb, Client, API_LEVEL, BASE_API_LEVEL, EPOCH, MIN_DAEMON_LEVEL};

mod common;
use common::*;

#[tokio::test]
async fn unary_success() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let stub: Stub = Arc::new(move |req: Request<Incoming>| {
        let recorded = recorded.clone();
        Box::pin(async move {
            let path = req.uri().path().to_string();
            let content_type = header_of(&req, "content-type").unwrap_or_default();
            let epoch = header_of(&req, "rafiki-protocol").unwrap_or_default();
            let body = req
                .into_body()
                .collect()
                .await
                .expect("the request body")
                .to_bytes();
            let request = pb::GetHistoryRequest::decode(body).expect("a GetHistoryRequest");
            recorded
                .lock()
                .expect("lock")
                .push((path, content_type, epoch, request.child_id));
            let reply = pb::GetHistoryResponse {
                events: vec![event("c_1", 7)],
            };
            Ok(with_epoch(Response::new(full(reply.encode_to_vec()))))
        })
    });
    let url = serve(stub).await;

    let client = Client::new(&url, None).expect("a client");
    let request = pb::GetHistoryRequest {
        child_id: "c_1".to_string(),
        ..Default::default()
    };
    let response = client.get_history(&request).await.expect("get_history");
    assert_eq!(
        response.events,
        vec![event("c_1", 7)],
        "the response message decodes"
    );

    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    let (path, content_type, epoch, child_id) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/GetHistory");
    assert_eq!(content_type, "application/proto");
    assert_eq!(epoch, EPOCH);
    assert_eq!(child_id, "c_1", "the request message encodes");
}

#[tokio::test]
async fn list_conversations_round_trips_the_page() {
    let seen = Arc::new(Mutex::new(Vec::new()));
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
            let request =
                pb::ListConversationsRequest::decode(body).expect("a ListConversationsRequest");
            recorded.lock().expect("lock").push((
                path,
                request.parent_conversation_id,
                request.states.clone(),
            ));
            let reply = pb::ListConversationsResponse {
                rows: vec![pb::ConversationListing {
                    id: "conv-1".to_string(),
                    name: "rewrite".to_string(),
                    child_count: 2,
                    state: pb::ConversationState::Open as i32,
                    ..Default::default()
                }],
                next_cursor: "cur-1".to_string(),
            };
            Ok(with_epoch(Response::new(full(reply.encode_to_vec()))))
        })
    });
    let url = serve(stub).await;

    let client = Client::new(&url, None).expect("a client");
    let request = pb::ListConversationsRequest {
        parent_conversation_id: "conv-0".to_string(),
        states: vec![pb::ConversationState::Open as i32],
        ..Default::default()
    };
    let response = client
        .list_conversations(&request)
        .await
        .expect("list_conversations");
    assert_eq!(response.rows.len(), 1, "the response message decodes");
    assert_eq!(response.rows[0].id, "conv-1");
    assert_eq!(response.rows[0].state, pb::ConversationState::Open as i32);
    assert_eq!(response.next_cursor, "cur-1");

    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    let (path, parent, states) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/ListConversations");
    assert_eq!(parent, "conv-0", "the request message encodes");
    assert_eq!(states, &vec![pb::ConversationState::Open as i32]);
}

#[tokio::test]
async fn memory_paths_page_sends_node_query() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let stub: Stub = Arc::new(move |req: Request<Incoming>| {
        let recorded = recorded.clone();
        Box::pin(async move {
            let path = req.uri().path().to_string();
            let epoch = header_of(&req, "rafiki-protocol");
            let body = req.into_body().collect().await.expect("request").to_bytes();
            recorded.lock().expect("lock").push((path, epoch, body));
            let reply = pb::MemoryPathsResponse {
                paths: vec![
                    pb::MemoryPath {
                        path: "user.work".to_string(),
                        memory: true,
                        memories: 3,
                        tasks: 2,
                        ..Default::default()
                    },
                    pb::MemoryPath {
                        path: "user.other".to_string(),
                        tasks: 1,
                        ..Default::default()
                    },
                ],
                next_page_token: "next".to_string(),
            };
            Ok(with_epoch(Response::new(full(reply.encode_to_vec()))))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("client");
    let request = pb::MemoryPathsRequest {
        prefix: "user".to_string(),
        children: true,
        limit: 2,
        page_token: "previous".to_string(),
        ..Default::default()
    };
    let page = client.memory_paths_page(&request).await.expect("page");
    assert_eq!(page.paths.len(), 2);
    assert_eq!(page.paths[0].path, "user.work");
    assert!(page.paths[0].memory);
    assert_eq!(page.paths[0].memories, 3);
    assert_eq!(page.paths[0].tasks, 2);
    assert!(!page.paths[1].memory);
    assert_eq!(page.next_page_token, "next");
    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    let (path, epoch, body) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/MemoryPaths");
    assert_eq!(epoch.as_deref(), Some(EPOCH));
    // Only prefix (1), children (3), limit (4), and page token (5) are sent.
    assert_eq!(&body[..], b"\x0a\x04user\x18\x01\x20\x02\x2a\x08previous");
}

#[tokio::test]
async fn unary_without_the_epoch_header_is_a_protocol_mismatch() {
    // A 200 with a valid body: only the missing epoch marks the daemon stale.
    let stub: Stub = Arc::new(|_req: Request<Incoming>| {
        Box::pin(async move {
            Ok(Response::new(full(
                pb::GetHistoryResponse::default().encode_to_vec(),
            )))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");
    let err = client
        .get_history(&pb::GetHistoryRequest::default())
        .await
        .expect_err("a stale daemon");
    assert!(err.is_protocol_mismatch(), "{err}");
    assert!(
        err.message.contains(&format!("this client speaks {EPOCH}")),
        "our own message, not the daemon's: {}",
        err.message
    );
    assert!(err.message.contains("none"), "{}", err.message);
}

#[tokio::test]
async fn the_daemons_own_protocol_mismatch_is_not_masked() {
    // A daemon-authored sentence with no epoch of its own to go stale: the
    // subject here is that the client surfaces it verbatim, not the number.
    let daemon_message =
        "this daemon speaks a newer rafiki protocol; upgrade your rafiki client (peer sent none)";
    let stub: Stub = Arc::new(move |_req: Request<Incoming>| {
        Box::pin(async move {
            // ErrorInfo{reason: "protocol_mismatch"} as a Connect error body.
            let mut info = vec![0x0a, 17];
            info.extend_from_slice(b"protocol_mismatch");
            use base64::Engine as _;
            let value = base64::engine::general_purpose::STANDARD.encode(info);
            let body = serde_json::json!({
                "code": "failed_precondition",
                "message": daemon_message,
                "details": [{"type": "google.rpc.ErrorInfo", "value": value}],
            })
            .to_string();
            let mut response = Response::new(full(body));
            *response.status_mut() = http::StatusCode::BAD_REQUEST;
            Ok(with_epoch(response))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");
    let err = client
        .get_history(&pb::GetHistoryRequest::default())
        .await
        .expect_err("the daemon's refusal");
    assert!(err.is_protocol_mismatch(), "{err}");
    assert_eq!(err.message, daemon_message);
}

#[tokio::test]
async fn a_non_200_becomes_the_connect_error_it_names() {
    let stub: Stub = Arc::new(|_req: Request<Incoming>| {
        Box::pin(async move {
            let body = serde_json::json!({
                "code": "not_found",
                "message": "no such child: c_9",
            })
            .to_string();
            let mut response = Response::new(full(body));
            *response.status_mut() = http::StatusCode::NOT_FOUND;
            Ok(with_epoch(response))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");
    let err = client
        .get_child(&pb::GetChildRequest {
            child_id: "c_9".to_string(),
            ..Default::default()
        })
        .await
        .expect_err("no such child");
    assert!(err.is_not_found(), "{err}");
    assert_eq!(err.message, "no such child: c_9");
    assert_eq!(err.http_status, Some(404));
}

/// A stub that answers a stream request with `body`.
fn stream_stub(body: impl Fn() -> TestBody + Send + Sync + 'static) -> Stub {
    Arc::new(move |req: Request<Incoming>| {
        let body = body();
        Box::pin(async move {
            read_stream_request(req).await;
            Ok(with_epoch(Response::new(body)))
        })
    })
}

/// `frames` as a body factory, cloned per request.
fn frames_body(parts: Vec<Bytes>) -> impl Fn() -> TestBody + Send + Sync + 'static {
    let parts = Arc::new(parts);
    move || frames(parts.as_ref().clone())
}

#[tokio::test]
async fn stream_yields_every_message_then_a_clean_end() {
    // Two envelopes in ONE frame, then the trailer in its own frame: the
    // reader must slice exactly rather than trust frame boundaries.
    let mut packed = BytesMut::from(&envelop(0, &event("c_1", 1).encode_to_vec())[..]);
    packed.extend_from_slice(&envelop(0, &event("c_1", 2).encode_to_vec()));
    let url = serve(stream_stub(frames_body(vec![
        packed.freeze(),
        end_of_stream(r#"{"error": null}"#),
    ])))
    .await;
    let client = Client::new(&url, None).expect("a client");
    let stream = client
        .stream_events(&pb::StreamEventsRequest::default(), Duration::from_secs(5))
        .await
        .expect("stream_events");
    futures_util::pin_mut!(stream);
    assert_eq!(
        stream.next().await.expect("first").expect("an event"),
        event("c_1", 1)
    );
    assert_eq!(
        stream.next().await.expect("second").expect("an event"),
        event("c_1", 2)
    );
    assert!(
        stream.next().await.is_none(),
        "a null-error trailer ends the stream"
    );
}

/// A Connect server stream ends with a flags-`0x02` envelope. A connection
/// that just stops after a complete message is a TRUNCATION: the message
/// arrives, then an error — never a clean `None`, which a consumer would read
/// as "settled" instead of "resume from my cursor".
#[tokio::test]
async fn stream_truncated_after_a_message_is_unavailable() {
    let url = serve(stream_stub(frames_body(vec![envelop(
        0,
        &event("c_3", 4).encode_to_vec(),
    )])))
    .await;
    let client = Client::new(&url, None).expect("a client");
    let stream = client
        .stream_events(&pb::StreamEventsRequest::default(), Duration::from_secs(5))
        .await
        .expect("stream_events");
    futures_util::pin_mut!(stream);
    assert_eq!(
        stream.next().await.expect("first").expect("an event"),
        event("c_3", 4)
    );
    let err = stream
        .next()
        .await
        .expect("an error, never a clean end")
        .expect_err("a truncated stream");
    assert!(err.is_unavailable(), "{err}");
    assert_eq!(
        err.message,
        "stream closed without an end-of-stream envelope"
    );
    assert!(stream.next().await.is_none(), "the error ends the stream");
}

/// The same truncation with nothing at all after the headers.
#[tokio::test]
async fn stream_ending_with_no_envelope_at_all_is_unavailable() {
    let url = serve(stream_stub(frames_body(Vec::new()))).await;
    let client = Client::new(&url, None).expect("a client");
    let stream = client
        .stream_events(&pb::StreamEventsRequest::default(), Duration::from_secs(5))
        .await
        .expect("stream_events");
    futures_util::pin_mut!(stream);
    let err = stream
        .next()
        .await
        .expect("an error, never a clean end")
        .expect_err("a truncated stream");
    assert!(err.is_unavailable(), "{err}");
    assert_eq!(
        err.message,
        "stream closed without an end-of-stream envelope"
    );
    assert!(stream.next().await.is_none(), "the error ends the stream");
}

#[tokio::test]
async fn stream_ending_in_an_error_trailer_yields_that_error() {
    let trailer = serde_json::json!({
        "error": {"code": "unauthenticated", "message": "invalid auth token"},
    })
    .to_string();
    let url = serve(stream_stub(frames_body(vec![
        envelop(0, &event("c_2", 3).encode_to_vec()),
        end_of_stream(&trailer),
    ])))
    .await;
    let client = Client::new(&url, None).expect("a client");
    let stream = client
        .stream_events(&pb::StreamEventsRequest::default(), Duration::from_secs(5))
        .await
        .expect("stream_events");
    futures_util::pin_mut!(stream);
    assert_eq!(
        stream.next().await.expect("first").expect("an event"),
        event("c_2", 3)
    );
    let err = stream
        .next()
        .await
        .expect("an error")
        .expect_err("an error");
    assert!(err.is_unauthenticated(), "{err}");
    assert_eq!(err.message, "invalid auth token");
    assert!(stream.next().await.is_none(), "the error ends the stream");
}

#[tokio::test]
async fn a_silent_stream_is_idle_within_the_budget() {
    let url = serve(stream_stub(silent)).await;
    let client = Client::new(&url, None).expect("a client");
    let idle = Duration::from_millis(150);
    let started = Instant::now();
    let stream = client
        .stream_events(&pb::StreamEventsRequest::default(), idle)
        .await
        .expect("the headers arrive; the body is silent");
    futures_util::pin_mut!(stream);
    let err = stream.next().await.expect("an error").expect_err("idle");
    let elapsed = started.elapsed();
    assert!(err.is_idle(), "{err}");
    assert_eq!(err.message, "stream idle");
    assert!(
        elapsed < idle + Duration::from_millis(500),
        "the idle budget bounded the wait: {elapsed:?}"
    );
}

#[tokio::test]
async fn a_stream_with_no_headers_yet_is_idle_within_the_budget() {
    // A stream's headers arrive with its first message: a daemon with nothing
    // to say yet sends no bytes at all, so the open itself is bounded.
    let stub: Stub = Arc::new(|_req: Request<Incoming>| {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(with_epoch(Response::new(full(Vec::new()))))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");
    let idle = Duration::from_millis(150);
    let started = Instant::now();
    let err = client
        .stream_events(&pb::StreamEventsRequest::default(), idle)
        .await
        .expect_err("idle");
    let elapsed = started.elapsed();
    assert!(err.is_idle(), "{err}");
    assert!(
        elapsed < idle + Duration::from_millis(500),
        "the idle budget bounded the open: {elapsed:?}"
    );
}

/// Serve both codecs and record every request's Authorization header.
async fn auth_stub() -> (String, Arc<Mutex<Vec<(String, Option<String>)>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let stub: Stub = Arc::new(move |req: Request<Incoming>| {
        let recorded = recorded.clone();
        Box::pin(async move {
            let streaming =
                header_of(&req, "content-type").as_deref() == Some("application/connect+proto");
            recorded.lock().expect("lock").push((
                if streaming {
                    "stream".to_string()
                } else {
                    "unary".to_string()
                },
                header_of(&req, "authorization"),
            ));
            let response = if streaming {
                Response::new(frames(vec![end_of_stream(r#"{"error": null}"#)]))
            } else {
                Response::new(full(pb::ListModelsResponse::default().encode_to_vec()))
            };
            Ok(with_epoch(response))
        })
    });
    (serve(stub).await, seen)
}

async fn call_both(client: &Client) {
    client
        .list_models(&pb::ListModelsRequest::default())
        .await
        .expect("list_models");
    let stream = client
        .stream_events(&pb::StreamEventsRequest::default(), Duration::from_secs(5))
        .await
        .expect("stream_events");
    futures_util::pin_mut!(stream);
    assert!(stream.next().await.is_none(), "the stub ends the stream");
}

#[tokio::test]
async fn the_token_rides_both_unary_and_stream_requests() {
    let (url, seen) = auth_stub().await;
    let client = Client::new(&url, Some("t0ken".to_string())).expect("a client");
    call_both(&client).await;
    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 2, "{seen:?}");
    for (kind, authorization) in seen.iter() {
        assert_eq!(authorization.as_deref(), Some("Bearer t0ken"), "{kind}");
    }
}

#[tokio::test]
async fn no_token_means_no_authorization_header() {
    let (url, seen) = auth_stub().await;
    let client = Client::new(&url, None).expect("a client");
    call_both(&client).await;
    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 2, "{seen:?}");
    for (kind, authorization) in seen.iter() {
        assert_eq!(authorization, &None, "{kind}");
    }
}

/// The bounds a consumer may rely on: a stream is a `futures_core::Stream`
/// that can be held across an await, and the client is shareable between tasks.
#[test]
fn the_public_bounds_hold() {
    fn stream_bounds<T>()
    where
        T: futures_core::Stream<Item = Result<pb::Event, rafiki::Error>> + Send + Unpin + 'static,
    {
    }
    fn client_bounds<T: Send + Sync + 'static>() {}
    stream_bounds::<rafiki::Streaming<pb::Event>>();
    client_bounds::<Client>();
}

/// A stub that answers every request with `status`, `body` and, when given,
/// that `Rafiki-Protocol`.
fn fixed(status: u16, body: &'static str, epoch: Option<&'static str>) -> Stub {
    Arc::new(move |_req: Request<Incoming>| {
        Box::pin(async move {
            let mut response = Response::new(full(body));
            *response.status_mut() = http::StatusCode::from_u16(status).expect("a status");
            if let Some(epoch) = epoch {
                response
                    .headers_mut()
                    .insert("rafiki-protocol", HeaderValue::from_static(epoch));
            }
            Ok(response)
        })
    })
}

/// A reverse proxy in front of a restarting daemon answers 502 with its own
/// page and no rafiki header. That is the retryable outage it looks like,
/// never a terminal protocol mismatch — on either codec.
#[tokio::test]
async fn a_proxy_502_without_the_epoch_header_is_unavailable() {
    let url = serve(fixed(502, "<html>bad gateway</html>", None)).await;
    let client = Client::new(&url, None).expect("a client");

    let err = client
        .get_history(&pb::GetHistoryRequest::default())
        .await
        .expect_err("a proxy outage");
    assert!(err.is_unavailable(), "unary: {err}");
    assert!(!err.is_protocol_mismatch(), "unary: {err}");

    let err = client
        .stream_events(&pb::StreamEventsRequest::default(), Duration::from_secs(5))
        .await
        .expect_err("a proxy outage");
    assert!(err.is_unavailable(), "stream: {err}");
    assert!(!err.is_protocol_mismatch(), "stream: {err}");
    assert_eq!(
        client.daemon_api_level(),
        None,
        "a proxy response with no rafiki header records no daemon level"
    );
}

/// A Connect error body with no rafiki header is a daemon from before the
/// epoch existed: a mismatch, not the error it names.
#[tokio::test]
async fn a_connect_error_without_the_epoch_header_is_a_protocol_mismatch() {
    let body = r#"{"code": "unimplemented", "message": "no such procedure"}"#;
    let url = serve(fixed(404, body, None)).await;
    let client = Client::new(&url, None).expect("a client");
    let err = client
        .get_history(&pb::GetHistoryRequest::default())
        .await
        .expect_err("a pre-epoch daemon");
    assert!(err.is_protocol_mismatch(), "{err}");
    assert!(
        err.message.contains("upgrade the daemon"),
        "{}",
        err.message
    );
}

/// A daemon NEWER than this client must not be told to upgrade: the client is
/// the one behind.
#[tokio::test]
async fn a_newer_daemon_says_upgrade_this_client() {
    let newer: &'static str = Box::leak(
        (EPOCH.parse::<u32>().expect("a numeric epoch") + 1)
            .to_string()
            .into_boxed_str(),
    );
    let url = serve(fixed(200, "", Some(newer))).await;
    let client = Client::new(&url, None).expect("a client");
    let err = client
        .get_history(&pb::GetHistoryRequest::default())
        .await
        .expect_err("a newer daemon");
    assert!(err.is_protocol_mismatch(), "{err}");
    assert!(
        err.message.contains("upgrade this client"),
        "{}",
        err.message
    );
    assert!(
        err.message.contains(&format!("protocol {newer}")),
        "{}",
        err.message
    );
}

/// A unary timeout leaves the call's outcome unknown, so it is
/// `deadline_exceeded` but never `is_idle()` — a caller resuming on idle must
/// not resend a `send` whose fate it does not know.
#[tokio::test]
async fn a_unary_timeout_is_not_idle() {
    let stub: Stub = Arc::new(|_req: Request<Incoming>| {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(with_epoch(Response::new(full(Vec::new()))))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None)
        .expect("a client")
        .with_timeout(Duration::from_millis(150));
    let err = client
        .send(&pb::SendRequest::default())
        .await
        .expect_err("a timeout");
    assert_eq!(err.code, rafiki::Code::DeadlineExceeded, "{err}");
    assert!(!err.is_idle(), "{err}");
}

/// `send` decodes the daemon's applied mode, and falls back to the requested
/// mode when the daemon leaves it unset or reports one this crate does not
/// know, without failing a Send that was accepted or retrying it. An empty
/// `message_id` (a handled slash command) comes back as is.
#[tokio::test]
async fn send_reports_the_applied_mode_and_falls_back_to_the_request() {
    let (prompt, steer, abort) = (
        pb::SendMode::Prompt as i32,
        pb::SendMode::Steer as i32,
        pb::SendMode::Abort as i32,
    );
    // (requested, reported, message_id, expected effective mode)
    let cases = [
        (prompt, prompt, "row", prompt),
        (prompt, steer, "row", steer),
        (steer, steer, "row", steer),
        (abort, abort, "", abort),
        (prompt, prompt, "", prompt),
        (prompt, 0, "row", prompt),
        (steer, 0, "row", steer),
        (prompt, 99, "row", prompt),
        (steer, -7, "row", steer),
    ];
    for (requested, reported, message_id, expected) in cases {
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let url = serve(recording_stub(
            seen.clone(),
            Arc::new(move |_| {
                // prost omits a zero on the wire, so reported = 0 is the
                // absent field a daemon that does not set it sends.
                let response = pb::SendResponse {
                    message_id: message_id.to_string(),
                    effective_mode: reported,
                    ..Default::default()
                };
                Response::new(full(response.encode_to_vec()))
            }),
        ))
        .await;
        let client = Client::new(&url, None).expect("a client");
        let request = pb::SendRequest {
            child_id: "c_x".into(),
            mode: requested,
            ..Default::default()
        };
        let response = client.send(&request).await.expect("an accepted Send");
        assert_eq!(
            response.effective_mode, expected,
            "requested {requested}, reported {reported}"
        );
        assert_eq!(response.message_id, message_id);
        let seen = seen.lock().expect("lock");
        assert_eq!(seen.len(), 1, "Send must not be retried");
        assert!(seen[0].0.ends_with("/Send"), "{}", seen[0].0);
    }
}

// ─── MCP OAuth: the three additive verbs ────────────────────────────────────
//
// They are ordinary unary RPCs on the Control service, so the transport is the
// one every other verb already uses: nothing here is new plumbing, and the
// point of these tests is the WIRE — the exact requests the SDK sends, the
// continuation outcome, the two refusals a caller must branch on, and the fact
// that no credential ever appears in a message.

/// Every request the stub saw: (path, body bytes).
type Seen = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

/// What a recorded stub answers for one request path.
type Reply = Arc<dyn Fn(&str) -> Response<TestBody> + Send + Sync>;

fn recording_stub(seen: Seen, reply: Reply) -> Stub {
    Arc::new(move |req: Request<Incoming>| {
        let seen = seen.clone();
        let reply = reply.clone();
        Box::pin(async move {
            let path = req.uri().path().to_string();
            let body = req
                .into_body()
                .collect()
                .await
                .expect("the request body")
                .to_bytes()
                .to_vec();
            let response = reply(&path);
            seen.lock().expect("lock").push((path, body));
            Ok(with_epoch(response))
        })
    })
}

#[tokio::test]
async fn begin_mcp_login_sends_the_exact_request_and_decodes_the_descriptor() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(
        seen.clone(),
        Arc::new(|_| {
            let reply = pb::BeginMcpLoginResponse {
                login_id: "ml-1".to_string(),
                authorize_url: "https://auth.example.net/authorize?client_id=rafiki".to_string(),
                redirect_port: 1456,
                callback_path: "/mcp/oauth/callback".to_string(),
                redirect_hosts: vec!["127.0.0.1".to_string()],
            };
            Response::new(full(reply.encode_to_vec()))
        }),
    );
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let request = pb::BeginMcpLoginRequest {
        config_path: "/srv/app/.mcp.json".to_string(),
        server: "linear".to_string(),
        scopes: vec!["tools:read".to_string(), "tools:write".to_string()],
    };
    let response = client
        .begin_mcp_login(&request)
        .await
        .expect("begin_mcp_login");
    assert_eq!(response.login_id, "ml-1");
    assert_eq!(response.redirect_port, 1456);
    assert_eq!(response.callback_path, "/mcp/oauth/callback");
    assert_eq!(response.redirect_hosts, vec!["127.0.0.1".to_string()]);

    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    let (path, body) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/BeginMcpLogin");
    let decoded =
        pb::BeginMcpLoginRequest::decode(body.as_slice()).expect("a BeginMcpLoginRequest");
    assert_eq!(decoded, request, "the request message encodes verbatim");
}

#[tokio::test]
async fn complete_mcp_login_answers_a_continuation_as_the_sole_outcome() {
    let stub: Stub = Arc::new(|_req: Request<Incoming>| {
        Box::pin(async move {
            // A step-up round: a continuation and NOTHING else. The SDK must
            // not read the absent final fields as a finished login.
            let reply = pb::CompleteMcpLoginResponse {
                continuation: Some(pb::BeginMcpLoginResponse {
                    login_id: "ml-1".to_string(),
                    authorize_url: "https://auth.example.net/authorize?scope=more".to_string(),
                    redirect_port: 1456,
                    callback_path: "/mcp/oauth/callback".to_string(),
                    redirect_hosts: vec!["127.0.0.1".to_string()],
                }),
                ..Default::default()
            };
            Ok(with_epoch(Response::new(full(reply.encode_to_vec()))))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let response = client
        .complete_mcp_login(&pb::CompleteMcpLoginRequest {
            login_id: "ml-1".to_string(),
            callback_query: "code=abc&state=xyz".to_string(),
        })
        .await
        .expect("complete_mcp_login");
    let continuation = response.continuation.expect("a continuation");
    assert_eq!(continuation.login_id, "ml-1", "the same login continues");
    assert!(continuation.authorize_url.contains("scope=more"));
    assert_eq!(
        response.server, "",
        "a continuation carries no final server"
    );
    assert_eq!(
        response.resource, "",
        "a continuation carries no final resource"
    );
    assert!(
        response.tools.is_empty(),
        "a continuation carries no tool list"
    );

    // And the final shape: one outcome, no continuation.
    let stub: Stub = Arc::new(|_req: Request<Incoming>| {
        Box::pin(async move {
            let reply = pb::CompleteMcpLoginResponse {
                server: "linear".to_string(),
                resource: "https://mcp.example.net/mcp".to_string(),
                account_id: String::new(),
                tools: vec!["create_issue".to_string(), "list_issues".to_string()],
                continuation: None,
            };
            Ok(with_epoch(Response::new(full(reply.encode_to_vec()))))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");
    let response = client
        .complete_mcp_login(&pb::CompleteMcpLoginRequest {
            login_id: "ml-1".to_string(),
            callback_query: "code=abc&state=xyz".to_string(),
        })
        .await
        .expect("complete_mcp_login");
    assert!(response.continuation.is_none());
    assert_eq!(response.server, "linear");
    assert_eq!(response.resource, "https://mcp.example.net/mcp");
    assert_eq!(response.tools, vec!["create_issue", "list_issues"]);
}

#[tokio::test]
async fn mcp_login_refusals_keep_their_codes() {
    for (code, expected) in [
        ("permission_denied", rafiki::Code::PermissionDenied),
        ("not_found", rafiki::Code::NotFound),
        ("invalid_argument", rafiki::Code::InvalidArgument),
    ] {
        let body = serde_json::json!({ "code": code, "message": "refused" }).to_string();
        let stub: Stub = Arc::new(move |_req: Request<Incoming>| {
            let body = body.clone();
            Box::pin(async move {
                let mut response = Response::new(full(body));
                *response.status_mut() = http::StatusCode::BAD_REQUEST;
                Ok(with_epoch(response))
            })
        });
        let url = serve(stub).await;
        let client = Client::new(&url, None).expect("a client");
        let err = client
            .begin_mcp_login(&pb::BeginMcpLoginRequest::default())
            .await
            .expect_err("a refusal");
        assert_eq!(err.code, expected, "{code}: {err}");
    }
}

#[tokio::test]
async fn delete_mcp_credential_carries_the_selector_and_returns_no_credential() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(
        seen.clone(),
        Arc::new(|_| Response::new(full(pb::DeleteMcpCredentialResponse {}.encode_to_vec()))),
    );
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let by_resource = pb::DeleteMcpCredentialRequest {
        resource: "https://mcp.example.net/mcp".to_string(),
        ..Default::default()
    };
    client
        .delete_mcp_credential(&by_resource)
        .await
        .expect("delete_mcp_credential");

    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, "/rafiki.v1.Control/DeleteMcpCredential");
    let decoded = pb::DeleteMcpCredentialRequest::decode(seen[0].1.as_slice()).expect("a request");
    assert_eq!(
        decoded, by_resource,
        "the selector encodes verbatim, config path empty"
    );
}

// ─── executors installed over ssh ───────────────────────────────────────────

/// The install transport reaches the daemon as the caller spelled it, and the
/// two install facts the daemon reports come back on the row. `mode` is a field
/// of the generated request, so the verb forwards it — this pins that the wire
/// really carries it rather than the SDK silently building a request of its own.
#[tokio::test]
async fn install_executor_carries_the_mode_and_decodes_the_install_facts() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(
        seen.clone(),
        Arc::new(|_| {
            let reply = pb::InstallExecutorResponse {
                executor: Some(pb::ExecutorRow {
                    id: "exec-1".to_string(),
                    machine: "ublk-s2".to_string(),
                    installed_via: "greyshift".to_string(),
                    installed_target: "brent@ublk-s2".to_string(),
                    install_mode: "direct".to_string(),
                    last_launch: "ok: direct launch started in 1.2s".to_string(),
                    ..Default::default()
                }),
            };
            Response::new(full(reply.encode_to_vec()))
        }),
    );
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let request = pb::InstallExecutorRequest {
        target: "brent@ublk-s2".to_string(),
        name: "ublk-s2".to_string(),
        mode: "direct".to_string(),
        ..Default::default()
    };
    let response = client
        .install_executor(&request)
        .await
        .expect("install_executor");

    let row = response.executor.expect("the installed row");
    assert_eq!(row.install_mode, "direct");
    assert_eq!(row.last_launch, "ok: direct launch started in 1.2s");

    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, "/rafiki.v1.Control/InstallExecutor");
    let decoded = pb::InstallExecutorRequest::decode(seen[0].1.as_slice())
        .expect("an InstallExecutorRequest");
    assert_eq!(decoded, request, "mode encodes verbatim");
}

#[tokio::test]
async fn render_memory_round_trips_the_wire() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let reply = pb::RenderMemoryResponse {
        text: "user/note: hook".into(),
        project: "".into(),
        rule: "none".into(),
        problems: vec!["project lookup failed: git timed out".into()],
        stats: Some(pb::MemoryRenderStats {
            total_bytes: 955,
            budget_bytes: 49152,
            index_bytes: 67,
            index_budget_bytes: 12288,
            index_entries: 1,
            estimated_tokens: 238,
            ..Default::default()
        }),
        ..Default::default()
    };
    let reply_bytes = Bytes::from(reply.encode_to_vec());
    let stub: Stub = Arc::new(move |req: Request<Incoming>| {
        let recorded = recorded.clone();
        let reply_bytes = reply_bytes.clone();
        Box::pin(async move {
            let method = req.method().clone();
            let path = req.uri().path().to_string();
            let body = req
                .into_body()
                .collect()
                .await
                .expect("request body")
                .to_bytes();
            let request = pb::RenderMemoryRequest::decode(body).expect("RenderMemoryRequest");
            recorded.lock().expect("lock").push((method, path, request));
            Ok(with_epoch(Response::new(full(reply_bytes))))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");
    let request = pb::RenderMemoryRequest {
        facts: Some(pb::MemoryProjectFacts {
            cwd: "/workspace".into(),
            remotes: vec![pb::MemoryProjectRemote {
                name: "origin".into(),
                url: "https://example.org/team/demo.git".into(),
            }],
            ..Default::default()
        }),
        facts_error: "git timed out".into(),
        section: "index".into(),
        ..Default::default()
    };
    assert_eq!(
        client.render_memory(&request).await.expect("render_memory"),
        reply
    );
    assert_eq!(
        seen.lock().expect("lock").as_slice(),
        &[(
            http::Method::POST,
            "/rafiki.v1.Control/RenderMemory".into(),
            request
        )],
    );
}

#[test]
fn memory_preconditions_and_filter_round_trip() {
    for expect_memory_id in [None, Some(String::new()), Some("row".into())] {
        let put = pb::PutMemoryRequest {
            expect_version: Some(0),
            expect_memory_id,
            ..Default::default()
        };
        let decoded = pb::PutMemoryRequest::decode(put.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, put);
    }
    let tree = pb::MemoryTreeRequest {
        meta_json: r#"{"tag":"prune"}"#.into(),
        ..Default::default()
    };
    let decoded = pb::MemoryTreeRequest::decode(tree.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded, tree);
}

#[tokio::test]
async fn worker_silence_kind_survives_history_and_stream() {
    let body = "No model output observed; inspect the worker before acting.";
    let mut notice = event("parent", 1);
    notice.payload = Some(pb::event::Payload::UserMessage(pb::UserMessage {
        injected: vec![pb::ContentBlock {
            index: 1,
            injected_kind: "worker-silence".into(),
            block: Some(pb::content_block::Block::Text(pb::TextBlock {
                text: body.into(),
            })),
        }],
        ..Default::default()
    }));
    let history = pb::GetHistoryResponse {
        events: vec![notice.clone()],
    }
    .encode_to_vec();
    let stub: Stub = Arc::new(move |req: Request<Incoming>| {
        let history = history.clone();
        Box::pin(async move {
            assert!(req.uri().path().ends_with("/GetHistory"));
            Ok(with_epoch(Response::new(full(history))))
        })
    });
    let client = Client::new(&serve(stub).await, None).expect("history client");
    let mut events = client
        .get_history(&pb::GetHistoryRequest {
            child_id: "parent".into(),
            ..Default::default()
        })
        .await
        .expect("history reply")
        .events;
    assert_eq!(events.len(), 1);
    let url = serve(stream_stub(frames_body(vec![
        envelop(0, &notice.encode_to_vec()),
        end_of_stream("{}"),
    ])))
    .await;
    let client = Client::new(&url, None).expect("stream client");
    let stream = client
        .stream_events(&pb::StreamEventsRequest::default(), Duration::from_secs(5))
        .await
        .expect("stream_events");
    futures_util::pin_mut!(stream);
    events.push(stream.next().await.expect("event").expect("decoded event"));
    assert!(stream.next().await.is_none());
    for event in events {
        let Some(pb::event::Payload::UserMessage(message)) = event.payload else {
            panic!("expected user-message event");
        };
        assert!(message.content.is_empty());
        assert_eq!(message.injected.len(), 1);
        let block = &message.injected[0];
        assert_eq!(block.injected_kind, "worker-silence");
        assert_eq!(block.index, 1);
        assert_eq!(
            block.block,
            Some(pb::content_block::Block::Text(pb::TextBlock {
                text: body.into()
            }))
        );
    }
}

/// The four secret-definition verbs address their procedures, and the spawn
/// `secrets` option keeps its tri-state on the wire. Each verb is a one-line
/// `unary(...)` forward, so the procedure-name string is the only thing that
/// can be wrong; this pins all four against a stub that records the request
/// path. `SpawnRequest.secrets` is the generated `Option<StringList>`, so the
/// test pins the option itself: absent stays absent, an empty list is an
/// explicit "none", and items arrive in order.
#[tokio::test]
async fn secret_definition_verbs_address_their_procedures() {
    let seen = Arc::new(Mutex::new(Vec::new()));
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
            // Some(secrets) for a Spawn, None for any other procedure: the
            // outer option distinguishes "not a spawn" from "a spawn that sent
            // no set", which is the tri-state under test.
            let secrets: Option<Option<pb::StringList>> = if path.ends_with("/Spawn") {
                let request = pb::SpawnRequest::decode(body).expect("a SpawnRequest");
                Some(request.secrets)
            } else {
                None
            };
            recorded.lock().expect("lock").push((path, secrets));
            Ok(with_epoch(Response::new(full(Bytes::new()))))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    client
        .put_secret_definition(&pb::PutSecretDefinitionRequest {
            definition: Some(pb::SecretDefinition {
                name: "github".to_string(),
                source: "rafiki".to_string(),
                ..Default::default()
            }),
        })
        .await
        .expect("put_secret_definition");
    client
        .delete_secret_definition(&pb::DeleteSecretDefinitionRequest {
            name: "github".to_string(),
        })
        .await
        .expect("delete_secret_definition");
    client
        .list_secret_definitions(&pb::ListSecretDefinitionsRequest {})
        .await
        .expect("list_secret_definitions");
    let written = client
        .put_secret_value(&pb::PutSecretValueRequest {
            name: "github".to_string(),
            field: "token".to_string(),
            value: b"hunter2-hunter2".to_vec(),
        })
        .await
        .expect("put_secret_value");
    assert_eq!(
        written.version, 0,
        "an empty stub answer decodes as the default message"
    );

    let spawn = |secrets| {
        let request = pb::SpawnRequest {
            cwd: "/work".to_string(),
            secrets,
            ..Default::default()
        };
        let client = &client;
        async move { client.spawn(&request).await }
    };
    spawn(None).await.expect("spawn with an absent set");
    spawn(Some(pb::StringList { items: vec![] }))
        .await
        .expect("spawn with an empty set");
    spawn(Some(pb::StringList {
        items: vec!["all".to_string(), "aws-*".to_string()],
    }))
    .await
    .expect("spawn with items");

    let seen = seen.lock().expect("lock");
    let paths: Vec<&str> = seen.iter().map(|(path, _)| path.as_str()).collect();
    assert_eq!(
        paths,
        vec![
            "/rafiki.v1.Control/PutSecretDefinition",
            "/rafiki.v1.Control/DeleteSecretDefinition",
            "/rafiki.v1.Control/ListSecretDefinitions",
            "/rafiki.v1.Control/PutSecretValue",
            "/rafiki.v1.Control/Spawn",
            "/rafiki.v1.Control/Spawn",
            "/rafiki.v1.Control/Spawn",
        ],
        "each verb must address its own procedure"
    );
    assert_eq!(
        seen[4].1,
        Some(None),
        "an absent spawn set must stay absent on the wire"
    );
    assert_eq!(
        seen[5].1,
        Some(Some(pb::StringList { items: vec![] })),
        "an explicit empty set must arrive as an empty StringList"
    );
    assert_eq!(
        seen[6].1,
        Some(Some(pb::StringList {
            items: vec!["all".to_string(), "aws-*".to_string()]
        })),
        "the patterns must arrive in order"
    );
}

/// Every request carries `Rafiki-Api-Level`, and a daemon that sends no level
/// header is the base level: its response is served and its level exposed.
#[tokio::test]
async fn api_level_header_is_sent_on_unary_and_stream_and_an_absent_level_is_the_base() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let stub: Stub = Arc::new(move |req: Request<Incoming>| {
        let recorded = recorded.clone();
        Box::pin(async move {
            let path = req.uri().path().to_string();
            let level = header_of(&req, "rafiki-api-level");
            let streaming =
                header_of(&req, "content-type").as_deref() == Some("application/connect+proto");
            recorded.lock().expect("lock").push((path, level));
            if streaming {
                read_stream_request(req).await;
                Ok(with_epoch(Response::new(frames(vec![end_of_stream(
                    r#"{"error": null}"#,
                )]))))
            } else {
                let _ = req.into_body().collect().await;
                Ok(with_epoch(Response::new(full(
                    pb::ListModelsResponse::default().encode_to_vec(),
                ))))
            }
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");
    assert_eq!(client.daemon_api_level(), None);
    call_both(&client).await;
    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 2, "{seen:?}");
    for (path, level) in seen.iter() {
        assert_eq!(level.as_deref(), Some(API_LEVEL), "{path}");
    }
    assert_eq!(client.daemon_api_level(), Some(BASE_API_LEVEL));
}

/// A daemon below the minimum API level is refused on unary and stream with a
/// terminal protocol mismatch saying to upgrade the daemon, and its level is
/// still exposed.
#[tokio::test]
async fn a_daemon_below_the_minimum_api_level_is_refused() {
    let stub: Stub = Arc::new(|req: Request<Incoming>| {
        Box::pin(async move {
            let streaming =
                header_of(&req, "content-type").as_deref() == Some("application/connect+proto");
            if streaming {
                read_stream_request(req).await;
                Ok(with_api_level(
                    with_epoch(Response::new(frames(vec![end_of_stream(
                        r#"{"error": null}"#,
                    )]))),
                    "7",
                ))
            } else {
                let _ = req.into_body().collect().await;
                Ok(with_api_level(
                    with_epoch(Response::new(full(
                        pb::ListModelsResponse::default().encode_to_vec(),
                    ))),
                    "7",
                ))
            }
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let err = client
        .list_models(&pb::ListModelsRequest::default())
        .await
        .expect_err("an old daemon");
    assert!(err.is_protocol_mismatch(), "unary: {err}");
    assert_eq!(err.code, rafiki::Code::FailedPrecondition, "unary: {err}");
    assert!(err.message.contains("upgrade the daemon"), "unary: {err}");
    assert!(err.message.contains("7"), "unary: {err}");
    assert!(
        err.message.contains(&MIN_DAEMON_LEVEL.to_string()),
        "unary: {err}"
    );
    assert_eq!(client.daemon_api_level(), Some(7));

    let err = client
        .stream_events(&pb::StreamEventsRequest::default(), Duration::from_secs(5))
        .await
        .expect_err("an old daemon");
    assert!(err.is_protocol_mismatch(), "stream: {err}");
    assert!(err.message.contains("upgrade the daemon"), "stream: {err}");
    assert_eq!(client.daemon_api_level(), Some(7));
}

/// A daemon far above the minimum is served, and its level is exposed.
#[tokio::test]
async fn a_daemon_far_above_the_minimum_api_level_is_served() {
    let stub: Stub = Arc::new(|req: Request<Incoming>| {
        Box::pin(async move {
            let _ = req.into_body().collect().await;
            Ok(with_api_level(
                with_epoch(Response::new(full(
                    pb::ListModelsResponse::default().encode_to_vec(),
                ))),
                "2147483647",
            ))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");
    client
        .list_models(&pb::ListModelsRequest::default())
        .await
        .expect("a newer daemon is served");
    assert_eq!(client.daemon_api_level(), Some(2_147_483_647));
}

/// A malformed API level is refused like one below the minimum.
#[tokio::test]
async fn a_malformed_api_level_is_refused() {
    let stub: Stub = Arc::new(|req: Request<Incoming>| {
        Box::pin(async move {
            let _ = req.into_body().collect().await;
            Ok(with_api_level(
                with_epoch(Response::new(full(
                    pb::ListModelsResponse::default().encode_to_vec(),
                ))),
                "abc",
            ))
        })
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");
    let err = client
        .list_models(&pb::ListModelsRequest::default())
        .await
        .expect_err("a malformed level");
    assert!(err.is_protocol_mismatch(), "{err}");
    assert!(err.message.contains("upgrade the daemon"), "{err}");
    assert_eq!(client.daemon_api_level(), Some(0));
}
