// SPDX-License-Identifier: Apache-2.0
//! The set_settings verb against an in-process daemon stub on 127.0.0.1:0.
//!
//! The verb is a one-line `unary` forward, so what these tests pin is the
//! request's presence rules on the wire and the procedure name it addresses.
//! Everything is offline.

use std::sync::{Arc, Mutex};

use http::{Request, Response};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use prost::Message as _;
use rafiki::{pb, Client};

mod common;
use common::*;

type Seen = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

fn recording_stub(seen: Seen, reply: impl Fn() -> Vec<u8> + Send + Sync + 'static) -> Stub {
    let reply = Arc::new(reply);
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
            seen.lock().expect("lock").push((path, body));
            Ok(with_epoch(Response::new(full(reply()))))
        })
    })
}

#[tokio::test]
async fn set_settings_sends_present_fields_only() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(seen.clone(), || {
        pb::SetSettingsResponse {
            child_id: "c_1".to_string(),
            executors: Some(pb::StringList {
                items: vec!["pima".to_string(), "silvershift".to_string()],
            }),
            secrets: None,
            provider_keys: None,
            notify: Some("result".to_string()),
            context_warning: None,
            claude_mcp_servers: None,
            claude_tools: None,
            tools: None,
            mcp_servers: None,
            skills: None,
            warnings: vec![],
        }
        .encode_to_vec()
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let request = pb::SetSettingsRequest {
        child_id: "c_1".to_string(),
        executors: Some(pb::StringList {
            items: vec!["pima".to_string(), "silvershift".to_string()],
        }),
        secrets: None,
        provider_keys: None,
        notify: Some("result".to_string()),
        context_warning: None,
        claude_mcp_servers: None,
        claude_tools: None,
        tools: None,
        mcp_servers: None,
        skills: None,
    };
    let response = client.set_settings(&request).await.expect("set_settings");
    assert_eq!(response.child_id, "c_1");
    assert_eq!(response.executors, request.executors);
    assert!(response.secrets.is_none());
    assert_eq!(response.notify.as_deref(), Some("result"));

    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    let (path, body) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/SetSettings");
    let decoded = pb::SetSettingsRequest::decode(body.as_slice()).expect("a SetSettingsRequest");
    assert_eq!(
        decoded, request,
        "present fields encode and absent ones stay absent"
    );
    assert!(
        decoded.secrets.is_none(),
        "an absent secrets field must stay absent on the wire"
    );
}

#[tokio::test]
async fn set_settings_present_empty_secrets_is_present() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(seen.clone(), || {
        pb::SetSettingsResponse {
            child_id: "c_1".to_string(),
            executors: None,
            secrets: Some(pb::StringList { items: vec![] }),
            provider_keys: None,
            notify: None,
            context_warning: None,
            claude_mcp_servers: None,
            claude_tools: None,
            tools: None,
            mcp_servers: None,
            skills: None,
            warnings: vec![],
        }
        .encode_to_vec()
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let request = pb::SetSettingsRequest {
        child_id: "c_1".to_string(),
        executors: None,
        secrets: Some(pb::StringList { items: vec![] }),
        provider_keys: None,
        notify: None,
        context_warning: None,
        claude_mcp_servers: None,
        claude_tools: None,
        tools: None,
        mcp_servers: None,
        skills: None,
    };
    let response = client.set_settings(&request).await.expect("set_settings");
    assert_eq!(response.child_id, "c_1");
    assert_eq!(
        response.secrets,
        Some(pb::StringList { items: vec![] }),
        "a present-empty secrets set is echoed as present-empty"
    );
    assert!(response.executors.is_none());
    assert!(response.notify.is_none());

    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    let (path, body) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/SetSettings");
    let decoded = pb::SetSettingsRequest::decode(body.as_slice()).expect("a SetSettingsRequest");
    assert_eq!(
        decoded.secrets,
        Some(pb::StringList { items: vec![] }),
        "an explicit empty secrets set must arrive as an empty StringList"
    );
    assert!(decoded.executors.is_none());
    assert!(decoded.notify.is_none());
}

#[tokio::test]
async fn set_settings_context_warning_is_sent_and_echoed() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(seen.clone(), || {
        pb::SetSettingsResponse {
            child_id: "c_1".to_string(),
            executors: None,
            secrets: None,
            provider_keys: None,
            notify: None,
            context_warning: Some("0.6".to_string()),
            claude_mcp_servers: None,
            claude_tools: None,
            tools: None,
            mcp_servers: None,
            skills: None,
            warnings: vec![],
        }
        .encode_to_vec()
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let request = pb::SetSettingsRequest {
        child_id: "c_1".to_string(),
        executors: None,
        secrets: None,
        provider_keys: None,
        notify: None,
        context_warning: Some("0.6".to_string()),
        claude_mcp_servers: None,
        claude_tools: None,
        tools: None,
        mcp_servers: None,
        skills: None,
    };
    let response = client.set_settings(&request).await.expect("set_settings");
    assert_eq!(response.context_warning.as_deref(), Some("0.6"));
    assert!(response.executors.is_none());
    assert!(response.secrets.is_none());
    assert!(response.notify.is_none());

    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    let (path, body) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/SetSettings");
    let decoded = pb::SetSettingsRequest::decode(body.as_slice()).expect("a SetSettingsRequest");
    assert_eq!(decoded, request);
    assert_eq!(decoded.context_warning.as_deref(), Some("0.6"));
    assert!(decoded.executors.is_none());
    assert!(decoded.secrets.is_none());
    assert!(decoded.notify.is_none());
}

#[tokio::test]
async fn set_settings_context_warning_default_clears() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(seen.clone(), || {
        pb::SetSettingsResponse {
            child_id: "c_1".to_string(),
            executors: None,
            secrets: None,
            provider_keys: None,
            notify: None,
            context_warning: Some("default".to_string()),
            claude_mcp_servers: None,
            claude_tools: None,
            tools: None,
            mcp_servers: None,
            skills: None,
            warnings: vec![],
        }
        .encode_to_vec()
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let request = pb::SetSettingsRequest {
        child_id: "c_1".to_string(),
        executors: None,
        secrets: None,
        provider_keys: None,
        notify: None,
        context_warning: Some("default".to_string()),
        claude_mcp_servers: None,
        claude_tools: None,
        tools: None,
        mcp_servers: None,
        skills: None,
    };
    let response = client.set_settings(&request).await.expect("set_settings");
    assert_eq!(response.context_warning.as_deref(), Some("default"));

    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    let (path, body) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/SetSettings");
    let decoded = pb::SetSettingsRequest::decode(body.as_slice()).expect("a SetSettingsRequest");
    assert_eq!(decoded.context_warning.as_deref(), Some("default"));
}
