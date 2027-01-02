// SPDX-License-Identifier: Apache-2.0
//! The provider-key verbs and the `provider_keys` wire fields against an
//! in-process daemon stub on 127.0.0.1:0.
//!
//! Each verb is a one-line `unary` forward, so what these tests pin is the
//! procedure name, the fields on the wire, and the tri-state of
//! `SpawnRequest.provider_keys` and `SetSettingsRequest.provider_keys`. No
//! response carries a key value. Everything is offline.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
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

const KEY_VALUE: &str = "sk-value-never-echoed-0123456789";

#[tokio::test]
async fn provider_key_verbs_address_their_procedures() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(seen.clone(), Vec::new);
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let written = client
        .put_provider_key(&pb::PutProviderKeyRequest {
            provider: "openrouter".to_string(),
            name: "acme".to_string(),
            value: KEY_VALUE.to_string(),
            make_default: true,
        })
        .await
        .expect("put_provider_key");
    assert!(written.row.is_none(), "an empty answer decodes as default");

    let listed = client
        .list_provider_keys(&pb::ListProviderKeysRequest {})
        .await
        .expect("list_provider_keys");
    assert!(listed.rows.is_empty());

    client
        .set_default_provider_key(&pb::SetDefaultProviderKeyRequest {
            provider: "openrouter".to_string(),
            name: "acme".to_string(),
        })
        .await
        .expect("set_default_provider_key");

    let deleted = client
        .delete_provider_key(&pb::DeleteProviderKeyRequest {
            provider: "openrouter".to_string(),
            name: "acme".to_string(),
            force: true,
        })
        .await
        .expect("delete_provider_key");
    assert!(!deleted.deleted);

    client
        .set_background_spend(&pb::SetBackgroundSpendRequest { enabled: true })
        .await
        .expect("set_background_spend");

    let seen = seen.lock().expect("lock");
    let paths: Vec<&str> = seen.iter().map(|(path, _)| path.as_str()).collect();
    assert_eq!(
        paths,
        vec![
            "/rafiki.v1.Control/PutProviderKey",
            "/rafiki.v1.Control/ListProviderKeys",
            "/rafiki.v1.Control/SetDefaultProviderKey",
            "/rafiki.v1.Control/DeleteProviderKey",
            "/rafiki.v1.Control/SetBackgroundSpend",
        ],
        "each verb must address its own procedure"
    );

    let put =
        pb::PutProviderKeyRequest::decode(seen[0].1.as_slice()).expect("a PutProviderKeyRequest");
    assert_eq!(put.provider, "openrouter");
    assert_eq!(put.name, "acme");
    assert_eq!(put.value, KEY_VALUE);
    assert!(put.make_default);

    let default = pb::SetDefaultProviderKeyRequest::decode(seen[2].1.as_slice())
        .expect("a SetDefaultProviderKeyRequest");
    assert_eq!(default.provider, "openrouter");
    assert_eq!(default.name, "acme");

    let delete = pb::DeleteProviderKeyRequest::decode(seen[3].1.as_slice())
        .expect("a DeleteProviderKeyRequest");
    assert_eq!(delete.provider, "openrouter");
    assert_eq!(delete.name, "acme");
    assert!(delete.force, "force must travel on the wire");

    let background = pb::SetBackgroundSpendRequest::decode(seen[4].1.as_slice())
        .expect("a SetBackgroundSpendRequest");
    assert!(background.enabled);
}

#[tokio::test]
async fn provider_key_answers_map_metadata_and_never_a_value() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let reply_put = pb::PutProviderKeyResponse {
        row: Some(pb::ProviderKeyRow {
            provider: "openrouter".to_string(),
            name: "acme".to_string(),
            hint: "6789".to_string(),
            is_default: true,
            version: 2,
            created_at: None,
            updated_at: None,
        }),
    };
    let stub = recording_stub(seen.clone(), move || reply_put.encode_to_vec());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let written = client
        .put_provider_key(&pb::PutProviderKeyRequest {
            provider: "openrouter".to_string(),
            name: "acme".to_string(),
            value: KEY_VALUE.to_string(),
            make_default: true,
        })
        .await
        .expect("put_provider_key");
    let row = written.row.expect("the row");
    assert_eq!(row.name, "acme");
    assert_eq!(row.hint, "6789");
    assert!(row.is_default);
    assert_eq!(row.version, 2);
    assert!(
        !format!("{row:?}").contains(KEY_VALUE),
        "the answer must never contain the submitted value"
    );

    let seen = seen.lock().expect("lock");
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, "/rafiki.v1.Control/PutProviderKey");
}

#[tokio::test]
async fn list_provider_keys_maps_rows_background_and_central() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let reply = pb::ListProviderKeysResponse {
        rows: vec![pb::ProviderKeyRow {
            provider: "openrouter".to_string(),
            name: "acme".to_string(),
            hint: "6789".to_string(),
            ..Default::default()
        }],
        background_spend: true,
        central_providers: vec!["anthropic".to_string()],
    };
    let stub = recording_stub(seen.clone(), move || reply.encode_to_vec());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let listed = client
        .list_provider_keys(&pb::ListProviderKeysRequest {})
        .await
        .expect("list_provider_keys");
    assert_eq!(listed.rows.len(), 1);
    assert_eq!(listed.rows[0].hint, "6789");
    assert!(listed.background_spend);
    assert_eq!(listed.central_providers, vec!["anthropic".to_string()]);
}

#[tokio::test]
async fn delete_provider_key_answers_in_use_by() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let reply = pb::DeleteProviderKeyResponse {
        deleted: false,
        in_use_by: vec!["c_live".to_string()],
    };
    let stub = recording_stub(seen.clone(), move || reply.encode_to_vec());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let deleted = client
        .delete_provider_key(&pb::DeleteProviderKeyRequest {
            provider: "openrouter".to_string(),
            name: "acme".to_string(),
            force: false,
        })
        .await
        .expect("delete_provider_key");
    assert!(!deleted.deleted);
    assert_eq!(deleted.in_use_by, vec!["c_live".to_string()]);
}

#[tokio::test]
async fn spawn_and_set_settings_provider_keys_keep_their_tri_state() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub: Stub = {
        let seen = seen.clone();
        Arc::new(move |req: Request<Incoming>| {
            let seen = seen.clone();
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
                Ok(with_epoch(Response::new(full(Bytes::new()))))
            })
        })
    };
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let spawn = |provider_keys| {
        let request = pb::SpawnRequest {
            cwd: "/work".to_string(),
            provider_keys,
            ..Default::default()
        };
        let client = &client;
        async move { client.spawn(&request).await }
    };
    spawn(None).await.expect("spawn with absent keys");
    spawn(Some(pb::ProviderKeys {
        keys: HashMap::new(),
    }))
    .await
    .expect("spawn with an explicit empty selection");
    spawn(Some(pb::ProviderKeys {
        keys: HashMap::from([("openrouter".to_string(), "acme".to_string())]),
    }))
    .await
    .expect("spawn with a selection");

    client
        .set_settings(&pb::SetSettingsRequest {
            child_id: "c_1".to_string(),
            executors: None,
            secrets: None,
            provider_keys: None,
            notify: None,
            context_warning: None,
            claude_mcp_servers: None,
            claude_tools: None,
            tools: None,
            mcp_servers: None,
            skills: None,
        })
        .await
        .expect("set_settings without provider_keys");
    client
        .set_settings(&pb::SetSettingsRequest {
            child_id: "c_1".to_string(),
            executors: None,
            secrets: None,
            provider_keys: Some(pb::ProviderKeys {
                keys: HashMap::from([("openrouter".to_string(), "acme".to_string())]),
            }),
            notify: None,
            context_warning: None,
            claude_mcp_servers: None,
            claude_tools: None,
            tools: None,
            mcp_servers: None,
            skills: None,
        })
        .await
        .expect("set_settings with provider_keys");

    let seen = seen.lock().expect("lock");
    let spawns: Vec<pb::SpawnRequest> = seen
        .iter()
        .filter(|(path, _)| path.ends_with("/Spawn"))
        .map(|(_, body)| pb::SpawnRequest::decode(body.as_slice()).expect("a SpawnRequest"))
        .collect();
    assert_eq!(spawns.len(), 3);
    assert!(spawns[0].provider_keys.is_none(), "absent stays absent");
    assert_eq!(
        spawns[1].provider_keys,
        Some(pb::ProviderKeys {
            keys: HashMap::new()
        }),
        "an explicit empty selection stays a present empty message"
    );
    assert_eq!(
        spawns[2].provider_keys,
        Some(pb::ProviderKeys {
            keys: HashMap::from([("openrouter".to_string(), "acme".to_string())])
        })
    );

    let settings: Vec<pb::SetSettingsRequest> = seen
        .iter()
        .filter(|(path, _)| path.ends_with("/SetSettings"))
        .map(|(_, body)| {
            pb::SetSettingsRequest::decode(body.as_slice()).expect("a SetSettingsRequest")
        })
        .collect();
    assert_eq!(settings.len(), 2);
    assert!(settings[0].provider_keys.is_none(), "absent stays absent");
    assert_eq!(
        settings[1].provider_keys,
        Some(pb::ProviderKeys {
            keys: HashMap::from([("openrouter".to_string(), "acme".to_string())])
        })
    );
}
