// SPDX-License-Identifier: Apache-2.0
//! The per-user MCP definition verbs and the `mcp_servers` wire field against
//! an in-process daemon stub on 127.0.0.1:0.
//!
//! Each verb is a one-line `unary` forward, so what these tests pin is the
//! procedure name, the fields on the wire, the tri-state of
//! `SpawnRequest.mcp_servers`, and the own-definition selector form of the MCP
//! OAuth verbs. Everything is offline.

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

fn recording_empty_stub(seen: Seen) -> Stub {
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
}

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
async fn mcp_definition_verbs_address_their_procedures() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_empty_stub(seen.clone());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let definition = pb::McpDefinition {
        name: "linear-acme".to_string(),
        method: "http".to_string(),
        url: "https://mcp.example.com/mcp".to_string(),
        argv: Vec::new(),
        executor: "greyshift-id".to_string(),
        headers: HashMap::from([(
            "Authorization".to_string(),
            "Bearer {secret:linear.token}".to_string(),
        )]),
        env: HashMap::new(),
    };
    client
        .put_mcp_definition(&pb::PutMcpDefinitionRequest {
            definition: Some(definition.clone()),
        })
        .await
        .expect("put_mcp_definition");
    client
        .list_mcp_definitions(&pb::ListMcpDefinitionsRequest {})
        .await
        .expect("list_mcp_definitions");
    client
        .delete_mcp_definition(&pb::DeleteMcpDefinitionRequest {
            name: "linear-acme".to_string(),
        })
        .await
        .expect("delete_mcp_definition");
    client
        .test_mcp_definition(&pb::TestMcpDefinitionRequest {
            name: "linear-acme".to_string(),
        })
        .await
        .expect("test_mcp_definition");

    let seen = seen.lock().expect("lock");
    let paths: Vec<&str> = seen.iter().map(|(path, _)| path.as_str()).collect();
    assert_eq!(
        paths,
        vec![
            "/rafiki.v1.Control/PutMcpDefinition",
            "/rafiki.v1.Control/ListMcpDefinitions",
            "/rafiki.v1.Control/DeleteMcpDefinition",
            "/rafiki.v1.Control/TestMcpDefinition",
        ],
        "each verb must address its own procedure"
    );

    let put = pb::PutMcpDefinitionRequest::decode(seen[0].1.as_slice())
        .expect("a PutMcpDefinitionRequest");
    assert_eq!(put.definition, Some(definition));

    let delete = pb::DeleteMcpDefinitionRequest::decode(seen[2].1.as_slice())
        .expect("a DeleteMcpDefinitionRequest");
    assert_eq!(delete.name, "linear-acme");

    let test = pb::TestMcpDefinitionRequest::decode(seen[3].1.as_slice())
        .expect("a TestMcpDefinitionRequest");
    assert_eq!(test.name, "linear-acme");
}

#[tokio::test]
async fn mcp_definition_answers_decode_rows_central_and_the_test_outcome() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let reply = pb::ListMcpDefinitionsResponse {
        rows: vec![pb::McpDefinitionRow {
            definition: Some(pb::McpDefinition {
                name: "linear-acme".to_string(),
                method: "http".to_string(),
                url: "https://mcp.example.com/mcp".to_string(),
                executor: "greyshift".to_string(),
                ..Default::default()
            }),
            version: 3,
            updated_at: None,
            tool_count: Some(7),
            tools_at: None,
            executor_connected: Some(true),
        }],
        central: vec![pb::McpCentralEntry {
            name: "hesabu".to_string(),
            method: "stdio".to_string(),
            replaced: false,
        }],
    };
    let stub = recording_stub(seen.clone(), move || reply.encode_to_vec());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let listed = client
        .list_mcp_definitions(&pb::ListMcpDefinitionsRequest {})
        .await
        .expect("list_mcp_definitions");
    assert_eq!(listed.rows.len(), 1);
    assert_eq!(listed.rows[0].version, 3);
    assert_eq!(listed.rows[0].tool_count, Some(7));
    assert_eq!(listed.rows[0].executor_connected, Some(true));
    assert_eq!(
        listed.rows[0]
            .definition
            .as_ref()
            .expect("the definition")
            .executor,
        "greyshift"
    );
    assert_eq!(listed.central.len(), 1);
    assert_eq!(listed.central[0].name, "hesabu");
    assert!(!listed.central[0].replaced);

    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let reply = pb::TestMcpDefinitionResponse {
        ok: false,
        error: "connection refused".to_string(),
        tools: Vec::new(),
        took: Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        }),
    };
    let stub = recording_stub(seen.clone(), move || reply.encode_to_vec());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");
    let outcome = client
        .test_mcp_definition(&pb::TestMcpDefinitionRequest {
            name: "linear-acme".to_string(),
        })
        .await
        .expect("test_mcp_definition");
    assert!(!outcome.ok, "a failed connection is an answer");
    assert_eq!(outcome.error, "connection refused");
    assert_eq!(
        outcome.took.expect("took"),
        prost_types::Duration {
            seconds: 1,
            nanos: 0,
        }
    );
}

#[tokio::test]
async fn spawn_mcp_servers_keeps_its_tri_state() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_empty_stub(seen.clone());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let spawn = |mcp_servers| {
        let request = pb::SpawnRequest {
            cwd: "/work".to_string(),
            mcp_servers,
            ..Default::default()
        };
        let client = &client;
        async move { client.spawn(&request).await }
    };
    spawn(None).await.expect("spawn with absent mcp_servers");
    spawn(Some(pb::StringList { items: Vec::new() }))
        .await
        .expect("spawn with an explicit empty set");
    spawn(Some(pb::StringList {
        items: vec!["all".to_string(), "linear-*".to_string()],
    }))
    .await
    .expect("spawn with a set");

    let seen = seen.lock().expect("lock");
    let spawns: Vec<pb::SpawnRequest> = seen
        .iter()
        .filter(|(path, _)| path.ends_with("/Spawn"))
        .map(|(_, body)| pb::SpawnRequest::decode(body.as_slice()).expect("a SpawnRequest"))
        .collect();
    assert_eq!(spawns.len(), 3);
    assert_eq!(spawns[0].mcp_servers, None, "absent stays absent");
    assert_eq!(
        spawns[1].mcp_servers,
        Some(pb::StringList { items: Vec::new() }),
        "an explicit empty set stays a present empty message"
    );
    assert_eq!(
        spawns[2].mcp_servers,
        Some(pb::StringList {
            items: vec!["all".to_string(), "linear-*".to_string()]
        })
    );
}

#[tokio::test]
async fn mcp_oauth_selectors_accept_the_callers_own_definition() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_empty_stub(seen.clone());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    client
        .begin_mcp_login(&pb::BeginMcpLoginRequest {
            config_path: String::new(),
            server: "linear-acme".to_string(),
            scopes: Vec::new(),
        })
        .await
        .expect("begin_mcp_login for an own definition");
    client
        .delete_mcp_credential(&pb::DeleteMcpCredentialRequest {
            config_path: String::new(),
            server: "linear-acme".to_string(),
            resource: String::new(),
        })
        .await
        .expect("delete_mcp_credential for an own definition");

    let seen = seen.lock().expect("lock");
    assert_eq!(seen[0].0, "/rafiki.v1.Control/BeginMcpLogin");
    let begin =
        pb::BeginMcpLoginRequest::decode(seen[0].1.as_slice()).expect("a BeginMcpLoginRequest");
    assert_eq!(
        begin.config_path, "",
        "empty config_path is the own-definition form"
    );
    assert_eq!(begin.server, "linear-acme");

    assert_eq!(seen[1].0, "/rafiki.v1.Control/DeleteMcpCredential");
    let delete = pb::DeleteMcpCredentialRequest::decode(seen[1].1.as_slice())
        .expect("a DeleteMcpCredentialRequest");
    assert_eq!(delete.config_path, "");
    assert_eq!(delete.server, "linear-acme");
    assert_eq!(delete.resource, "");
}
