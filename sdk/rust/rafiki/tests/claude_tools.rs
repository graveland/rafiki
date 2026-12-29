// SPDX-License-Identifier: Apache-2.0
//! The claude child's own tool selection on the Rust SDK: the spawn and
//! settings wire fields and the list_claude_tools verb, against an in-process
//! daemon stub on 127.0.0.1:0. Everything is offline.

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
async fn spawn_claude_tool_fields_keep_their_tri_state() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_empty_stub(seen.clone());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let spawn = |claude_mcp_servers, claude_tools| {
        let request = pb::SpawnRequest {
            cwd: "/work".to_string(),
            claude_mcp_servers,
            claude_tools,
            ..Default::default()
        };
        let client = &client;
        async move { client.spawn(&request).await }
    };
    spawn(None, None)
        .await
        .expect("spawn with absent claude tools");
    spawn(
        Some(pb::StringList { items: Vec::new() }),
        Some(pb::StringList { items: Vec::new() }),
    )
    .await
    .expect("spawn with explicit empty claude tools");
    spawn(
        Some(pb::StringList {
            items: vec!["all".to_string(), "linear/tool".to_string()],
        }),
        Some(pb::StringList {
            items: vec!["Read".to_string()],
        }),
    )
    .await
    .expect("spawn with a selection");

    let seen = seen.lock().expect("lock");
    let spawns: Vec<pb::SpawnRequest> = seen
        .iter()
        .filter(|(path, _)| path.ends_with("/Spawn"))
        .map(|(_, body)| pb::SpawnRequest::decode(body.as_slice()).expect("a SpawnRequest"))
        .collect();
    assert_eq!(spawns.len(), 3);
    assert_eq!(spawns[0].claude_mcp_servers, None, "absent stays absent");
    assert_eq!(spawns[0].claude_tools, None, "absent stays absent");
    assert_eq!(
        spawns[1].claude_mcp_servers,
        Some(pb::StringList { items: Vec::new() }),
        "an explicit empty set stays a present empty message"
    );
    assert_eq!(
        spawns[1].claude_tools,
        Some(pb::StringList { items: Vec::new() }),
        "an explicit empty set stays a present empty message"
    );
    assert_eq!(
        spawns[2].claude_mcp_servers,
        Some(pb::StringList {
            items: vec!["all".to_string(), "linear/tool".to_string()]
        })
    );
    assert_eq!(
        spawns[2].claude_tools,
        Some(pb::StringList {
            items: vec!["Read".to_string()]
        })
    );
}

#[tokio::test]
async fn set_settings_claude_tool_fields_keep_their_tri_state() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_empty_stub(seen.clone());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    client
        .set_settings(&pb::SetSettingsRequest {
            child_id: "c_1".to_string(),
            notify: Some("result".to_string()),
            ..Default::default()
        })
        .await
        .expect("set_settings without claude tools");
    client
        .set_settings(&pb::SetSettingsRequest {
            child_id: "c_1".to_string(),
            claude_mcp_servers: Some(pb::StringList { items: Vec::new() }),
            claude_tools: Some(pb::StringList { items: Vec::new() }),
            ..Default::default()
        })
        .await
        .expect("set_settings with explicit empty claude tools");
    client
        .set_settings(&pb::SetSettingsRequest {
            child_id: "c_1".to_string(),
            claude_mcp_servers: Some(pb::StringList {
                items: vec!["all".to_string(), "linear".to_string()],
            }),
            claude_tools: Some(pb::StringList {
                items: vec!["Read".to_string()],
            }),
            ..Default::default()
        })
        .await
        .expect("set_settings with a selection");

    let seen = seen.lock().expect("lock");
    let requests: Vec<pb::SetSettingsRequest> = seen
        .iter()
        .filter(|(path, _)| path.ends_with("/SetSettings"))
        .map(|(_, body)| {
            pb::SetSettingsRequest::decode(body.as_slice()).expect("a SetSettingsRequest")
        })
        .collect();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].claude_mcp_servers, None, "absent stays absent");
    assert_eq!(requests[0].claude_tools, None, "absent stays absent");
    assert_eq!(
        requests[1].claude_mcp_servers,
        Some(pb::StringList { items: Vec::new() })
    );
    assert_eq!(
        requests[1].claude_tools,
        Some(pb::StringList { items: Vec::new() })
    );
    assert_eq!(
        requests[2].claude_mcp_servers,
        Some(pb::StringList {
            items: vec!["all".to_string(), "linear".to_string()]
        })
    );
    assert_eq!(
        requests[2].claude_tools,
        Some(pb::StringList {
            items: vec!["Read".to_string()]
        })
    );
}

#[tokio::test]
async fn list_claude_tools_sends_child_id_and_refresh() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(seen.clone(), || {
        pb::ListClaudeToolsResponse {
            servers: vec![pb::ClaudeMcpServer {
                name: "linear".to_string(),
                short_name: "linear".to_string(),
                status: "connected".to_string(),
                tools: vec![pb::ClaudeTool {
                    name: "create_issue".to_string(),
                    bytes: 42,
                }],
            }],
            builtins: vec![pb::ClaudeTool {
                name: "Read".to_string(),
                bytes: 10,
            }],
            listed_at: None,
            chosen_mcp_servers: None,
            chosen_tools: None,
            choice_source: String::new(),
            machine: String::new(),
        }
        .encode_to_vec()
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let out = client
        .list_claude_tools(&pb::ListClaudeToolsRequest {
            child_id: "c_1".to_string(),
            refresh: true,
            spawn: None,
            choice_only: false,
        })
        .await
        .expect("list_claude_tools");
    assert_eq!(out.servers.len(), 1);
    assert_eq!(out.servers[0].name, "linear");
    assert_eq!(out.servers[0].short_name, "linear");
    assert_eq!(out.servers[0].status, "connected");
    assert_eq!(out.servers[0].tools[0].name, "create_issue");
    assert_eq!(out.builtins[0].name, "Read");

    let seen = seen.lock().expect("lock");
    let (path, body) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/ListClaudeTools");
    let request = pb::ListClaudeToolsRequest::decode(body.as_slice()).expect("a request");
    assert_eq!(request.child_id, "c_1");
    assert!(request.refresh);
}

#[tokio::test]
async fn list_claude_tools_sends_planned_spawn_and_choice_only() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(seen.clone(), || {
        pb::ListClaudeToolsResponse {
            servers: Vec::new(),
            builtins: Vec::new(),
            listed_at: None,
            chosen_mcp_servers: Some(pb::StringList {
                items: vec!["claude_docs".to_string()],
            }),
            chosen_tools: Some(pb::StringList { items: Vec::new() }),
            choice_source: "default".to_string(),
            machine: "tools-machine".to_string(),
        }
        .encode_to_vec()
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let out = client
        .list_claude_tools(&pb::ListClaudeToolsRequest {
            child_id: String::new(),
            refresh: false,
            spawn: Some(pb::SpawnRequest {
                cwd: "/tmp/w".to_string(),
                kind: "claude".to_string(),
                parent_child_id: "c_p".to_string(),
                ..Default::default()
            }),
            choice_only: true,
        })
        .await
        .expect("list_claude_tools");
    assert_eq!(out.choice_source, "default");
    assert_eq!(out.machine, "tools-machine");
    assert_eq!(
        out.chosen_mcp_servers.as_ref().expect("chosen").items,
        vec!["claude_docs".to_string()]
    );
    assert!(out.chosen_tools.as_ref().expect("chosen").items.is_empty());

    let seen = seen.lock().expect("lock");
    let (path, body) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/ListClaudeTools");
    let request = pb::ListClaudeToolsRequest::decode(body.as_slice()).expect("a request");
    assert_eq!(request.child_id, "");
    assert!(request.choice_only);
    let spawn = request.spawn.expect("spawn");
    assert_eq!(spawn.cwd, "/tmp/w");
    assert_eq!(spawn.kind, "claude");
    assert_eq!(spawn.parent_child_id, "c_p");
}
